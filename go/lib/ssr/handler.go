package ssr

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/wandering-compiler/sdk/go/lib/frontendserve"
	"github.com/wandering-compiler/sdk/go/lib/httpheader"
	"github.com/wandering-compiler/sdk/go/lib/kvfs"
	"github.com/wandering-compiler/sdk/go/lib/ratelimit"
)

// Retry-After of the 503s, in seconds.
const (
	// RetryAfterLoading: the bundle is not compiled yet.
	RetryAfterLoading = 10
	// RetryAfterBusy: a timeout, a full pool, a failed render, the miss
	// limit.
	RetryAfterBusy = 30
)

// BrokenReportEvery is how often a bundle that does not load (it does not
// compile, or its top level fails in a new runtime) is reported again while
// bots ask for pages: bots get the shell meanwhile, so nothing else would
// say so.
const BrokenReportEvery = 10 * time.Minute

// MissLimiter decides whether a client may start a render.
// *ratelimit.Limiter is one.
type MissLimiter interface {
	AllowRequest(r *http.Request) bool
}

// Deps are what [New] needs from the gateway.
type Deps struct {
	// Engine runs the bundle (lib/ssr/moejs).
	Engine Engine
	// Bundle is the server bundle the binary embeds.
	Bundle Bundle
	// Store and StorePath are the page cache's store and the alias path
	// ([OpenStore]).
	Store     kvfs.Driver
	StorePath string
	// Gateway is the gateway's HTTP handler a render's API calls go
	// through ([Bridge]); StreamPaths override DefaultStreamPaths.
	Gateway     http.Handler
	StreamPaths []string
	// Report receives every failure a bot got 503 for (RenderTimeoutError,
	// PoolBusyError, RenderFailedError) and a bundle that does not compile: the
	// gateway's error reporting (Sentry). nil drops them.
	Report func(context.Context, error)
	// Limiter limits the renders a client may start; nil builds one from
	// Config.MissPerMinute/MissBurst and TrustedProxies.
	Limiter        MissLimiter
	TrustedProxies []netip.Prefix
	// Stamps are the invalidation stamps; nil makes them on Store.
	Stamps *Stamps
	// Logf writes the boot log and warnings; nil drops them.
	Logf func(string, ...any)
	// Now is the clock (time.Now when nil).
	Now func() time.Time
}

// Handler renders pages for bots: a frontendserve.PageRenderer.
type Handler struct {
	// loaded is closed when load ends (nil when nothing loads).
	loaded   chan struct{}
	cfg      Config
	d        Deps
	routes   *Routes
	bots     *Bots
	cache    *PageCache
	stamps   *Stamps
	pool     *pool
	limiter  MissLimiter
	disabled bool

	ready    atomic.Bool
	shellBad sync.Once

	// broken is the error of a bundle that did not load (nil while it
	// loads or once it has); reported is when it was last reported.
	broken     atomic.Pointer[error]
	reportMu   sync.Mutex
	reportedAt time.Time

	mu      sync.Mutex
	flights map[string]*flight

	stop chan struct{}
	done sync.WaitGroup

	stats Stats
}

// Stats counts what the handler did, for tests and metrics.
type Stats struct {
	Hits, Misses, Renders, Joined, Limited atomic.Int64
	Timeouts, Busy, Failed, Denied         atomic.Int64
}

type flight struct {
	done chan struct{}
	res  outcome
}

// outcome is what one render produced, shared by every request that joined
// it.
type outcome struct {
	entry   *Entry
	noindex bool // API 401/403: the shell with noindex, not cached
	retry   int  // > 0: 503 with this Retry-After
	// noStore: a page whose render chose a 5xx or 429: served, not cached.
	noStore bool
}

// New checks cfg, compiles the bundle and warms the pool in the background
// (until it is loaded a bot asking for a rendered route gets 503 with
// Retry-After), and returns the handler. A bundle that is codegen's
// placeholder disables rendering (bots get the shell) and is logged. A
// bundle that does not compile, or whose top level fails in a new runtime,
// does the same once it is known, and is reported at once and every
// [BrokenReportEvery] while bots keep asking.
func New(cfg Config, d Deps) (*Handler, error) {
	cfg = cfg.WithDefaults()
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if d.Engine == nil || d.Gateway == nil || d.Store == nil {
		return nil, errors.New("ssr: New needs an Engine, the Gateway handler and a Store")
	}
	if d.Now == nil {
		d.Now = time.Now
	}
	if d.Logf == nil {
		d.Logf = func(string, ...any) {}
	}
	if d.Report == nil {
		d.Report = func(context.Context, error) {}
	}
	routes, _ := NewRoutes(cfg.Include, cfg.Exclude)
	bots, _ := NewBots(cfg.Bots)
	h := &Handler{cfg: cfg, d: d, routes: routes, bots: bots, flights: map[string]*flight{}, stop: make(chan struct{})}
	h.cache = NewPageCache(d.Store, d.StorePath, cfg.Name, d.Bundle.ID())
	h.stamps = d.Stamps
	if h.stamps == nil {
		h.stamps = NewStamps(d.Store, d.StorePath, cfg.Name, d.Now)
	}
	h.limiter = d.Limiter
	if h.limiter == nil && cfg.MissPerMinute > 0 {
		h.limiter = ratelimit.New(ratelimit.Config{PerMinute: cfg.MissPerMinute, Burst: cfg.MissBurst, TrustedProxies: d.TrustedProxies})
	}
	if c, ok := d.Engine.(EngineConfigurer); ok {
		c.Configure(cfg.Heap, cfg.Locale)
	}
	if s, ok := d.Engine.(PoolSizer); ok {
		s.SizePool(PoolShape{Min: cfg.Pool.Min, Max: cfg.Pool.Max, Processes: cfg.Pool.Processes, Threads: cfg.Pool.Threads})
	}
	h.pool = newPool(cfg.Pool, d.Engine, d.Now)
	d.Logf("ssr: frontend %s: pool %d warm, %d at once in at most %d worker process(es) of %d thread(s), idle %s, cold start %s, render %s, heap %d MiB",
		cfg.Name, cfg.Pool.Min, cfg.Pool.Max, cfg.Pool.Processes, cfg.Pool.Threads, cfg.Pool.Idle, cfg.Pool.Spawn, cfg.Timeout, cfg.Heap>>20)
	if cfg.Off {
		d.Logf("ssr: frontend %s: rendering is OFF (%s%s=off): bots get the shell", cfg.Name, cfg.Prefix, EnvSwitch)
		h.disabled = true
		return h, nil
	}
	if bytes.Contains(d.Bundle.Source, []byte(PlaceholderMarker)) || len(d.Bundle.Source) == 0 {
		d.Logf("ssr: frontend %s: the embedded server bundle is codegen's placeholder — this binary was built without the frontend's SSR build (the gateway image's Node stage), so bots get the shell", cfg.Name)
		h.disabled = true
		return h, nil
	}
	h.loaded = make(chan struct{})
	h.done.Add(2)
	go h.load()
	go h.reaper()
	return h, nil
}

// load compiles the bundle and warms the pool.
func (h *Handler) load() {
	defer h.done.Done()
	defer close(h.loaded)
	ctx := context.Background()
	start := h.d.Now()
	if err := h.d.Engine.Compile(ctx, h.d.Bundle); err != nil {
		if errors.Is(err, ErrIsolation) {
			h.fail(ctx, &IsolationError{Frontend: h.cfg.Name, Err: err})
			return
		}
		h.fail(ctx, fmt.Errorf("ssr: frontend %s: the server bundle %s does not compile — bots get the shell until a deploy fixes it: %w", h.cfg.Name, h.d.Bundle.Name, err))
		return
	}
	h.ready.Store(true)
	warm := h.pool.warm
	if h.cfg.Pool.Min == 0 {
		warm = h.pool.check // nothing is kept warm: the top level runs once, now
	}
	if err := warm(ctx); err != nil {
		if errors.Is(err, ErrIsolation) {
			h.fail(ctx, &IsolationError{Frontend: h.cfg.Name, Err: err})
			return
		}
		h.fail(ctx, fmt.Errorf("ssr: frontend %s: the server bundle %s does not start in a runtime — bots get the shell until a deploy fixes it: %w", h.cfg.Name, h.d.Bundle.Name, err))
		return
	}
	h.d.Logf("ssr: frontend %s: bundle %s (%s) loaded in %s, %d runtime(s) warm", h.cfg.Name, h.d.Bundle.Name, h.d.Bundle.ID(), h.d.Now().Sub(start).Round(time.Millisecond), h.pool.idleCount())
}

// fail marks the bundle broken: bots get the shell from now on. It is
// logged and reported now, and again by reportBroken.
func (h *Handler) fail(ctx context.Context, err error) {
	h.reportMu.Lock()
	h.reportedAt = h.d.Now()
	h.reportMu.Unlock()
	h.broken.Store(&err)
	h.d.Logf("%v", err)
	h.d.Report(ctx, err)
}

// reportBroken reports the broken bundle again when BrokenReportEvery has
// passed since the last report.
func (h *Handler) reportBroken(ctx context.Context, err error) {
	now := h.d.Now()
	h.reportMu.Lock()
	due := now.Sub(h.reportedAt) >= BrokenReportEvery
	if due {
		h.reportedAt = now
	}
	h.reportMu.Unlock()
	if due {
		h.d.Logf("%v", err)
		h.d.Report(ctx, err)
	}
}

func (h *Handler) reaper() {
	defer h.done.Done()
	every := h.cfg.Pool.Idle / 2
	if every < time.Second {
		every = time.Second
	}
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-h.stop:
			return
		case <-t.C:
			h.pool.reap()
			if h.ready.Load() && h.Broken() == nil && h.cfg.Pool.Min > 0 {
				// Keep pool.min warm after a recycled worker took its
				// runtimes away.
				_ = h.pool.warm(context.Background())
			}
		}
	}
}

// Close stops the reaper and closes the idle runtimes.
func (h *Handler) Close() {
	select {
	case <-h.stop:
		return
	default:
	}
	close(h.stop)
	h.done.Wait()
	h.pool.close()
}

// Ready reports whether the bundle is compiled.
func (h *Handler) Ready() bool { return h.ready.Load() }

// Broken is the error of a bundle that did not load (bots get the shell),
// nil otherwise.
func (h *Handler) Broken() error {
	if e := h.broken.Load(); e != nil {
		return *e
	}
	return nil
}

// Stats returns the counters.
func (h *Handler) Stats() *Stats { return &h.stats }

// Stamps returns the invalidation stamps ([Stamps.Subscribe] them).
func (h *Handler) Stamps() *Stamps { return h.stamps }

// ServePage implements frontendserve.PageRenderer.
func (h *Handler) ServePage(w http.ResponseWriter, r *http.Request, shell []byte) bool {
	addVary(w.Header(), httpheader.UserAgent)
	if h.disabled || (r.Method != http.MethodGet && r.Method != http.MethodHead) {
		return false
	}
	class := h.bots.Classify(r.UserAgent())
	if class == Person {
		return false
	}
	page, ok := Canonical(r)
	if !ok {
		return false
	}
	render, excluded := h.routes.Decide(page.Path)
	if excluded {
		h.shell(w, r, shell)
		return true
	}
	if !render {
		return false
	}
	ctx := r.Context()
	if err := h.Broken(); err != nil {
		h.reportBroken(ctx, err)
		return false
	}
	if !h.ready.Load() {
		h.unavailable(w, r, RetryAfterLoading)
		return true
	}
	if e, err := h.cache.Get(ctx, page.Key); err == nil && e != nil && h.fresh(ctx, e) {
		h.stats.Hits.Add(1)
		h.answer(w, r, shell, class, e, h.maxAge(e))
		return true
	} else if err != nil {
		h.d.Logf("ssr: frontend %s: reading the page cache: %v", h.cfg.Name, err)
	}
	h.stats.Misses.Add(1)
	res, ok := h.flight(r, page)
	switch {
	case !ok:
		h.stats.Limited.Add(1)
		h.unavailable(w, r, RetryAfterBusy)
	case res.retry > 0:
		h.unavailable(w, r, res.retry)
	case res.noindex:
		h.shell(w, r, shell)
	case res.noStore:
		h.answer(w, r, shell, class, res.entry, "no-store")
	default:
		h.answer(w, r, shell, class, res.entry, h.maxAge(res.entry))
	}
	return true
}

// fresh: younger than the TTL and newer than every stamp of what it read.
func (h *Handler) fresh(ctx context.Context, e *Entry) bool {
	if !h.d.Now().Before(e.RenderedAt.Add(h.cfg.TTL)) {
		return false
	}
	if len(e.Entities) == 0 {
		return true
	}
	max, err := h.stamps.Max(ctx, e.Entities)
	if err != nil {
		h.d.Logf("ssr: frontend %s: %v", h.cfg.Name, err)
		return false
	}
	return e.RenderedAt.After(max)
}

// flight renders page once for every request that wants it at the same
// time. Only the request that starts the render is charged to the miss
// limit; false means it was refused there.
func (h *Handler) flight(r *http.Request, page Page) (outcome, bool) {
	h.mu.Lock()
	if f, ok := h.flights[page.Key]; ok {
		h.mu.Unlock()
		h.stats.Joined.Add(1)
		select {
		case <-f.done:
			return f.res, true
		case <-r.Context().Done():
			return outcome{retry: RetryAfterBusy}, true
		}
	}
	if h.limiter != nil && !h.limiter.AllowRequest(r) {
		h.mu.Unlock()
		return outcome{}, false
	}
	f := &flight{done: make(chan struct{})}
	h.flights[page.Key] = f
	h.mu.Unlock()
	defer func() {
		h.mu.Lock()
		delete(h.flights, page.Key)
		h.mu.Unlock()
		close(f.done)
	}()
	f.res = h.render(page)
	return f.res, true
}

// render runs one render on a runtime from the pool, on a context of its
// own: nothing of the bot's request (its cancellation, its values) reaches
// it.
func (h *Handler) render(page Page) outcome {
	ctx := context.Background()
	start := h.d.Now()
	acqCtx, cancel := context.WithTimeout(ctx, h.cfg.Timeout)
	it, err := h.pool.acquire(acqCtx)
	cancel()
	if err != nil {
		h.stats.Busy.Add(1)
		if errors.Is(err, errColdStart) {
			h.d.Report(ctx, &ColdStartError{Route: page.Path, Limit: h.cfg.Pool.Spawn, Err: err})
		} else if errors.Is(err, context.DeadlineExceeded) {
			h.d.Report(ctx, &PoolBusyError{Route: page.Path, Waited: h.d.Now().Sub(start)})
		} else {
			h.d.Report(ctx, &RenderFailedError{Route: page.Path, Err: err})
		}
		return outcome{retry: RetryAfterBusy}
	}
	h.stats.Renders.Add(1)
	renderedAt := h.d.Now()
	rctx, cancel := context.WithTimeout(ctx, h.cfg.Timeout)
	reads := NewReads()
	bridge := NewBridge(rctx, h.d.Gateway, page.Host, h.d.StreamPaths, reads)
	res, err := runRender(rctx, it.rt, page.URL, bridge)
	cancel()
	took := h.d.Now().Sub(renderedAt)
	h.pool.release(it, err == nil)
	switch {
	case errors.Is(err, ErrTimeout):
		h.stats.Timeouts.Add(1)
		h.d.Report(ctx, &RenderTimeoutError{Route: page.Path, Took: took, Limit: h.cfg.Timeout})
		return outcome{retry: RetryAfterBusy}
	case err != nil:
		h.stats.Failed.Add(1)
		h.d.Report(ctx, &RenderFailedError{Route: page.Path, Err: err})
		return outcome{retry: RetryAfterBusy}
	case bridge.Denied():
		h.stats.Denied.Add(1)
		return outcome{noindex: true}
	}
	e := &Entry{RenderedAt: renderedAt, Status: res.Status, Location: res.Location, HTML: res.HTML, Head: res.Head, Entities: reads.Entities()}
	if res.Status >= 500 || res.Status == http.StatusTooManyRequests {
		// The app chose a server error (its error boundary): served as it
		// is, never cached, so a transient failure is not kept for the TTL.
		return outcome{entry: e, noStore: true}
	}
	if err := h.cache.Put(ctx, page.Key, e); err != nil {
		h.d.Logf("ssr: frontend %s: storing %s: %v", h.cfg.Name, page.Path, err)
	}
	return outcome{entry: e}
}

// RenderOnce renders url on rt through bridge and checks the answer as a
// bot's render is checked: the bridge's first failed call, a status or
// Location outside the contract and a panic are errors, a missing status is
// 200 and a Location without a redirect is dropped. The build check
// (lib/ssr/cmd/w17-ssrcheck) renders through it, so what it accepts is what
// the gateway serves.
func RenderOnce(ctx context.Context, rt Runtime, url string, bridge *Bridge) (Result, error) {
	return runRender(ctx, rt, url, bridge)
}

// runRender renders and checks the result; a panic anywhere in it (the
// engine, the result's decoding) is a failed render, so the runtime is
// discarded and its pool slot released like any other failure's.
func runRender(ctx context.Context, rt Runtime, url string, bridge *Bridge) (res Result, err error) {
	defer func() {
		if p := recover(); p != nil {
			res, err = Result{}, fmt.Errorf("the render panicked: %v", p)
		}
	}()
	res, err = rt.Render(ctx, url, bridge)
	if err == nil {
		err = bridge.Failure()
	}
	if err == nil {
		err = checkResult(&res)
	}
	return res, err
}

// checkResult fills a missing status and refuses one outside the contract.
func checkResult(res *Result) error {
	if res.Status == 0 {
		res.Status = http.StatusOK
	}
	switch {
	case res.Status < 200 || res.Status > 599:
		return &JSError{Message: fmt.Sprintf("render returned status %d", res.Status)}
	case res.Status == 301 || res.Status == 302 || res.Status == 303 || res.Status == 307 || res.Status == 308:
		if !validLocation(res.Location) {
			return &JSError{Message: fmt.Sprintf("render returned a %d without a usable location (%q)", res.Status, res.Location)}
		}
	case res.Status >= 300 && res.Status < 400:
		return &JSError{Message: fmt.Sprintf("render returned status %d, which is not a redirect it may send", res.Status)}
	default:
		res.Location = ""
	}
	return nil
}

// validLocation accepts a path on this host or an http(s) URL. A URL parser
// strips tabs and newlines, trims spaces and reads `\` as `/`, so any of
// them (or another control character) is refused anywhere before `//` is
// checked: `/\t/evil.example` would otherwise become `//evil.example`.
func validLocation(l string) bool {
	if l == "" || len(l) > MaxURL {
		return false
	}
	for i := 0; i < len(l); i++ {
		if c := l[i]; c <= ' ' || c == 0x7f || c == '\\' {
			return false
		}
	}
	if strings.HasPrefix(l, "/") {
		return !strings.HasPrefix(l, "//")
	}
	u, err := url.Parse(l)
	return err == nil && (u.Scheme == "https" || u.Scheme == "http") && u.Host != ""
}

// maxAge is the Cache-Control of a cached page: public for what is left of
// its TTL, so a shared cache never keeps it past the TTL.
func (h *Handler) maxAge(e *Entry) string {
	left := e.RenderedAt.Add(h.cfg.TTL).Sub(h.d.Now())
	if left < 0 {
		left = 0
	}
	return "public, max-age=" + strconv.Itoa(int(left/time.Second))
}

// answer writes a rendered page with cacheControl: a redirect as its status
// and Location, a preview bot (previews: head) the shell with the render's
// head, everyone else the shell with head and body.
func (h *Handler) answer(w http.ResponseWriter, r *http.Request, shell []byte, class Class, e *Entry, cacheControl string) {
	hd := w.Header()
	hd[httpheader.CacheControl] = []string{cacheControl}
	if e.Location != "" {
		hd.Set("Location", e.Location)
		w.WriteHeader(e.Status)
		return
	}
	body := e.HTML
	if class == Preview && h.cfg.Previews == PreviewsHead {
		body = ""
	}
	page, err := Compose(shell, e.Head, body, false)
	if err != nil {
		h.shellBad.Do(func() {
			h.d.Logf("ssr: frontend %s: %v — bots get the shell", h.cfg.Name, err)
		})
		delete(hd, httpheader.CacheControl)
		hd[httpheader.CacheControl] = []string{"no-cache"}
		frontendserve.WriteCompressed(w, r, http.StatusOK, "text/html; charset=utf-8", shell)
		return
	}
	frontendserve.WriteCompressed(w, r, e.Status, "text/html; charset=utf-8", page)
}

// shell writes the shell with noindex: an excluded route, or one whose API
// needs a session.
func (h *Handler) shell(w http.ResponseWriter, r *http.Request, shell []byte) {
	hd := w.Header()
	hd[httpheader.CacheControl] = []string{"no-cache"}
	hd[httpheader.XRobotsTag] = []string{"noindex"}
	page, err := Compose(shell, "", "", true)
	if err != nil {
		page = shell
	}
	frontendserve.WriteCompressed(w, r, http.StatusOK, "text/html; charset=utf-8", page)
}

// unavailable writes 503 with Retry-After: crawlers keep the page they have
// and come back, where an empty shell would be indexed as an empty page.
func (h *Handler) unavailable(w http.ResponseWriter, r *http.Request, retry int) {
	hd := w.Header()
	hd[httpheader.RetryAfter] = []string{strconv.Itoa(retry)}
	hd[httpheader.CacheControl] = []string{"no-store"}
	frontendserve.WriteCompressed(w, r, http.StatusServiceUnavailable, "text/plain; charset=utf-8", []byte("503 Service Unavailable: the page is being prepared, retry later\n"))
}

// addVary adds a field name to Vary unless it is there.
func addVary(hd http.Header, name string) {
	for _, v := range hd[httpheader.Vary] {
		for _, f := range strings.Split(v, ",") {
			if strings.EqualFold(strings.TrimSpace(f), name) {
				return
			}
		}
	}
	hd.Add(httpheader.Vary, name)
}
