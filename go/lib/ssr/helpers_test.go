package ssr

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wandering-compiler/sdk/go/lib/kvfs"
	"github.com/wandering-compiler/sdk/go/lib/kvfs/memory"
)

// The ssr tests run the pipeline on a fake engine; lib/ssr/moejs runs the
// real one on bundles.

const testShell = `<!doctype html><html><head><meta charset="utf-8"><title>Shell</title><!--w17-ssr-head--></head><body><div id="root"><!--w17-ssr-body--></div><script type="module" src="/assets/app.js"></script></body></html>`

const (
	googlebot = "Mozilla/5.0 (compatible; Googlebot/2.1; +http://www.google.com/bot.html)"
	twitter   = "Twitterbot/1.0"
	firefox   = "Mozilla/5.0 (X11; Linux x86_64; rv:140.0) Gecko/20100101 Firefox/140.0"
)

type renderFunc func(ctx context.Context, url string, host Host) (Result, error)

type fakeEngine struct {
	render renderFunc
	// gate, set, blocks Compile until closed.
	gate       chan struct{}
	compileErr error
	// spawnErr, set, fails every Spawn.
	spawnErr error
	// heap and locale are what Configure handed over, shape SizePool.
	heap   int64
	locale string
	shape  PoolShape
	// spawnDelay, set, makes every Spawn take that long (or until its
	// context ends).
	spawnDelay time.Duration
	// retire, set, makes every runtime say it is retired.
	retire atomic.Bool

	spawned, closed, renders atomic.Int64
}

func (e *fakeEngine) Compile(ctx context.Context, _ Bundle) error {
	if e.gate != nil {
		<-e.gate
	}
	return e.compileErr
}

func (e *fakeEngine) Configure(heap int64, locale string) {
	e.heap, e.locale = heap, locale
}

func (e *fakeEngine) SizePool(s PoolShape) { e.shape = s }

func (e *fakeEngine) Spawn(ctx context.Context) (Runtime, error) {
	if e.spawnErr != nil {
		return nil, e.spawnErr
	}
	if e.spawnDelay > 0 {
		select {
		case <-time.After(e.spawnDelay):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	e.spawned.Add(1)
	return &fakeRuntime{e: e}, nil
}

type fakeRuntime struct {
	e      *fakeEngine
	closed atomic.Bool
}

func (r *fakeRuntime) Render(ctx context.Context, url string, host Host) (Result, error) {
	r.e.renders.Add(1)
	return r.e.render(ctx, url, host)
}

func (r *fakeRuntime) Retired() bool { return r.e.retire.Load() }

func (r *fakeRuntime) Close() error {
	if r.closed.CompareAndSwap(false, true) {
		r.e.closed.Add(1)
	}
	return nil
}

// page renders the URL into a paragraph, after reading widgets from the API
// when read is set.
func page(read string) renderFunc {
	return func(ctx context.Context, url string, host Host) (Result, error) {
		body := ""
		if read != "" {
			resp, err := host.Fetch(ctx, HostRequest{Method: "GET", URL: read, Header: map[string]string{"Accept": "application/json"}})
			if err != nil {
				return Result{}, err
			}
			body = string(resp.Body)
		}
		return Result{HTML: "<p>" + url + "</p>" + body, Head: "<title>Rendered</title>", Status: 200}, nil
	}
}

// countingStore counts reads, so a test proves every hit reads the store
// (there is no memory tier).
type countingStore struct {
	kvfs.Driver
	opens, puts atomic.Int64
}

func (c *countingStore) Open(ctx context.Context, key string) (io.ReadCloser, error) {
	c.opens.Add(1)
	return c.Driver.Open(ctx, key)
}

func (c *countingStore) PutFromTempFile(ctx context.Context, key, tmp string) (string, error) {
	c.puts.Add(1)
	return c.Driver.PutFromTempFile(ctx, key, tmp)
}

type reports struct {
	mu   sync.Mutex
	errs []error
}

func (r *reports) add(_ context.Context, err error) {
	r.mu.Lock()
	r.errs = append(r.errs, err)
	r.mu.Unlock()
}

func (r *reports) all() []error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]error(nil), r.errs...)
}

// testAPI is a gateway: /api/v1/widgets answers JSON; it records what it got.
type testAPI struct {
	mu   sync.Mutex
	reqs []*http.Request
	// status, set, answers every call with it.
	status int
}

func (a *testAPI) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	a.mu.Lock()
	a.reqs = append(a.reqs, r)
	st := a.status
	a.mu.Unlock()
	if st != 0 {
		w.WriteHeader(st)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"path": r.URL.Path})
}

func (a *testAPI) calls() []*http.Request {
	a.mu.Lock()
	defer a.mu.Unlock()
	return append([]*http.Request(nil), a.reqs...)
}

type clock struct {
	mu sync.Mutex
	t  time.Time
}

func newClock() *clock { return &clock{t: time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)} }

func (c *clock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *clock) advance(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.mu.Unlock()
}

type fixture struct {
	h       *Handler
	eng     *fakeEngine
	store   *countingStore
	api     *testAPI
	reports *reports
	clock   *clock
}

type option func(*Config, *Deps)

func newFixture(t *testing.T, render renderFunc, opts ...option) *fixture {
	t.Helper()
	f := &fixture{eng: &fakeEngine{render: render}, store: &countingStore{Driver: memory.New()}, api: &testAPI{}, reports: &reports{}, clock: newClock()}
	cfg := Config{Name: "web", Prefix: "APP_GATEWAY", Exclude: []string{"/account/**"}, MissPerMinute: -1}
	d := Deps{Engine: f.eng, Bundle: Bundle{Name: "entry-server.js", Source: []byte("bundle")}, Store: f.store, StorePath: "ssr-pages",
		Gateway: f.api, Report: f.reports.add, Now: f.clock.now}
	for _, o := range opts {
		o(&cfg, &d)
	}
	h, err := New(cfg, d)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(h.Close)
	f.h = h
	if f.eng.gate == nil && f.eng.compileErr == nil && f.eng.spawnErr == nil && !h.disabled {
		waitReady(t, h)
	}
	return f
}

// waitReports waits until at least n failures were reported.
func waitReports(t *testing.T, r *reports, n int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for len(r.all()) < n {
		if time.Now().After(deadline) {
			t.Fatalf("%d reports, want %d: %v", len(r.all()), n, r.all())
		}
		time.Sleep(time.Millisecond)
	}
}

func waitReady(t *testing.T, h *Handler) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !h.Ready() {
		if time.Now().After(deadline) {
			t.Fatal("the bundle never became ready")
		}
		time.Sleep(time.Millisecond)
	}
	// And its boot check (or warming) is over.
	select {
	case <-h.loaded:
	case <-time.After(time.Until(deadline)):
		t.Fatal("the bundle never finished loading")
	}
}

// get serves one request through ServePage; served false means the shell
// was left to frontendserve.
func (f *fixture) get(target, ua string, hdr ...string) (*httptest.ResponseRecorder, bool) {
	r := httptest.NewRequest(http.MethodGet, target, nil)
	r.Header.Set("User-Agent", ua)
	for i := 0; i+1 < len(hdr); i += 2 {
		r.Header.Set(hdr[i], hdr[i+1])
	}
	w := httptest.NewRecorder()
	ok := f.h.ServePage(w, r, []byte(testShell))
	return w, ok
}

func mustContain(t *testing.T, s, sub string) {
	t.Helper()
	if !strings.Contains(s, sub) {
		t.Fatalf("missing %q in:\n%s", sub, s)
	}
}
