package ssr

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/wandering-compiler/sdk/go/lib/eventbus"
	w17pb "github.com/wandering-compiler/sdk/go/pb/w17"
)

func TestCrawlerGetsTheRenderedPage(t *testing.T) {
	f := newFixture(t, page("/api/v1/widgets/1"))
	w, ok := f.get("/widgets/1?b=2&a=1&utm_source=x", googlebot)
	if !ok || w.Code != 200 {
		t.Fatalf("served=%v code=%d", ok, w.Code)
	}
	body := w.Body.String()
	mustContain(t, body, "<p>https://example.com/widgets/1?a=1&b=2</p>")
	mustContain(t, body, `{"path":"/api/v1/widgets/1"}`)
	mustContain(t, body, "<title>Rendered</title>")
	if strings.Contains(body, "<title>Shell</title>") {
		t.Error("the shell's own title stayed beside the render's")
	}
	if got := w.Header().Get("Cache-Control"); got != "public, max-age=86400" {
		t.Errorf("Cache-Control = %q", got)
	}
	if !strings.Contains(w.Header().Get("Vary"), "User-Agent") {
		t.Errorf("Vary = %q", w.Header().Values("Vary"))
	}
}

// Break-proof: a person's request is never rendered (Vary still says the
// answer depends on the User-Agent).
func TestPersonGetsTheShell(t *testing.T) {
	f := newFixture(t, page(""))
	w, ok := f.get("/", firefox)
	if ok {
		t.Fatal("a person's request was rendered")
	}
	if f.eng.renders.Load() != 0 {
		t.Fatal("rendered for a person")
	}
	if !strings.Contains(strings.Join(w.Header().Values("Vary"), ","), "User-Agent") {
		t.Error("no Vary: User-Agent on a person's page")
	}
}

// Break-proof: an excluded route gets the shell with noindex, never a render.
func TestExcludedRouteGetsShellWithNoindex(t *testing.T) {
	f := newFixture(t, page(""))
	w, ok := f.get("/account/settings", googlebot)
	if !ok {
		t.Fatal("an excluded route was left to the plain shell")
	}
	if f.eng.renders.Load() != 0 {
		t.Fatal("an excluded route was rendered")
	}
	mustContain(t, w.Body.String(), NoIndexMeta)
	if w.Header().Get("X-Robots-Tag") != "noindex" {
		t.Error("no X-Robots-Tag: noindex")
	}
	// A route outside include gets the plain shell (ServePage declines).
	f2 := newFixture(t, page(""), func(c *Config, _ *Deps) { c.Include = []string{"/blog/**"} })
	if _, ok := f2.get("/shop", googlebot); ok || f2.eng.renders.Load() != 0 {
		t.Fatal("a route outside include was rendered")
	}
	if _, ok := f2.get("/blog", googlebot); !ok {
		t.Fatal("/blog under /blog/** was not rendered")
	}
}

// Break-proof: an API 401/403 means the page needs a session: shell with
// noindex, and NOTHING cached (the next request renders again).
func TestDeniedAPIIsNotCached(t *testing.T) {
	for _, st := range []int{401, 403} {
		t.Run(fmt.Sprint(st), func(t *testing.T) {
			f := newFixture(t, page("/api/v1/me"))
			f.api.status = st
			w, ok := f.get("/me", googlebot)
			if !ok || w.Code != 200 {
				t.Fatalf("served=%v code=%d", ok, w.Code)
			}
			mustContain(t, w.Body.String(), NoIndexMeta)
			if strings.Contains(w.Body.String(), "Rendered") {
				t.Fatal("a denied render was served")
			}
			if n := f.store.puts.Load(); n != 0 {
				t.Fatalf("a denied render was stored (%d puts)", n)
			}
			f.get("/me", googlebot)
			if n := f.eng.renders.Load(); n != 2 {
				t.Fatalf("renders = %d, want 2 (the denied page must not be cached)", n)
			}
			if len(f.reports.all()) != 0 {
				t.Errorf("a denied page was reported: %v", f.reports.all())
			}
		})
	}
}

// Break-proof: a render over its timeout is a 503 with Retry-After, reported
// once per occurrence, not cached, and its runtime discarded.
func TestTimeoutIs503ReportedEveryTimeAndDiscarded(t *testing.T) {
	f := newFixture(t, func(ctx context.Context, _ string, _ Host) (Result, error) {
		<-ctx.Done()
		return Result{}, fmt.Errorf("%w: interrupted", ErrTimeout)
	}, func(c *Config, _ *Deps) { c.Timeout = 30 * time.Millisecond })
	for i := 1; i <= 2; i++ {
		w, ok := f.get("/slow", googlebot)
		if !ok || w.Code != http.StatusServiceUnavailable || w.Header().Get("Retry-After") != "30" {
			t.Fatalf("served=%v code=%d Retry-After=%q", ok, w.Code, w.Header().Get("Retry-After"))
		}
		errs := f.reports.all()
		if len(errs) != i {
			t.Fatalf("after %d timeouts %d reports: %v", i, len(errs), errs)
		}
		var rt *RenderTimeoutError
		if !errors.As(errs[i-1], &rt) || rt.Route != "/slow" || rt.Limit != 30*time.Millisecond {
			t.Fatalf("report %d = %v", i, errs[i-1])
		}
		if f.eng.closed.Load() < int64(i) {
			t.Fatalf("the runtime of timeout %d was not discarded (closed %d)", i, f.eng.closed.Load())
		}
	}
	if f.store.puts.Load() != 0 {
		t.Fatal("a timed-out render was stored")
	}
}

func TestFailuresAre503AndReported(t *testing.T) {
	cases := map[string]struct {
		render renderFunc
		status int
	}{
		"js error":      {func(context.Context, string, Host) (Result, error) { return Result{}, &JSError{Message: "boom"} }, 0},
		"out of memory": {func(context.Context, string, Host) (Result, error) { return Result{}, ErrOutOfMemory }, 0},
		"api 429":       {page("/api/v1/x"), 429},
		"api 500":       {page("/api/v1/x"), 500},
		"bad status":    {func(context.Context, string, Host) (Result, error) { return Result{Status: 999}, nil }, 0},
		"redirect without location": {func(context.Context, string, Host) (Result, error) {
			return Result{Status: 301}, nil
		}, 0},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			f := newFixture(t, c.render)
			f.api.status = c.status
			w, _ := f.get("/x", googlebot)
			if w.Code != 503 || w.Header().Get("Retry-After") != "30" {
				t.Fatalf("code=%d Retry-After=%q, want 503 and 30", w.Code, w.Header().Get("Retry-After"))
			}
			var rf *RenderFailedError
			if errs := f.reports.all(); len(errs) != 1 || !errors.As(errs[0], &rf) {
				t.Fatalf("reports: %v", errs)
			}
			if f.store.puts.Load() != 0 || f.eng.closed.Load() != 1 {
				t.Fatalf("puts=%d closed=%d: a failed render must not be stored, its runtime discarded", f.store.puts.Load(), f.eng.closed.Load())
			}
		})
	}
}

// Break-proof: with pool.max busy a bot waits until the deadline, then 503.
func TestFullPoolIs503(t *testing.T) {
	release := make(chan struct{})
	started := make(chan struct{}, 1)
	f := newFixture(t, func(ctx context.Context, url string, _ Host) (Result, error) {
		if strings.HasSuffix(url, "/hold") {
			started <- struct{}{}
			<-release
		}
		return Result{HTML: "x"}, nil
	}, func(c *Config, _ *Deps) { c.Pool.Max = 1; c.Pool.Min = 1; c.Timeout = 40 * time.Millisecond })
	done := make(chan struct{})
	go func() {
		defer close(done)
		f.get("/hold", googlebot)
	}()
	<-started
	w, _ := f.get("/other", googlebot)
	close(release)
	<-done
	if w.Code != 503 || w.Header().Get("Retry-After") != "30" {
		t.Fatalf("code=%d Retry-After=%q", w.Code, w.Header().Get("Retry-After"))
	}
	var pb *PoolBusyError
	found := false
	for _, e := range f.reports.all() {
		if errors.As(e, &pb) && pb.Route == "/other" {
			found = true
		}
	}
	if !found {
		t.Fatalf("no PoolBusyError reported: %v", f.reports.all())
	}
}

// Break-proof: until the bundle is compiled a bot gets 503, Retry-After 10.
func TestBundleNotLoadedIs503(t *testing.T) {
	gate := make(chan struct{})
	f := newFixture(t, page(""), func(_ *Config, d *Deps) { d.Engine.(*fakeEngine).gate = gate })
	var open sync.Once
	t.Cleanup(func() { open.Do(func() { close(gate) }) }) // runs before the handler's Close
	w, ok := f.get("/", googlebot)
	if !ok || w.Code != 503 || w.Header().Get("Retry-After") != "10" {
		t.Fatalf("served=%v code=%d Retry-After=%q", ok, w.Code, w.Header().Get("Retry-After"))
	}
	open.Do(func() { close(gate) })
	waitReady(t, f.h)
	if w, _ := f.get("/", googlebot); w.Code != 200 {
		t.Fatalf("after loading: %d", w.Code)
	}
}

func TestBundleThatDoesNotCompileIsReported(t *testing.T) {
	eng := &fakeEngine{render: page(""), compileErr: errors.New("SyntaxError")}
	rep := &reports{}
	h, err := New(Config{Name: "web"}, Deps{Engine: eng, Bundle: Bundle{Source: []byte("x")}, Store: &countingStore{}, Gateway: http.NotFoundHandler(), Report: rep.add})
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	deadline := time.Now().Add(5 * time.Second)
	for len(rep.all()) == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if len(rep.all()) != 1 || !strings.Contains(rep.all()[0].Error(), "does not compile") {
		t.Fatalf("reports: %v", rep.all())
	}
}

// Break-proof: 50 bots asking for one uncached URL at once cause ONE render.
func TestOneRenderPerURLInFlight(t *testing.T) {
	gate := make(chan struct{})
	var entered atomic.Int64
	f := newFixture(t, func(ctx context.Context, url string, h Host) (Result, error) {
		entered.Add(1)
		<-gate
		return Result{HTML: "once"}, nil
	}, func(c *Config, _ *Deps) { c.Pool.Max = 8; c.Timeout = 5 * time.Second })
	var wg sync.WaitGroup
	codes := make([]int, 50)
	for i := range codes {
		wg.Add(1)
		go func() {
			defer wg.Done()
			w, _ := f.get("/same", googlebot)
			codes[i] = w.Code
		}()
	}
	deadline := time.Now().Add(5 * time.Second)
	for f.h.stats.Joined.Load() < 49 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	close(gate)
	wg.Wait()
	if n := f.eng.renders.Load(); n != 1 {
		t.Fatalf("%d renders for 50 concurrent requests of one URL, want 1", n)
	}
	for i, c := range codes {
		if c != 200 {
			t.Fatalf("request %d: %d", i, c)
		}
	}
}

type countingLimiter struct {
	calls atomic.Int64
	allow bool
}

func (l *countingLimiter) AllowRequest(*http.Request) bool {
	l.calls.Add(1)
	return l.allow
}

// Break-proof: the miss limiter is consulted only by a request that starts
// a render — never on a hit.
func TestMissLimiterNeverOnAHit(t *testing.T) {
	lim := &countingLimiter{allow: true}
	f := newFixture(t, page(""), func(_ *Config, d *Deps) { d.Limiter = lim })
	for i := 0; i < 20; i++ {
		if w, _ := f.get("/hot", googlebot); w.Code != 200 {
			t.Fatalf("request %d: %d", i, w.Code)
		}
	}
	if lim.calls.Load() != 1 || f.eng.renders.Load() != 1 {
		t.Fatalf("limiter consulted %d times for 1 miss + 19 hits (renders %d)", lim.calls.Load(), f.eng.renders.Load())
	}
	lim.allow = false
	w, _ := f.get("/cold", googlebot)
	if w.Code != 503 || w.Header().Get("Retry-After") != "30" {
		t.Fatalf("a limited miss: %d", w.Code)
	}
	if w, _ := f.get("/hot", googlebot); w.Code != 200 {
		t.Fatalf("a hit was limited: %d", w.Code)
	}
}

func TestDefaultMissLimiterIsPerAddress(t *testing.T) {
	f := newFixture(t, page(""), func(c *Config, _ *Deps) { c.MissPerMinute = 1; c.MissBurst = 2 })
	codes := []int{}
	for i := 0; i < 3; i++ {
		w, _ := f.get(fmt.Sprintf("/p/%d", i), googlebot)
		codes = append(codes, w.Code)
	}
	if codes[0] != 200 || codes[1] != 200 || codes[2] != 503 {
		t.Fatalf("codes %v, want 200 200 503 (burst 2)", codes)
	}
}

// renderReading returns a render that reads entity e through the API: the
// fixture's gateway handler notes it, as the gateway's interceptor would.
func renderReading(e Entity, during func()) renderFunc {
	return func(ctx context.Context, url string, host Host) (Result, error) {
		if _, err := host.Fetch(ctx, HostRequest{Method: "GET", URL: "/api/" + e.Message}); err != nil {
			return Result{}, err
		}
		if during != nil {
			during()
		}
		return Result{HTML: url}, nil
	}
}

// noteAPI notes the entity named by the path's last segment.
type noteAPI struct{}

func (noteAPI) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	msg := r.URL.Path[strings.LastIndex(r.URL.Path, "/")+1:]
	ReadsFrom(r.Context()).Note(Entity{Group: "shop.v1", Message: msg})
	_, _ = w.Write([]byte("{}"))
}

// Break-proof: a w17.invalidate of type T drops the page that read T and
// keeps the page that read U.
func TestInvalidateDropsOnlyPagesOfThatType(t *testing.T) {
	f := newFixture(t, func(ctx context.Context, url string, host Host) (Result, error) {
		typ := "Order"
		if strings.HasSuffix(url, "/u") {
			typ = "User"
		}
		return renderReading(Entity{"shop.v1", typ}, nil)(ctx, url, host)
	}, func(_ *Config, d *Deps) { d.Gateway = noteAPI{} })
	bus := eventbus.NewMemoryBus()
	stop, err := f.h.Stamps().Subscribe(context.Background(), bus, []string{"default"})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = stop(context.Background()) }()
	f.get("/t", googlebot)
	f.get("/u", googlebot)
	if f.eng.renders.Load() != 2 {
		t.Fatal("setup")
	}
	f.clock.advance(time.Second)
	if err := eventbus.EmitInvalidate(context.Background(), bus, "default", "shop.v1", "Order", nil); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		st, _ := f.h.Stamps().Max(context.Background(), []Entity{{"shop.v1", "Order"}})
		if !st.IsZero() || time.Now().After(deadline) {
			break
		}
		time.Sleep(time.Millisecond)
	}
	f.clock.advance(time.Second)
	f.get("/t", googlebot)
	f.get("/u", googlebot)
	if n := f.eng.renders.Load(); n != 3 {
		t.Fatalf("renders = %d, want 3: the Order page again, the User page from the cache", n)
	}
	// The stamp is in the store: a new replica (fresh memory) sees it.
	fresh := NewStamps(f.store, "ssr-pages", "web", f.clock.now)
	if st, _ := fresh.Max(context.Background(), []Entity{{"shop.v1", "Order"}}); st.IsZero() {
		t.Fatal("the stamp is not in the store")
	}
}

// Break-proof: an invalidation that arrives WHILE a page renders leaves that
// page stale (renderedAt is the render's start).
func TestEventDuringRenderLeavesThePageStale(t *testing.T) {
	var f *fixture
	once := sync.Once{}
	f = newFixture(t, func(ctx context.Context, url string, host Host) (Result, error) {
		return renderReading(Entity{"shop.v1", "Order"}, func() {
			once.Do(func() {
				f.clock.advance(time.Millisecond)
				_ = f.h.Stamps().Bump(ctx, Entity{"shop.v1", "Order"}, f.clock.now())
				f.clock.advance(time.Millisecond)
			})
		})(ctx, url, host)
	}, func(_ *Config, d *Deps) { d.Gateway = noteAPI{} })
	f.get("/t", googlebot)
	f.get("/t", googlebot)
	if n := f.eng.renders.Load(); n != 2 {
		t.Fatalf("renders = %d, want 2: the page rendered across an invalidation is stale", n)
	}
	f.get("/t", googlebot)
	if n := f.eng.renders.Load(); n != 2 {
		t.Fatalf("renders = %d: the second render is fresh", n)
	}
}

// Break-proof: a page older than the TTL is rendered again.
func TestTTL(t *testing.T) {
	f := newFixture(t, page(""), func(c *Config, _ *Deps) { c.TTL = time.Hour })
	f.get("/", googlebot)
	f.clock.advance(59 * time.Minute)
	f.get("/", googlebot)
	if f.eng.renders.Load() != 1 {
		t.Fatal("a page younger than the TTL was rendered again")
	}
	f.clock.advance(2 * time.Minute)
	f.get("/", googlebot)
	if f.eng.renders.Load() != 2 {
		t.Fatal("a page older than the TTL was served")
	}
}

// Break-proof: there is no memory tier — every hit reads the store.
func TestEveryHitReadsTheStore(t *testing.T) {
	f := newFixture(t, page(""))
	f.get("/", googlebot)
	before := f.store.opens.Load()
	for i := 0; i < 5; i++ {
		f.get("/", googlebot)
	}
	if got := f.store.opens.Load() - before; got != 5 {
		t.Fatalf("5 hits read the store %d times, want 5 (no memory tier)", got)
	}
	if f.eng.renders.Load() != 1 {
		t.Fatal("hits rendered")
	}
}

// Break-proof: a preview bot gets the head only (previews: head), a crawler
// the full page, from the same cached entry.
func TestPreviewGetsHeadCrawlerGetsPage(t *testing.T) {
	f := newFixture(t, func(context.Context, string, Host) (Result, error) {
		return Result{HTML: "<main>body</main>", Head: `<meta property="og:title" content="T">`}, nil
	})
	pw, _ := f.get("/a", twitter)
	cw, _ := f.get("/a", googlebot)
	if f.eng.renders.Load() != 1 {
		t.Fatalf("renders %d", f.eng.renders.Load())
	}
	mustContain(t, pw.Body.String(), `og:title`)
	if strings.Contains(pw.Body.String(), "<main>body</main>") {
		t.Fatal("a preview bot got the body under previews: head")
	}
	mustContain(t, cw.Body.String(), "<main>body</main>")
	mustContain(t, cw.Body.String(), "og:title")
	full := newFixture(t, page(""), func(c *Config, _ *Deps) { c.Previews = PreviewsFull })
	w, _ := full.get("/a", twitter)
	mustContain(t, w.Body.String(), "<p>https://example.com/a</p>")
}

func TestRedirectAndNotFoundPassThrough(t *testing.T) {
	f := newFixture(t, func(_ context.Context, url string, _ Host) (Result, error) {
		if strings.HasSuffix(url, "/old") {
			return Result{Status: 301, Location: "/new"}, nil
		}
		return Result{Status: 404, HTML: "gone"}, nil
	})
	w, _ := f.get("/old", googlebot)
	if w.Code != 301 || w.Header().Get("Location") != "/new" {
		t.Fatalf("redirect: %d %q", w.Code, w.Header().Get("Location"))
	}
	w, _ = f.get("/missing", googlebot)
	if w.Code != 404 {
		t.Fatalf("404 passed as %d", w.Code)
	}
	mustContain(t, w.Body.String(), "gone")
	for _, l := range []string{"//evil.example", "javascript:alert(1)", "/a\r\nSet-Cookie: x=1"} {
		res := Result{Status: 307, Location: l}
		if checkResult(&res) == nil {
			t.Errorf("location %q accepted", l)
		}
	}
}

func TestKillSwitch(t *testing.T) {
	var cfg Config
	cfg.Prefix = "APP"
	if err := cfg.ApplyEnv(func(k string) string {
		if k == "APP_SSR" {
			return "off"
		}
		return ""
	}); err != nil || !cfg.Off {
		t.Fatalf("APP_SSR=off: Off=%v err=%v", cfg.Off, err)
	}
	f := newFixture(t, page(""), func(c *Config, _ *Deps) { c.Off = true })
	w, ok := f.get("/", googlebot)
	if ok || f.eng.renders.Load() != 0 || f.eng.spawned.Load() != 0 {
		t.Fatal("rendered with the kill switch off")
	}
	if !strings.Contains(w.Header().Get("Vary"), "User-Agent") {
		t.Error("the kill switch dropped Vary")
	}
	if err := (&Config{Prefix: "B"}).ApplyEnv(func(k string) string {
		if k == "B_SSR" {
			return "maybe"
		}
		return ""
	}); err == nil {
		t.Error("B_SSR=maybe accepted")
	}
}

func TestPlaceholderBundleRendersNothing(t *testing.T) {
	var logs []string
	f := newFixture(t, page(""), func(_ *Config, d *Deps) {
		d.Bundle.Source = []byte("/* " + PlaceholderMarker + " */")
		d.Logf = func(f string, a ...any) { logs = append(logs, fmt.Sprintf(f, a...)) }
	})
	if _, ok := f.get("/", googlebot); ok {
		t.Fatal("a placeholder bundle rendered")
	}
	if len(logs) == 0 || !strings.Contains(logs[0], "placeholder") {
		t.Fatalf("not logged: %v", logs)
	}
}

func TestRenderDoesNotSeeTheBotsRequest(t *testing.T) {
	var seen context.Context
	f := newFixture(t, func(ctx context.Context, url string, h Host) (Result, error) {
		seen = ctx
		return Result{HTML: url}, nil
	})
	type key struct{}
	r := httptest.NewRequest("GET", "/x", nil).WithContext(context.WithValue(context.Background(), key{}, "bot"))
	r.Header.Set("User-Agent", googlebot)
	f.h.ServePage(httptest.NewRecorder(), r, []byte(testShell))
	if seen == nil || seen.Value(key{}) != nil {
		t.Fatal("the render's context carries the bot request's values")
	}
}

// The stamp key refuses names that are not proto names (an event is input).
func TestStampRefusesPathNames(t *testing.T) {
	f := newFixture(t, page(""))
	for _, e := range []Entity{{"../x", "Y"}, {"a", "b/c"}, {"", "Y"}} {
		if err := f.h.Stamps().Bump(context.Background(), e, time.Now()); err == nil {
			t.Errorf("%v accepted", e)
		}
	}
	before := f.store.puts.Load()
	b, _ := proto.Marshal(&w17pb.InvalidateEvent{Group: "../../etc", Message: "passwd"})
	_ = f.h.Stamps().Handle(context.Background(), eventbus.W17InvalidateTopic, b)
	if f.store.puts.Load() != before {
		t.Fatal("an invalidation naming a path was written")
	}
}
