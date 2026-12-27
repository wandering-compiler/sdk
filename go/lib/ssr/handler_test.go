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
			if f.store.puts.Load() != 0 || f.eng.closed.Load() != 2 { // the boot check's runtime, and the failed one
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
	// The stamp is in the store: a new replica (fresh memory) sees it. Bump
	// writes memory first and the store after it, so the store is waited for
	// as the memory was (reading it at once raced the write).
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(time.Millisecond) {
		fresh := NewStamps(f.store, "ssr-pages", "web", f.clock.now)
		if st, _ := fresh.Max(context.Background(), []Entity{{"shop.v1", "Order"}}); !st.IsZero() {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the stamp is not in the store")
		}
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
	if !strings.Contains(strings.Join(logs, "\n"), "placeholder") {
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

// Break-proof (review M1): an encoded spelling of an excluded route is the
// excluded route; an encoded slash is not rendered at all.
func TestExcludedRouteCannotBeReachedEncoded(t *testing.T) {
	f := newFixture(t, page(""))
	for _, target := range []string{"/blog/%2e%2e/account/settings", "/%61ccount/settings", "/Account/settings", "/blog/.%2E/account"} {
		w, ok := f.get(target, googlebot)
		if !ok || w.Header().Get("X-Robots-Tag") != "noindex" {
			t.Errorf("%s: served=%v X-Robots-Tag=%q, want the noindex shell", target, ok, w.Header().Get("X-Robots-Tag"))
		}
	}
	if _, ok := f.get("/account%2Fsettings", googlebot); ok {
		t.Error("/account%2Fsettings was served by SSR")
	}
	if n := f.eng.renders.Load(); n != 0 {
		t.Fatalf("%d renders of an excluded route", n)
	}
	// What is matched is what is rendered and keyed.
	var urls []string
	g := newFixture(t, func(_ context.Context, url string, _ Host) (Result, error) {
		urls = append(urls, url)
		return Result{HTML: "x"}, nil
	})
	g.get("/blog/%2e%2e/shop", googlebot)
	g.get("/%73hop", googlebot)
	if len(urls) != 1 || urls[0] != "https://example.com/shop" {
		t.Fatalf("rendered %v, want one render of https://example.com/shop", urls)
	}
}

// Break-proof (review M2): a bundle that does not compile — or whose
// runtime does not start — gives bots the shell (as the placeholder does),
// never a 503 for ever; it is reported at boot and again every
// BrokenReportEvery, not on every request. Routes keep their decision.
func TestBrokenBundleGivesTheShellAndIsReportedPeriodically(t *testing.T) {
	for name, opt := range map[string]option{
		"compile": func(_ *Config, d *Deps) { d.Engine.(*fakeEngine).compileErr = errors.New("SyntaxError") },
		"spawn":   func(_ *Config, d *Deps) { d.Engine.(*fakeEngine).spawnErr = errors.New("TypeError at top level") },
	} {
		t.Run(name, func(t *testing.T) {
			f := newFixture(t, page(""), opt)
			waitReports(t, f.reports, 1)
			for i := 0; i < 5; i++ {
				if w, ok := f.get("/", googlebot); ok {
					t.Fatalf("a broken bundle answered %d (Retry-After %q), want the shell", w.Code, w.Header().Get("Retry-After"))
				}
			}
			if w, ok := f.get("/account/x", googlebot); !ok || w.Header().Get("X-Robots-Tag") != "noindex" {
				t.Error("an excluded route lost its noindex shell")
			}
			if n := len(f.reports.all()); n != 1 {
				t.Fatalf("%d reports after 6 requests, want 1 (boot)", n)
			}
			f.clock.advance(BrokenReportEvery)
			f.get("/", googlebot)
			f.get("/", googlebot)
			if n := len(f.reports.all()); n != 2 {
				t.Fatalf("%d reports after BrokenReportEvery, want 2", n)
			}
			if f.eng.renders.Load() != 0 {
				t.Fatal("a broken bundle rendered")
			}
		})
	}
}

// While the bundle loads, routes that are excluded or not included get their
// shell; only a page that would be rendered gets 503.
func TestLoadingDecidesTheRouteFirst(t *testing.T) {
	gate := make(chan struct{})
	f := newFixture(t, page(""), func(c *Config, d *Deps) {
		c.Include = []string{"/blog/**"}
		d.Engine.(*fakeEngine).gate = gate
	})
	var open sync.Once
	t.Cleanup(func() { open.Do(func() { close(gate) }) })
	if w, ok := f.get("/account/x", googlebot); !ok || w.Code != 200 || w.Header().Get("X-Robots-Tag") != "noindex" {
		t.Errorf("excluded while loading: served=%v code=%d", ok, w.Code)
	}
	if _, ok := f.get("/shop", googlebot); ok {
		t.Error("a route not included got 503 while loading")
	}
	if w, ok := f.get("/blog/a", googlebot); !ok || w.Code != 503 {
		t.Errorf("an included route while loading: served=%v code=%d", ok, w.Code)
	}
}

// Break-proof (review L2): a page whose render chose a 5xx (or 429) is
// served as it is, but neither stored nor publicly cacheable.
func TestRenderChosen5xxIsNotCached(t *testing.T) {
	for _, st := range []int{500, 503, 429} {
		t.Run(fmt.Sprint(st), func(t *testing.T) {
			f := newFixture(t, func(context.Context, string, Host) (Result, error) {
				return Result{Status: st, HTML: "oops"}, nil
			})
			w, ok := f.get("/x", googlebot)
			if !ok || w.Code != st {
				t.Fatalf("served=%v code=%d", ok, w.Code)
			}
			if cc := w.Header().Get("Cache-Control"); cc != "no-store" {
				t.Errorf("Cache-Control %q, want no-store", cc)
			}
			if n := f.store.puts.Load(); n != 0 {
				t.Fatalf("a %d render was stored", st)
			}
			f.get("/x", googlebot)
			if n := f.eng.renders.Load(); n != 2 {
				t.Fatalf("renders = %d, want 2", n)
			}
		})
	}
}

// Break-proof (review L4): a panic in a render releases its pool slot,
// discards the runtime, is reported and answers 503.
func TestRenderPanicReleasesTheSlot(t *testing.T) {
	f := newFixture(t, func(_ context.Context, url string, _ Host) (Result, error) {
		if strings.HasSuffix(url, "/boom") {
			panic("engine bug")
		}
		return Result{HTML: "ok"}, nil
	}, func(c *Config, _ *Deps) {
		c.Pool.Max = 2
		c.Timeout = 200 * time.Millisecond
	})
	for i := 0; i < 3; i++ {
		w, ok := f.get("/boom", googlebot)
		if !ok || w.Code != 503 || w.Header().Get("Retry-After") != "30" {
			t.Fatalf("panic %d: served=%v code=%d", i, ok, w.Code)
		}
	}
	if w, _ := f.get("/fine", googlebot); w.Code != 200 {
		t.Fatalf("after 3 panics on a pool of 2: %d (a slot leaked)", w.Code)
	}
	var failed *RenderFailedError
	if errs := f.reports.all(); len(errs) != 3 || !errors.As(errs[0], &failed) || !strings.Contains(errs[0].Error(), "engine bug") {
		t.Fatalf("reports: %v", errs)
	}
	if n := f.eng.closed.Load(); n != 4 {
		t.Fatalf("%d runtimes closed, want 4 (the boot check's, and each panicked one discarded)", n)
	}
}

// Break-proof (review L3): a Location a URL parser would turn into another
// host is refused — control characters, whitespace and backslashes anywhere.
func TestRedirectLocationRefusesWhatAParserRewrites(t *testing.T) {
	for _, l := range []string{"/\t/evil.example", "/\n/evil.example", "/\\evil.example", "\\/evil.example", "/a\\b", "/a\x00", " /x", "/x y", "/\x7f/x", "https://good.example\\@evil.example", "http:\\\\evil.example"} {
		res := Result{Status: 302, Location: l}
		if checkResult(&res) == nil {
			t.Errorf("location %q accepted", l)
		}
	}
	for _, l := range []string{"/new", "/a?b=c%20d#e", "https://example.com/x"} {
		res := Result{Status: 302, Location: l}
		if err := checkResult(&res); err != nil {
			t.Errorf("location %q refused: %v", l, err)
		}
	}
}

// Review N5: a hit's max-age is what is left of the TTL.
func TestHitMaxAgeIsTheRemainingTTL(t *testing.T) {
	f := newFixture(t, page(""), func(c *Config, _ *Deps) { c.TTL = 2 * time.Hour })
	w, _ := f.get("/", googlebot)
	if cc := w.Header().Get("Cache-Control"); cc != "public, max-age=7200" {
		t.Fatalf("fresh render: %q", cc)
	}
	f.clock.advance(90 * time.Minute)
	w, _ = f.get("/", googlebot)
	if cc := w.Header().Get("Cache-Control"); cc != "public, max-age=1800" {
		t.Fatalf("hit after 90m: %q", cc)
	}
}

// Review N7: Config.Heap and Config.Locale reach the engine.
func TestHeapAndLocaleReachTheEngine(t *testing.T) {
	f := newFixture(t, page(""), func(c *Config, _ *Deps) {
		c.Heap = 64 << 20
		c.Locale = "cs-CZ"
	})
	if f.eng.heap != 64<<20 || f.eng.locale != "cs-CZ" {
		t.Fatalf("engine got heap=%d locale=%q", f.eng.heap, f.eng.locale)
	}
}

// Review N3: a replica bumping an older stamp does not overwrite a later
// one another replica stored.
func TestStampBumpKeepsTheLaterStoredStamp(t *testing.T) {
	f := newFixture(t, page(""))
	e := Entity{Group: "shop", Message: "Widget"}
	t1 := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	t2 := t1.Add(time.Minute)
	a := NewStamps(f.store, "ssr-pages", "web", nil)
	b := NewStamps(f.store, "ssr-pages", "web", nil)
	if err := a.Bump(context.Background(), e, t2); err != nil {
		t.Fatal(err)
	}
	if err := b.Bump(context.Background(), e, t1); err != nil {
		t.Fatal(err)
	}
	c := NewStamps(f.store, "ssr-pages", "web", nil)
	if got, err := c.Max(context.Background(), []Entity{e}); err != nil || !got.Equal(t2) {
		t.Fatalf("stored stamp %v (%v), want %v", got, err, t2)
	}
}

// Review 2, N3: a worker that refuses to run unconfined is reported as
// such — an IsolationError — not as a bundle that does not compile.
func TestIsolationRefusalIsItsOwnError(t *testing.T) {
	refusal := fmt.Errorf("the worker said: %w", ErrIsolation)
	f := newFixture(t, page(""), func(_ *Config, d *Deps) {
		d.Engine.(*fakeEngine).compileErr = refusal
	})
	waitReports(t, f.reports, 1)
	var ie *IsolationError
	errs := f.reports.all()
	if !errors.As(errs[0], &ie) || strings.Contains(errs[0].Error(), "does not compile") || !strings.Contains(errs[0].Error(), "unconfined") {
		t.Fatalf("reported %v", errs)
	}
	if _, ok := f.get("/", googlebot); ok {
		t.Fatal("rendered without a worker")
	}
}

// Owner's rule: no runtime is kept warm by default — the boot runs the
// bundle's top level once and closes the runtime; the first bot's request
// starts one (a cold start), and render.timeout starts only after it.
func TestColdStartIsNotRenderTime(t *testing.T) {
	f := newFixture(t, page(""), func(c *Config, d *Deps) {
		c.Timeout = 100 * time.Millisecond
		d.Engine.(*fakeEngine).spawnDelay = 150 * time.Millisecond
	})
	if n, c := f.eng.spawned.Load(), f.eng.closed.Load(); n != 1 || c != 1 {
		t.Fatalf("after boot: %d spawned, %d closed; want the check's 1 and 1", n, c)
	}
	if w, _ := f.get("/x", googlebot); w.Code != 200 {
		t.Fatalf("a cold start longer than render.timeout failed the render: %d %v", w.Code, f.reports.all())
	}
	if f.eng.shape.Max != 4 || f.eng.shape.Processes != 2 || f.eng.shape.Threads != 2 {
		t.Fatalf("pool shape handed over: %+v", f.eng.shape)
	}
}

// Owner's rule: a cold start past pool.spawn is 503 with Retry-After and a
// ColdStartError.
func TestColdStartPastItsBudgetIs503(t *testing.T) {
	f := newFixture(t, page(""), func(c *Config, d *Deps) {
		c.Pool.Spawn = 50 * time.Millisecond
		d.Engine.(*fakeEngine).spawnDelay = 300 * time.Millisecond
	})
	w, _ := f.get("/x", googlebot)
	if w.Code != 503 || w.Header().Get("Retry-After") != "30" {
		t.Fatalf("%d %q", w.Code, w.Header().Get("Retry-After"))
	}
	var ce *ColdStartError
	var pb *PoolBusyError
	errs := f.reports.all()
	if len(errs) == 0 || !errors.As(errs[len(errs)-1], &ce) || errors.As(errs[len(errs)-1], &pb) {
		t.Fatalf("reported %v", errs)
	}
}

// A runtime that says it is retired (its worker process is recycled) is
// closed instead of reused, idle or coming back, and the reaper drops it.
func TestRetiredRuntimesAreNotReused(t *testing.T) {
	f := newFixture(t, page(""), func(c *Config, _ *Deps) { c.Pool.Min = 1 })
	if w, _ := f.get("/a", googlebot); w.Code != 200 {
		t.Fatal(w.Code)
	}
	spawned := f.eng.spawned.Load()
	f.eng.retire.Store(true)
	if w, _ := f.get("/b", googlebot); w.Code != 200 {
		t.Fatal(w.Code)
	}
	if f.eng.spawned.Load() != spawned+1 {
		t.Fatal("a retired idle runtime was reused")
	}
	if f.h.pool.idleCount() != 0 {
		t.Fatal("a retired runtime went back to the pool")
	}
}
