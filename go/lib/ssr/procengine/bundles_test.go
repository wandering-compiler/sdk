//go:build unix

package procengine_test

// The fixture server bundles (ts/ssr-fixtures, written by `make ssr-bundles`
// to lib/ssr/moejs/testdata/bundles/) on the process engine: real workers,
// the real bridge and pipeline — what a gateway runs. Without them these
// tests skip, unless W17_REQUIRE_SSR_BUNDLES=1 (CI) makes that a failure.

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"
	"testing/fstest"
	"time"

	"github.com/wandering-compiler/sdk/go/lib/frontendserve"
	"github.com/wandering-compiler/sdk/go/lib/kvfs/memory"
	"github.com/wandering-compiler/sdk/go/lib/ssr"
	"github.com/wandering-compiler/sdk/go/lib/ssr/procengine"
)

func loadBundle(tb testing.TB, name string) ssr.Bundle {
	tb.Helper()
	b, err := os.ReadFile(filepath.Join("..", "moejs", "testdata", "bundles", name))
	if err != nil {
		if os.Getenv("W17_REQUIRE_SSR_BUNDLES") == "1" {
			tb.Fatalf("W17_REQUIRE_SSR_BUNDLES=1 but %s is missing (make ssr-bundles): %v", name, err)
		}
		tb.Skipf("%s not built (make ssr-bundles) — skipped", name)
	}
	return ssr.Bundle{Name: name, Source: b}
}

func widget(id string) map[string]any {
	return map[string]any{"id": id, "name": "Widget " + id, "price": 1234.5, "createdAt": "2026-01-02T03:04:05Z"}
}

var widgetPath = regexp.MustCompile(`^/api/v1/widgets/([^/]+)$`)

// fixtureAPI is the gateway the fixture apps read: the agreed answers, and
// a record of what each call carried.
type fixtureAPI struct {
	mu      sync.Mutex
	headers []http.Header
	addrs   []string
}

func (a *fixtureAPI) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	a.mu.Lock()
	a.headers = append(a.headers, r.Header.Clone())
	a.addrs = append(a.addrs, r.RemoteAddr)
	a.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	var body any
	switch m := widgetPath.FindStringSubmatch(r.URL.Path); {
	case r.URL.Path == "/api/v1/widgets" && r.URL.Query().Get("page") == "1":
		items := make([]any, 25)
		for i := range items {
			items[i] = widget(fmt.Sprintf("w%d", i+1))
		}
		body = map[string]any{"items": items, "nextPageToken": "p2"}
	case m != nil:
		body = widget(m[1])
	default:
		w.WriteHeader(404)
		body = map[string]any{"code": "NOT_FOUND"}
	}
	_ = json.NewEncoder(w).Encode(body)
}

// apiHost answers like fixtureAPI without the bridge: the benchmark's
// stand-in for the prototype's mocked fetch.
type apiHost struct{ api *fixtureAPI }

func (h apiHost) Fetch(ctx context.Context, req ssr.HostRequest) (ssr.HostResponse, error) {
	r := httptest.NewRequest(req.Method, req.URL, nil).WithContext(ctx)
	w := httptest.NewRecorder()
	h.api.ServeHTTP(w, r)
	return ssr.HostResponse{Status: w.Code, Header: map[string]string{"content-type": "application/json"}, Body: w.Body.Bytes()}, nil
}

func TestFixtureBundlesRenderInWorkers(t *testing.T) {
	for _, name := range []string{"react.js", "vue.js", "svelte.js"} {
		t.Run(name, func(t *testing.T) {
			b := loadBundle(t, name)
			e := newEngine(procengine.Options{})
			if err := e.Compile(context.Background(), b); err != nil {
				t.Fatal(err)
			}
			defer e.Close()
			rt, err := e.Spawn(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = rt.Close() }()
			api := &fixtureAPI{}
			do := func(url string) ssr.Result {
				t.Helper()
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				br := ssr.NewBridge(ctx, api, "www.example.test", nil, ssr.NewReads())
				res, err := rt.Render(ctx, "https://www.example.test"+url, br)
				if err != nil {
					t.Fatalf("%s: %v", url, err)
				}
				if f := br.Failure(); f != nil {
					t.Fatalf("%s: bridge: %v", url, f)
				}
				return res
			}
			home := do("/")
			if home.Status != 200 || !strings.Contains(home.HTML, "Widget w25") || !strings.Contains(home.HTML, "$1,234.50") || !strings.Contains(home.HTML, "Jan 2, 2026") || !strings.Contains(home.Head, "<title>Widgets</title>") {
				t.Fatalf("/: %d head %q html %.400q", home.Status, home.Head, home.HTML)
			}
			if again := do("/"); again.HTML != home.HTML {
				t.Fatal("not deterministic")
			}
			if d := do("/widgets/w7"); !strings.Contains(d.HTML, "<h2>Widget w7</h2>") {
				t.Fatalf("/widgets/w7: %.300q", d.HTML)
			}
			if m := do("/missing"); m.Status != 404 || !strings.Contains(m.Head, "noindex") {
				t.Fatalf("/missing: %+v", m)
			}
			if o := do("/old"); o.Status != 307 || o.Location != "/" {
				t.Fatalf("/old: %+v", o)
			}
			api.mu.Lock()
			defer api.mu.Unlock()
			for i, h := range api.headers {
				for k := range h {
					if k != "Accept" && k != "Content-Type" && k != "Accept-Language" {
						t.Errorf("call %d carried %s", i, k)
					}
				}
				if api.addrs[i] != ssr.BridgeAddr {
					t.Errorf("call %d from %s", i, api.addrs[i])
				}
			}
		})
	}
}

const appShell = `<!doctype html><html><head><meta charset="utf-8"><title>Shell</title><!--w17-ssr-head--></head><body><div id="root"><!--w17-ssr-body--></div><script type="module" src="/assets/index-B1a2c3D4.js"></script></body></html>`

// The whole path a gateway runs: frontendserve on the frontend's host, the
// pipeline, workers running the real engine, the bridge to the gateway's
// handler. Googlebot gets the page
// with the API's rows, Twitterbot only its head, a person the shell exactly
// as without SSR.
func TestThroughTheGatewayInWorkers(t *testing.T) {
	for _, name := range []string{"react.js", "vue.js", "svelte.js"} {
		t.Run(name, func(t *testing.T) {
			b := loadBundle(t, name)
			api := &fixtureAPI{}
			eng := newEngine(procengine.Options{})
			defer eng.Close()
			h, err := ssr.New(ssr.Config{Name: "web", Prefix: "APP_GATEWAY"}, ssr.Deps{
				Engine: eng, Bundle: b, Store: memory.New(), StorePath: "ssr", Gateway: api,
				Report: func(_ context.Context, err error) { t.Errorf("reported: %v", err) },
			})
			if err != nil {
				t.Fatal(err)
			}
			defer h.Close()
			deadline := time.Now().Add(10 * time.Second)
			for !h.Ready() && time.Now().Before(deadline) {
				time.Sleep(time.Millisecond)
			}
			files := fstest.MapFS{"index.html": {Data: []byte(appShell)}, "assets/index-B1a2c3D4.js": {Data: []byte("app")}, "server/entry-server.js": {Data: b.Source}}
			opts := frontendserve.Options{Name: "web", Files: files, Hosts: []string{"www.example.test"}, Hidden: []string{"server"}}
			plain, err := frontendserve.New(api, opts)
			if err != nil {
				t.Fatal(err)
			}
			opts.Pages = h
			gw, err := frontendserve.New(api, opts)
			if err != nil {
				t.Fatal(err)
			}
			get := func(hd http.Handler, path, ua string) (*http.Response, string) {
				r := httptest.NewRequest("GET", path, nil)
				r.Host = "www.example.test"
				r.Header.Set("User-Agent", ua)
				w := httptest.NewRecorder()
				hd.ServeHTTP(w, r)
				body, _ := io.ReadAll(w.Result().Body)
				return w.Result(), string(body)
			}
			resp, body := get(gw, "/widgets/w3?utm_source=x", "Mozilla/5.0 (compatible; Googlebot/2.1)")
			if resp.StatusCode != 200 || !strings.Contains(body, "<h2>Widget w3</h2>") || strings.Contains(body, "<title>Shell</title>") {
				t.Fatalf("Googlebot: %d %.500q", resp.StatusCode, body)
			}
			_, pbody := get(gw, "/widgets/w3", "Twitterbot/1.0")
			if !strings.Contains(pbody, "Widget w3") || strings.Contains(pbody, "<h2>Widget w3</h2>") {
				t.Fatalf("Twitterbot: %.500q", pbody)
			}
			if st := h.Stats(); st.Renders.Load() != 1 || st.Hits.Load() != 1 {
				t.Fatalf("renders %d hits %d: the preview should come from the crawler's cached render", st.Renders.Load(), st.Hits.Load())
			}
			presp, person := get(gw, "/widgets/w3", "Mozilla/5.0 Firefox/140.0")
			_, before := get(plain, "/widgets/w3", "Mozilla/5.0 Firefox/140.0")
			if person != before || person != appShell {
				t.Fatalf("a person's page differs from the page without SSR")
			}
			if !strings.Contains(strings.Join(presp.Header.Values("Vary"), ","), "User-Agent") {
				t.Fatal("no Vary: User-Agent on a person's page")
			}
			if _, js := get(gw, "/server/entry-server.js", "Mozilla/5.0 (compatible; Googlebot/2.1)"); strings.Contains(js, "__ssr") {
				t.Fatal("the server bundle was served")
			}
		})
	}
}
