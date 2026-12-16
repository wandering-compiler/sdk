package httproute_test

import (
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"testing"

	"github.com/wandering-compiler/sdk/go/lib/httproute"
	"github.com/wandering-compiler/sdk/go/lib/oauthas"
)

// The generated gateway mounts the OAuth server on its Front.
var _ oauthas.Router = (*httproute.Front)(nil)

func serve(h http.Handler, method, target string) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(method, target, nil))
	return w
}

func named(name string) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-H", name)
		w.Header().Set("X-Id", httproute.PathValue(r, "id"))
	})
}

func envelope(code int, tag string) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("X-Refusal", tag)
		w.WriteHeader(code)
	})
}

func frozen(t *testing.T, r *httproute.Router) *httproute.Router {
	t.Helper()
	if err := r.Freeze(); err != nil {
		t.Fatal(err)
	}
	return r
}

func TestHEADOnlyWhereDeclared(t *testing.T) {
	r := httproute.NewRouter(envelope(404, "nf"), envelope(405, "mna"))
	r.Handle("GET", "/notes/{id}", named("get"))
	r.Handle("DELETE", "/notes/{id}", named("del"))
	r.HandleSubtree("/files/", named("dl"), "GET", "HEAD")
	frozen(t, r)

	w := serve(r, "HEAD", "/notes/7")
	if w.Code != 405 || w.Header().Get("X-H") != "" || w.Header().Get("X-Refusal") != "mna" {
		t.Fatalf("HEAD on a GET route: %d %v", w.Code, w.Header())
	}
	if got := w.Header().Get("Allow"); got != "DELETE, GET" {
		t.Fatalf("Allow = %q, want DELETE, GET (no HEAD: it is not declared)", got)
	}
	if w := serve(r, "HEAD", "/files/a/b.png"); w.Code != 200 || w.Header().Get("X-H") != "dl" {
		t.Fatalf("declared HEAD: %d %v", w.Code, w.Header())
	}
	if w := serve(r, "GET", "/notes/7"); w.Header().Get("X-H") != "get" || w.Header().Get("X-Id") != "7" {
		t.Fatalf("GET: %v", w.Header())
	}
}

func TestAllowIsPerPath(t *testing.T) {
	r := httproute.NewRouter(envelope(404, "nf"), envelope(405, "mna"))
	r.Handle("GET", "/a", named("a"))
	r.Handle("POST", "/a", named("a"))
	r.Handle("PUT", "/b/{id}", named("b"))
	r.Handle("PATCH", "/b/me", named("me"))
	frozen(t, r)
	for _, c := range []struct{ method, target, allow string }{
		{"DELETE", "/a", "GET, POST"},
		{"GET", "/b/7", "PUT"},
		{"GET", "/b/me", "PATCH, PUT"}, // PUT /b/{id} serves /b/me too
	} {
		w := serve(r, c.method, c.target)
		if w.Code != 405 || w.Header().Get("Allow") != c.allow {
			t.Errorf("%s %s: %d Allow=%q, want 405 %q", c.method, c.target, w.Code, w.Header().Get("Allow"), c.allow)
		}
	}
	w := serve(r, "GET", "/nope")
	if w.Code != 404 || w.Header().Get("X-Refusal") != "nf" || w.Header().Get("Allow") != "" {
		t.Fatalf("unknown path: %d %v", w.Code, w.Header())
	}
}

func TestPatternsAreExact(t *testing.T) {
	r := httproute.NewRouter(nil, nil)
	r.Handle("GET", "/x/", named("slash"))
	r.Handle("GET", "/y", named("y"))
	frozen(t, r)
	if w := serve(r, "GET", "/x/deeper"); w.Code != 404 {
		t.Fatalf("a trailing slash must not make a subtree: %d", w.Code)
	}
	if w := serve(r, "GET", "/x/"); w.Header().Get("X-H") != "slash" {
		t.Fatalf("/x/: %v", w.Header())
	}
	if w := serve(r, "GET", "/y/"); w.Code != 404 {
		t.Fatalf("/y/: %d", w.Code)
	}
}

func TestUncleanPathRedirectsWithoutRunningAHandler(t *testing.T) {
	ran := false
	r := httproute.NewRouter(nil, nil)
	r.Handle("POST", "/api/{id}", http.HandlerFunc(func(http.ResponseWriter, *http.Request) { ran = true }))
	frozen(t, r)
	for _, target := range []string{"/x/../api/1", "//api/1", "/./api/1"} {
		w := serve(r, "POST", target)
		if w.Code/100 != 3 || w.Header().Get("Location") != "/api/1" || ran {
			t.Fatalf("%s: %d Location=%q ran=%v", target, w.Code, w.Header().Get("Location"), ran)
		}
	}
}

func TestPathValueIsDecoded(t *testing.T) {
	r := httproute.NewRouter(nil, nil)
	r.Handle("GET", "/n/{id}", named("n"))
	frozen(t, r)
	if w := serve(r, "GET", "/n/a%2Fb"); w.Header().Get("X-Id") != "a/b" {
		t.Fatalf("id = %q", w.Header().Get("X-Id"))
	}
}

func TestGroupPrefixAndMiddleware(t *testing.T) {
	var order []string
	mw := func(tag string) func(http.Handler) http.Handler {
		return func(next http.Handler) http.Handler {
			return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				order = append(order, tag)
				next.ServeHTTP(w, r)
			})
		}
	}
	r := httproute.NewRouter(nil, nil)
	admin := r.Group("/admin", mw("edge"))
	admin.Handle("POST", "/api/authenticate", named("login"))
	authed := admin.Group("", mw("auth1"), mw("auth2"))
	authed.Handle("GET", "/api/whoami", named("whoami"))
	r.Handle("", "/admin", named("spa"))
	r.HandleSubtree("/admin/", named("spa"))
	frozen(t, r)

	serve(r, "GET", "/admin/api/whoami")
	if strings.Join(order, ",") != "edge,auth1,auth2" {
		t.Fatalf("order = %v", order)
	}
	order = nil
	if w := serve(r, "POST", "/admin/api/authenticate"); w.Header().Get("X-H") != "login" || strings.Join(order, ",") != "edge" {
		t.Fatalf("public route: %v %v", w.Header(), order)
	}
	order = nil
	for _, p := range []string{"/admin", "/admin/", "/admin/users/7"} {
		if w := serve(r, "GET", p); w.Header().Get("X-H") != "spa" || len(order) != 0 {
			t.Fatalf("%s: %v order=%v (the SPA is outside the groups)", p, w.Header(), order)
		}
	}
	// A method the API route does not serve falls to the method-less SPA.
	if w := serve(r, "DELETE", "/admin/api/whoami"); w.Header().Get("X-H") != "spa" {
		t.Fatalf("DELETE under the SPA: %d %v", w.Code, w.Header())
	}
	// HEAD on the GET-only API route is refused, with the route's Allow.
	if w := serve(r, "HEAD", "/admin/api/whoami"); w.Code != 405 || w.Header().Get("Allow") != "GET" {
		t.Fatalf("HEAD under the SPA: %d %v", w.Code, w.Header())
	}
}

func TestFreezeReportsRegistrationFailures(t *testing.T) {
	for name, reg := range map[string]func(*httproute.Router){
		"duplicate": func(r *httproute.Router) {
			r.Handle("POST", "/a/{x}", named("1"))
			r.Handle("POST", "/a/{y}", named("2"))
		},
		"bad wildcard": func(r *httproute.Router) { r.Handle("GET", "/a/{x-y}", named("1")) },
		"relative":     func(r *httproute.Router) { r.Handle("GET", "a", named("1")) },
		"bad method":   func(r *httproute.Router) { r.Handle("get", "/a", named("1")) },
		"bad subtree":  func(r *httproute.Router) { r.HandleSubtree("/a", named("1")) },
		"nil handler":  func(r *httproute.Router) { r.Handle("GET", "/a", nil) },
	} {
		r := httproute.NewRouter(nil, nil)
		reg(r)
		if err := r.Freeze(); err == nil {
			t.Errorf("%s: Freeze accepted it", name)
		}
		if w := serve(r, "GET", "/a"); w.Code != 500 {
			t.Errorf("%s: a router whose Freeze failed served %d", name, w.Code)
		}
	}
}

func TestHandleAfterFreezePanics(t *testing.T) {
	r := frozen(t, httproute.NewRouter(nil, nil))
	defer func() {
		if recover() == nil {
			t.Fatal("no panic")
		}
	}()
	r.Handle("GET", "/late", named("late"))
}

func TestNotFrozenServesNothing(t *testing.T) {
	r := httproute.NewRouter(nil, nil)
	r.Handle("GET", "/a", named("a"))
	if w := serve(r, "GET", "/a"); w.Code != 500 || w.Header().Get("X-H") != "" {
		t.Fatalf("%d %v", w.Code, w.Header())
	}
}

// TestFreezeRefusesHTTPMuxGo121 re-runs this test binary with the setting
// that turns ServeMux back into its pre-1.22 matcher.
func TestFreezeRefusesHTTPMuxGo121(t *testing.T) {
	if os.Getenv("W17_HTTPROUTE_CHILD") == "1" {
		r := httproute.NewRouter(nil, nil)
		r.Handle("GET", "/a/{id}", named("a"))
		if err := r.Freeze(); err == nil || !strings.Contains(err.Error(), "httpmuxgo121") {
			t.Fatalf("Freeze = %v, want the httpmuxgo121 refusal", err)
		}
		return
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestFreezeRefusesHTTPMuxGo121$")
	cmd.Env = append(os.Environ(), "W17_HTTPROUTE_CHILD=1", "GODEBUG=httpmuxgo121=1")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("child: %v\n%s", err, out)
	}
}

func TestFront(t *testing.T) {
	api := httproute.NewRouter(envelope(404, "nf"), envelope(405, "mna"))
	api.Handle("GET", "/api/x", named("x"))
	frozen(t, api)
	f := httproute.NewFront(api, envelope(405, "front"))
	f.HandleMethod("GET", "/healthz", named("health"))
	f.Handle("/oauth/token", named("token"))

	if w := serve(f, "GET", "/healthz"); w.Header().Get("X-H") != "health" {
		t.Fatalf("healthz: %v", w.Header())
	}
	if w := serve(f, "HEAD", "/healthz"); w.Code != 405 || w.Header().Get("Allow") != "GET" || w.Header().Get("X-Refusal") != "front" {
		t.Fatalf("HEAD healthz: %d %v", w.Code, w.Header())
	}
	if w := serve(f, "POST", "/oauth/token"); w.Header().Get("X-H") != "token" {
		t.Fatalf("token: %v", w.Header())
	}
	if w := serve(f, "GET", "/api/x"); w.Header().Get("X-H") != "x" {
		t.Fatalf("api: %v", w.Header())
	}
	if w := serve(f, "GET", "/nope"); w.Code != 404 || w.Header().Get("X-Refusal") != "nf" {
		t.Fatalf("miss: %d %v", w.Code, w.Header())
	}
	for _, bad := range []func(){
		func() { f.HandleMethod("GET", "/healthz", named("again")) },
		func() { f.Handle("healthz", named("rel")) },
	} {
		func() {
			defer func() {
				if recover() == nil {
					t.Error("no panic")
				}
			}()
			bad()
		}()
	}
}

// Overlaps ServeMux cannot order on its own (each route more specific than
// the other somewhere) are served by the rule the declarations were written
// against: the literal segment wins at the first segment the routes differ.
// These are the shapes the examples declare.
func TestOverlapsServeTheLiteralFirst(t *testing.T) {
	r := httproute.NewRouter(envelope(404, "nf"), envelope(405, "mna"))
	r.Handle("GET", "/tasks/{id}/with-category", named("withcat"))
	r.Handle("GET", "/tasks/milestones/{id}", named("milestone"))
	r.Handle("GET", "/tasks/{id}", named("task"))
	r.Handle("DELETE", "/tasks/{id}", named("deltask"))
	r.Handle("GET", "/notes/quotes/{id}", named("quote"))
	r.Handle("GET", "/notes/{id}/text", named("text"))
	r.Handle("GET", "/notes/{id}/marks/{mark}", named("marks"))
	r.HandleSubtree("/notes/files/", named("dl"), "GET", "HEAD")
	frozen(t, r)
	for _, c := range []struct{ method, target, want string }{
		{"GET", "/tasks/milestones/with-category", "milestone"},
		{"GET", "/tasks/7/with-category", "withcat"},
		{"GET", "/tasks/milestones/9", "milestone"},
		{"GET", "/tasks/7", "task"},
		{"GET", "/notes/quotes/text", "quote"},
		{"GET", "/notes/5/text", "text"},
		{"GET", "/notes/files/marks/x", "dl"},
		{"HEAD", "/notes/files/a.png", "dl"},
		{"GET", "/notes/5/marks/x", "marks"},
	} {
		if w := serve(r, c.method, c.target); w.Header().Get("X-H") != c.want {
			t.Errorf("%s %s: served %q (%d), want %q", c.method, c.target, w.Header().Get("X-H"), w.Code, c.want)
		}
	}
	if w := serve(r, "GET", "/tasks/7/with-category"); w.Header().Get("X-Id") != "7" {
		t.Errorf("path value across layers: %q", w.Header().Get("X-Id"))
	}
	if w := serve(r, "POST", "/tasks/7"); w.Code != 405 || w.Header().Get("Allow") != "DELETE, GET" {
		t.Errorf("405 across layers: %d %q", w.Code, w.Header().Get("Allow"))
	}
	if w := serve(r, "HEAD", "/tasks/7/with-category"); w.Code != 405 || w.Header().Get("Allow") != "GET" {
		t.Errorf("HEAD across layers: %d %q", w.Code, w.Header().Get("Allow"))
	}
	if w := serve(r, "GET", "/nope"); w.Code != 404 || w.Header().Get("X-Refusal") != "nf" {
		t.Errorf("404 across layers: %d", w.Code)
	}
	if w := serve(r, "GET", "/tasks/x/../7"); w.Code != 301 || w.Header().Get("Location") != "/tasks/7" {
		t.Errorf("unclean path across layers: %d %q", w.Code, w.Header().Get("Location"))
	}
}
