// Package httproute is the HTTP router every generated listener registers
// its routes on: the REST gateway, its downloads and event hub, and the
// admin. It is a thin facade over the standard library's [http.ServeMux]
// (method + path patterns, {name} wildcards, most-specific-wins), with the
// policy w17 needs on top, so generated code depends on this package and the
// standard library only, never on a third-party router.
//
// What it adds to ServeMux:
//
//   - HEAD is served only where it is declared. ServeMux runs a GET handler
//     for a HEAD request; here a HEAD on a route that declares GET alone is a
//     405, so a query or an SSE stream never runs for a request whose body
//     nobody reads.
//   - A 405 names exactly the methods registered for the request's path in
//     its Allow header, and both 404 and 405 are answered by the handlers the
//     caller supplies (the REST gateway's error envelope), not ServeMux's
//     plain text.
//   - A registration conflict (two patterns that match the same request with
//     neither more specific) is an error Freeze returns, not a panic at an
//     arbitrary point of start-up. The compiler registers the same table at
//     codegen time, so a conflicting declaration is refused there first.
//   - Freeze refuses to start under GODEBUG=httpmuxgo121=1, the setting that
//     turns ServeMux back into its pre-1.22 matcher, where "GET /x/{id}" is a
//     literal path and every route would silently miss.
//   - Groups (a path prefix plus middleware) wrap each handler at
//     registration: a group's middleware runs for its matched routes only.
//
// What ServeMux brings that a request can observe, all of it on purpose:
// a path that is not clean (`//`, `/./`, `/../`) is answered with a redirect
// to its clean form and runs no handler — the redirected request is a new
// request, authenticated again — so every handler, and every check that reads
// r.URL.Path, sees the same clean path the router matched; and path values
// arrive percent-decoded ([PathValue]).
//
// Not a compatibility promise: this is runtime support for generated code.
package httproute

import (
	"fmt"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strings"
	"sync"
)

// Router registers routes and serves them. A Router returned by Group shares
// its parent's table: registering on it registers on the one router.
//
// Register everything, call Freeze once, then serve. A Router is safe for
// concurrent use only after Freeze.
type Router struct {
	t      *table
	prefix string
	mw     []func(http.Handler) http.Handler
}

type table struct {
	// mux serves: every route plus a method-less "/" that answers what no
	// route matches (miss). probe holds the same routes without that
	// catch-all; it is only asked, never served, to tell a 405 from a 404
	// and to compute a path's Allow set.
	mux   http.ServeMux
	probe http.ServeMux

	notFound         http.Handler
	methodNotAllowed http.Handler

	methods []string // every method registered explicitly, sorted
	err     error    // the first registration failure
	frozen  bool
}

// NewRouter returns an empty router. notFound answers a path no route
// serves, methodNotAllowed a path that is served for other methods (the
// router has set its Allow header by then). nil picks a plain default for
// either.
func NewRouter(notFound, methodNotAllowed http.Handler) *Router {
	if notFound == nil {
		notFound = http.NotFoundHandler()
	}
	if methodNotAllowed == nil {
		methodNotAllowed = http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusMethodNotAllowed)
		})
	}
	t := &table{notFound: notFound, methodNotAllowed: methodNotAllowed}
	t.mux.Handle("/", http.HandlerFunc(t.miss))
	return &Router{t: t}
}

// Group returns a view of r whose registrations are prefixed with prefix
// and wrapped in mw (the first one outermost), inside r's own middleware.
func (r *Router) Group(prefix string, mw ...func(http.Handler) http.Handler) *Router {
	return &Router{
		t:      r.t,
		prefix: r.prefix + prefix,
		mw:     append(slices.Clip(r.mw), mw...),
	}
}

// Handle registers h for method on the exact path pattern ({name} matches
// one segment). A pattern is always exact: a trailing slash is part of the
// path, never a subtree (that is HandleSubtree). method "" serves every
// method, HEAD included.
func (r *Router) Handle(method, pattern string, h http.Handler) {
	full := r.prefix + pattern
	if !strings.HasPrefix(full, "/") {
		r.t.fail(fmt.Errorf("httproute: pattern %q does not start with /", full))
		return
	}
	if strings.HasSuffix(full, "/") {
		full += "{$}"
	}
	r.register(method, full, h)
}

// HandleSubtree registers h for every path under prefix, which must end in
// a slash ("/admin/" serves /admin/ and everything below it, not /admin).
// With methods, only those are served (a GET alone does not serve HEAD);
// without, every method is.
func (r *Router) HandleSubtree(prefix string, h http.Handler, methods ...string) {
	full := r.prefix + prefix
	if !strings.HasPrefix(full, "/") || !strings.HasSuffix(full, "/") {
		r.t.fail(fmt.Errorf("httproute: subtree %q must start and end with /", full))
		return
	}
	if len(methods) == 0 {
		r.register("", full, h)
		return
	}
	for _, m := range methods {
		r.register(m, full, h)
	}
}

func (r *Router) register(method, path string, h http.Handler) {
	t := r.t
	if t.frozen {
		panic("httproute: Handle after Freeze")
	}
	if t.err != nil {
		return
	}
	if !validMethod(method) {
		t.fail(fmt.Errorf("httproute: method %q is not an upper-case token", method))
		return
	}
	if h == nil {
		t.fail(fmt.Errorf("httproute: nil handler for %s %s", method, path))
		return
	}
	for i := len(r.mw) - 1; i >= 0; i-- {
		h = r.mw[i](h)
	}
	if method == http.MethodGet {
		h = t.headGuard(h)
	}
	pattern := path
	if method != "" {
		pattern = method + " " + path
	}
	if err := handle(&t.mux, pattern, h); err != nil {
		t.fail(err)
		return
	}
	// The probe holds the same pattern, so it cannot fail where mux did not.
	// It is never served: its handlers do nothing.
	_ = handle(&t.probe, pattern, noop)
	if method != "" && !slices.Contains(t.methods, method) {
		t.methods = append(t.methods, method)
		slices.Sort(t.methods)
	}
}

// handle registers on m, turning ServeMux's panic (a malformed pattern, a
// conflict with an earlier one) into an error.
func handle(m *http.ServeMux, pattern string, h http.Handler) (err error) {
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("httproute: route %q: %v", pattern, p)
		}
	}()
	m.Handle(pattern, h)
	return nil
}

func (t *table) fail(err error) {
	if t.err == nil {
		t.err = err
	}
}

// Freeze ends registration. It returns the first registration failure, or
// an error when ServeMux does not match method + wildcard patterns
// (GODEBUG=httpmuxgo121=1). A router whose Freeze failed serves nothing.
func (r *Router) Freeze() error {
	t := r.t
	if t.err != nil {
		return t.err
	}
	if err := checkServeMux(); err != nil {
		t.err = err
		return err
	}
	t.frozen = true
	return nil
}

// ServeHTTP routes req. Before a successful Freeze it answers 500.
func (r *Router) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	if !r.t.frozen {
		http.Error(w, "router not ready", http.StatusInternalServerError)
		return
	}
	r.t.mux.ServeHTTP(w, req)
}

// PathValue is the value of the {name} wildcard of the route req matched,
// percent-decoded; "" when the route has no such wildcard.
func PathValue(req *http.Request, name string) string {
	return req.PathValue(name)
}

// headGuard refuses HEAD on a route registered for GET alone. A route that
// declares HEAD has its own, more specific pattern, so HEAD never reaches
// a guarded handler there.
func (t *table) headGuard(h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.Method == http.MethodHead {
			t.miss(w, req)
			return
		}
		h.ServeHTTP(w, req)
	})
}

// miss answers a request no route serves for its method: 405 with the
// path's Allow set when some route serves the path, otherwise 404.
func (t *table) miss(w http.ResponseWriter, req *http.Request) {
	allow := t.allow(req)
	if allow == "" {
		t.notFound.ServeHTTP(w, req)
		return
	}
	w.Header().Set("Allow", allow)
	t.methodNotAllowed.ServeHTTP(w, req)
}

// probeMethod is a method no route is registered for (it is not a valid
// registration method: it has a hyphen), so asking the probe with it finds
// out whether ANY method-bound route serves the path.
const probeMethod = "W17-PROBE"

// allow is the Allow set of req's path: the explicitly registered methods
// whose own pattern matches it, comma-separated, or "" for none.
func (t *table) allow(req *http.Request) string {
	c := *req
	c.Method = probeMethod
	h, pattern := t.probe.Handler(&c)
	if pattern == "" {
		// ServeMux hands back its 404 or its 405 handler: run it on a
		// recorder to learn which (the common 404 stops here).
		rec := statusRecorder{h: http.Header{}}
		h.ServeHTTP(&rec, &c)
		if rec.code != http.StatusMethodNotAllowed {
			return ""
		}
	}
	var out []string
	for _, m := range t.methods {
		c.Method = m
		if _, p := t.probe.Handler(&c); strings.HasPrefix(p, m+" ") {
			out = append(out, m)
		}
	}
	return strings.Join(out, ", ")
}

var noop = http.HandlerFunc(func(http.ResponseWriter, *http.Request) {})

type statusRecorder struct {
	h    http.Header
	code int
}

func (r *statusRecorder) Header() http.Header         { return r.h }
func (r *statusRecorder) Write(b []byte) (int, error) { return len(b), nil }
func (r *statusRecorder) WriteHeader(code int)        { r.code = code }

func validMethod(m string) bool {
	for i := 0; i < len(m); i++ {
		if c := m[i]; c < 'A' || c > 'Z' {
			return false
		}
	}
	return true
}

var (
	serveMuxOnce sync.Once
	errServeMux  error
)

// checkServeMux proves the running ServeMux matches method + wildcard
// patterns. Under GODEBUG=httpmuxgo121=1 (environment or a //go:debug
// directive) it treats "GET /x/{id}" as a literal path, and every route of
// every router would miss.
func checkServeMux() error {
	serveMuxOnce.Do(func() {
		var got string
		m := http.NewServeMux()
		m.HandleFunc("GET /w17/{v}", func(_ http.ResponseWriter, r *http.Request) { got = r.PathValue("v") })
		m.ServeHTTP(&statusRecorder{h: http.Header{}}, &http.Request{
			Method: http.MethodGet, URL: &url.URL{Path: "/w17/ok"}, Header: http.Header{},
			Proto: "HTTP/1.1", ProtoMajor: 1, ProtoMinor: 1,
		})
		if got != "ok" {
			errServeMux = fmt.Errorf("httproute: http.ServeMux does not match method and wildcard patterns "+
				"(GODEBUG=%q): remove httpmuxgo121=1 from GODEBUG and any //go:debug httpmuxgo121 directive", os.Getenv("GODEBUG"))
		}
	})
	return errServeMux
}

// Front answers a few exact paths in front of next — /healthz and the
// OAuth server's endpoints, which sit outside the API's middleware — with a
// map lookup, and hands every other request to next unchanged. It has no
// catch-all of its own, so the API router behind it answers 404 and 405.
type Front struct {
	routes           map[string]frontRoute
	next             http.Handler
	methodNotAllowed http.Handler
}

type frontRoute struct {
	method string
	h      http.Handler
}

// NewFront returns a Front over next. methodNotAllowed answers a front path
// asked with a method it does not serve (nil: a plain 405).
func NewFront(next, methodNotAllowed http.Handler) *Front {
	if methodNotAllowed == nil {
		methodNotAllowed = http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusMethodNotAllowed)
		})
	}
	return &Front{routes: map[string]frontRoute{}, next: next, methodNotAllowed: methodNotAllowed}
}

// Handle serves h on exactly path for every method (the handler answers
// its own 405). It is the shape lib/oauthas registers through.
func (f *Front) Handle(path string, h http.Handler) { f.HandleMethod("", path, h) }

// HandleMethod serves h on exactly path for method ("" = every method).
// The paths are the program's own constants, so registering one twice, or
// a path that is not absolute, is a programming error and panics.
func (f *Front) HandleMethod(method, path string, h http.Handler) {
	if !strings.HasPrefix(path, "/") || !validMethod(method) || h == nil {
		panic(fmt.Sprintf("httproute: invalid front route %q %q", method, path))
	}
	if _, dup := f.routes[path]; dup {
		panic(fmt.Sprintf("httproute: front path %q registered twice", path))
	}
	f.routes[path] = frontRoute{method: method, h: h}
}

func (f *Front) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	if rt, ok := f.routes[req.URL.Path]; ok {
		if rt.method == "" || rt.method == req.Method {
			rt.h.ServeHTTP(w, req)
			return
		}
		w.Header().Set("Allow", rt.method)
		f.methodNotAllowed.ServeHTTP(w, req)
		return
	}
	f.next.ServeHTTP(w, req)
}
