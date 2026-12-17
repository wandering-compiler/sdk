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
//   - Overlapping routes that ServeMux cannot order — each more specific than
//     the other somewhere, /a/{x}/b beside /a/c/{y} — are served the way the
//     declarations have always been served (go-chi/chi's rule): the route
//     with a literal segment where the other has a wildcard, at the first
//     segment they differ, wins. Such routes go to separate ServeMuxes
//     ("layers") and a request is given to the preferred match among them.
//     A table without such overlaps (nearly all) is one ServeMux.
//   - A registration that cannot be served — a malformed pattern, or the
//     same method and path twice — is an error Freeze returns, not a panic
//     at an arbitrary point of start-up. The compiler registers the same
//     table at codegen time, so such a declaration is refused there first.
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
	"path"
	"slices"
	"sort"
	"strings"
	"sync"

	"github.com/wandering-compiler/sdk/go/lib/httpheader"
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

// entry is one registration: pattern is what ServeMux is given
// ("GET /a/{id}", or a bare path for every method).
type entry struct {
	method, path, pattern string
	h                     http.Handler
	key                   []int // precedence: segment kinds, see precedence
	seq                   int
}

type table struct {
	notFound         http.Handler
	methodNotAllowed http.Handler

	entries []entry
	err     error // the first registration failure
	frozen  bool

	// layers serve; probes hold the same patterns and are only asked, never
	// served, to tell a 405 from a 404 and to compute Allow sets. With one
	// layer, layers[0] also carries a method-less "/" that answers what no
	// route matches (miss), so a request costs one ServeMux dispatch.
	layers []*http.ServeMux
	probes []*http.ServeMux
	// byPattern finds a matched pattern's entry: is the pattern one of ours
	// (not a redirect ServeMux made up), and how preferred is it.
	byPattern []map[string]*entry

	methods []string // every method registered explicitly, sorted

	// shapes answers a miss in one lookup (single layer only): one
	// method-less pattern per registered path, whose handler is the Allow
	// set that path's requests get, plus a "/" that answers none (404). nil
	// when the paths conflict as method-less patterns; allow then asks the
	// probes per method.
	shapes *http.ServeMux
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
	return &Router{t: &table{notFound: notFound, methodNotAllowed: methodNotAllowed}}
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

func (r *Router) register(method, p string, h http.Handler) {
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
		t.fail(fmt.Errorf("httproute: nil handler for %s %s", method, p))
		return
	}
	for i := len(r.mw) - 1; i >= 0; i-- {
		h = r.mw[i](h)
	}
	if method == http.MethodGet {
		h = t.headGuard(h)
	}
	pattern := p
	if method != "" {
		pattern = method + " " + p
	}
	// A pattern ServeMux cannot parse fails alone, whatever else is there.
	if err := handle(http.NewServeMux(), pattern, noop); err != nil {
		t.fail(err)
		return
	}
	t.entries = append(t.entries, entry{method: method, path: p, pattern: pattern, h: h, key: precedence(p), seq: len(t.entries)})
	if method != "" && !slices.Contains(t.methods, method) {
		t.methods = append(t.methods, method)
		slices.Sort(t.methods)
	}
}

// precedence ranks a path segment by segment: a literal (0) before a
// wildcard (1), a subtree's open remainder (2) last. Of two overlapping
// routes, the one whose ranks compare lower is the one go-chi/chi served,
// the rule the declarations were written against.
func precedence(p string) []int {
	segs := strings.Split(strings.TrimPrefix(p, "/"), "/")
	key := make([]int, 0, len(segs))
	for _, s := range segs {
		switch {
		case s == "":
			key = append(key, 2) // a subtree's remainder
		case strings.HasPrefix(s, "{") && s != "{$}":
			key = append(key, 1)
		default:
			key = append(key, 0)
		}
	}
	return key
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

// normalized is a pattern with its wildcard names dropped: two entries with
// the same normalized pattern are the same route declared twice.
func normalized(pattern string) string {
	var b strings.Builder
	in := false
	for _, c := range pattern {
		switch {
		case c == '{':
			in = true
			b.WriteString("{}")
		case c == '}':
			in = false
		case !in:
			b.WriteRune(c)
		}
	}
	return b.String()
}

// Freeze ends registration and builds the router. It returns the first
// registration failure (a malformed pattern, the same route twice), or an
// error when ServeMux does not match method + wildcard patterns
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
	seen := map[string]string{}
	for _, e := range t.entries {
		n := normalized(e.pattern)
		if prev, dup := seen[n]; dup {
			t.err = fmt.Errorf("httproute: route %q is registered twice (as %q and %q)", n, prev, e.pattern)
			return t.err
		}
		seen[n] = e.pattern
	}
	// Preferred routes first, so each one lands in the earliest layer it
	// fits and an overlap always has the preferred route in an earlier
	// layer than the route it shadows.
	order := make([]*entry, len(t.entries))
	for i := range t.entries {
		order[i] = &t.entries[i]
	}
	sort.SliceStable(order, func(i, j int) bool { return slices.Compare(order[i].key, order[j].key) < 0 })
	for _, e := range order {
		placed := false
		for i, l := range t.layers {
			if handle(l, e.pattern, e.h) == nil {
				_ = handle(t.probes[i], e.pattern, noop)
				t.byPattern[i][e.pattern] = e
				placed = true
				break
			}
		}
		if !placed {
			l, p := http.NewServeMux(), http.NewServeMux()
			if err := handle(l, e.pattern, e.h); err != nil {
				t.err = err // cannot happen: it registered alone above
				return err
			}
			_ = handle(p, e.pattern, noop)
			t.layers = append(t.layers, l)
			t.probes = append(t.probes, p)
			t.byPattern = append(t.byPattern, map[string]*entry{e.pattern: e})
		}
	}
	if len(t.layers) == 0 {
		t.layers = []*http.ServeMux{http.NewServeMux()}
		t.probes = []*http.ServeMux{http.NewServeMux()}
		t.byPattern = []map[string]*entry{{}}
	}
	if len(t.layers) == 1 {
		if err := handle(t.layers[0], "/", http.HandlerFunc(t.miss)); err != nil {
			t.err = err
			return err
		}
		t.shapes = t.buildShapes()
	}
	t.frozen = true
	return nil
}

// ServeHTTP routes req. Before a successful Freeze it answers 500.
func (r *Router) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	t := r.t
	if !t.frozen {
		http.Error(w, "router not ready", http.StatusInternalServerError)
		return
	}
	if len(t.layers) == 1 {
		t.layers[0].ServeHTTP(w, req)
		return
	}
	t.serveLayered(w, req)
}

// serveLayered gives req to the preferred route matching it among the
// layers, or to miss. An unclean path is redirected first, exactly as
// ServeMux does it, so no layer ever sees one.
func (t *table) serveLayered(w http.ResponseWriter, req *http.Request) {
	if req.Method != http.MethodConnect {
		if clean := cleanPath(req.URL.Path); clean != req.URL.Path {
			u := &url.URL{Path: clean, RawQuery: req.URL.RawQuery}
			http.Redirect(w, req, u.String(), http.StatusMovedPermanently)
			return
		}
	}
	best := -1
	var bestEntry *entry
	for i, l := range t.layers {
		_, p := l.Handler(req)
		e := t.byPattern[i][p]
		if e == nil {
			continue // no match, or a redirect ServeMux made up
		}
		if bestEntry == nil || slices.Compare(e.key, bestEntry.key) < 0 {
			best, bestEntry = i, e
		}
	}
	if best < 0 {
		t.miss(w, req)
		return
	}
	t.layers[best].ServeHTTP(w, req)
}

// cleanPath is ServeMux's: path.Clean, rooted, keeping a trailing slash.
func cleanPath(p string) string {
	if p == "" {
		return "/"
	}
	if p[0] != '/' {
		p = "/" + p
	}
	np := path.Clean(p)
	if p[len(p)-1] == '/' && np != "/" {
		if len(p) == len(np)+1 && strings.HasPrefix(p, np) {
			np = p
		} else {
			np += "/"
		}
	}
	return np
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
	var allow string
	if t.shapes != nil {
		h, _ := t.shapes.Handler(req)
		a, _ := h.(allowSet)
		allow = string(a)
	} else {
		allow = t.allow(req)
	}
	if allow == "" {
		t.notFound.ServeHTTP(w, req)
		return
	}
	w.Header()[httpheader.Allow] = []string{allow}
	t.methodNotAllowed.ServeHTTP(w, req)
}

// probeMethod is a method no route is registered for (it is not a valid
// registration method: it has a hyphen), so asking a probe with it finds
// out whether ANY method-bound route serves the path.
const probeMethod = "W17-PROBE"

// allow is the Allow set of req's path: the explicitly registered methods
// whose own pattern matches it, comma-separated, or "" for none.
func (t *table) allow(req *http.Request) string {
	c := *req
	c.Method = probeMethod
	any405 := false
	for i, p := range t.probes {
		h, pattern := p.Handler(&c)
		if t.byPattern[i][pattern] != nil {
			any405 = true // a method-less route matches: ask per method
			break
		}
		// ServeMux hands back its 404 or its 405 handler: run it on a
		// recorder to learn which (the common 404 stops here).
		rec := statusRecorder{h: http.Header{}}
		h.ServeHTTP(&rec, &c)
		if rec.code == http.StatusMethodNotAllowed {
			any405 = true
			break
		}
	}
	if !any405 {
		return ""
	}
	var out []string
	for _, m := range t.methods {
		c.Method = m
		for i, p := range t.probes {
			if _, pat := p.Handler(&c); strings.HasPrefix(pat, m+" ") && t.byPattern[i][pat] != nil {
				out = append(out, m)
				break
			}
		}
	}
	return strings.Join(out, ", ")
}

// allowSet is a shape's handler: the Allow header value of the requests the
// shape is the most specific match for ("" = none: 404).
type allowSet string

func (allowSet) ServeHTTP(http.ResponseWriter, *http.Request) {}

// buildShapes computes each registered path's Allow set once, on a
// representative request (every wildcard filled with a value no literal
// segment uses), and files it under the path as a method-less pattern.
// A request then gets the set of the most specific path matching it, which
// is the set the probe would compute: any route matching the request either
// matches that representative too or has a shape more specific than the one
// chosen. When two paths conflict as method-less patterns (a method-bound
// subtree beside a route under it with another method), there are no
// shapes and a miss asks the probe instead.
func (t *table) buildShapes() *http.ServeMux {
	m := http.NewServeMux()
	done := map[string]bool{}
	for _, e := range t.entries {
		if e.method == "" || done[e.path] {
			continue
		}
		done[e.path] = true
		req := &http.Request{Method: probeMethod, URL: &url.URL{Path: shapeRep(e.path)}, Header: http.Header{}}
		if handle(m, e.path, allowSet(t.allow(req))) != nil {
			return nil
		}
	}
	if handle(m, "/", allowSet("")) != nil {
		return nil
	}
	return m
}

// shapeRep is a request path only p matches among paths of its shape: every
// wildcard (and a subtree's remainder) filled with a value no literal
// segment uses.
func shapeRep(p string) string {
	rep := strings.TrimSuffix(p, "{$}")
	if strings.HasSuffix(rep, "/") && !strings.HasSuffix(p, "{$}") {
		rep += "~w17~"
	}
	segs := strings.Split(rep, "/")
	for i, sg := range segs {
		if strings.HasPrefix(sg, "{") {
			segs[i] = "~w17~"
		}
	}
	return strings.Join(segs, "/")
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
		w.Header()[httpheader.Allow] = []string{rt.method}
		f.methodNotAllowed.ServeHTTP(w, req)
		return
	}
	f.next.ServeHTTP(w, req)
}
