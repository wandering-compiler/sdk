package httproute_test

import (
	"bufio"
	"compress/gzip"
	_ "embed"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path"
	"sort"
	"strings"
	"testing"

	"github.com/wandering-compiler/sdk/go/lib/httproute"
)

// testdata/routes.tsv is every route table the platform's examples and its
// console generated when the router was chi (2026-12): table, method, chi
// path. Method "*" is the admin SPA (chi Route(prefix) + Handle("/*")), "DL"
// a download subtree (chi HandleFunc("<prefix>/files/*"), any method).
//
//go:embed testdata/routes.tsv
var routesTSV string

type route struct{ method, path string }

func tables(t *testing.T) map[string][]route {
	t.Helper()
	out := map[string][]route{}
	for _, line := range strings.Split(strings.TrimSpace(routesTSV), "\n") {
		f := strings.Split(line, "\t")
		if len(f) != 3 {
			t.Fatalf("routes.tsv: bad line %q", line)
		}
		out[f[0]] = append(out[f[0]], route{f[1], f[2]})
	}
	return out
}

func params(p string) []string {
	var out []string
	for _, s := range strings.Split(p, "/") {
		if strings.HasPrefix(s, "{") && strings.HasSuffix(s, "}") {
			out = append(out, s[1:len(s)-1])
		}
	}
	return out
}

// tagged reports what matched, in the shape the chi golden recorded.
func tagged(names []string) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var vals []string
		for _, n := range names {
			vals = append(vals, httproute.PathValue(r, n))
		}
		pat := r.Pattern
		if i := strings.IndexByte(pat, ' '); i >= 0 {
			pat = pat[i+1:]
		}
		pat = strings.TrimSuffix(pat, "{$}")
		if strings.HasSuffix(pat, "/") {
			pat += "*"
		}
		w.Header().Set("X-Route", pat)
		w.Header().Set("X-Params", strings.Join(vals, "|"))
		w.Header().Set("X-Path", r.URL.Path)
		w.WriteHeader(http.StatusOK)
	})
}

// build registers a table the way the generated code does.
func build(routes []route, h func([]string) http.Handler) (*httproute.Router, error) {
	r := httproute.NewRouter(nil, nil)
	for _, rt := range routes {
		switch rt.method {
		case "*":
			base := strings.TrimSuffix(rt.path, "/*")
			r.Handle("", base, h(nil))
			r.HandleSubtree(base+"/", h(nil))
		case "DL":
			r.HandleSubtree(strings.TrimSuffix(rt.path, "*"), h(nil), http.MethodGet, http.MethodHead)
		default:
			r.Handle(rt.method, rt.path, h(params(rt.path)))
		}
	}
	return r, r.Freeze()
}

// TestEveryGeneratedTableRegisters: no table the generator produced
// conflicts under ServeMux's rule once downloads are GET + HEAD.
func TestEveryGeneratedTableRegisters(t *testing.T) {
	tbl := tables(t)
	if len(tbl) != 26 {
		t.Fatalf("routes.tsv has %d tables, want 26", len(tbl))
	}
	for name, routes := range tbl {
		if _, err := build(routes, tagged); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
}

// TestMethodlessDownloadsWouldConflict pins why downloads are GET + HEAD:
// a method-less "<prefix>/files/" conflicts with "POST <prefix>/{id}/x"
// (both match POST <prefix>/files/x, neither is more specific), and Freeze
// says so instead of panicking.
func TestMethodlessDownloadsWouldConflict(t *testing.T) {
	routes := tables(t)["examples/stores-proof:gallery-gateway"]
	r := httproute.NewRouter(nil, nil)
	for _, rt := range routes {
		if rt.method == "DL" {
			r.HandleSubtree(strings.TrimSuffix(rt.path, "*"), tagged(nil))
			continue
		}
		r.Handle(rt.method, rt.path, tagged(params(rt.path)))
	}
	err := r.Freeze()
	if err == nil || !strings.Contains(err.Error(), "conflicts with") {
		t.Fatalf("Freeze = %v, want a conflict", err)
	}
}

func outcome(h http.Handler, method, target string) string {
	req := httptest.NewRequest(method, target, nil)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	var allow []string
	for _, v := range w.Header().Values("Allow") {
		allow = append(allow, strings.Split(v, ", ")...)
	}
	sort.Strings(allow)
	s := fmt.Sprintf("%d", w.Code)
	if len(allow) > 0 {
		s += " allow=" + strings.Join(allow, ",")
	}
	if l := w.Header().Get("Location"); l != "" {
		s += " loc=" + l
	}
	if rt := w.Header().Get("X-Route"); rt != "" {
		s += " route=" + rt + " params=[" + w.Header().Get("X-Params") + "] path=" + w.Header().Get("X-Path")
	}
	return s
}

// cleanPath is ServeMux's: path.Clean, keeping a trailing slash.
func cleanPath(p string) string {
	np := path.Clean(p)
	if strings.HasSuffix(p, "/") && np != "/" {
		np += "/"
	}
	return np
}

// TestParityWithChi replays every probe of testdata/chi-parity.tsv.gz —
// what chi answered for each table (method sweeps, trailing slashes, query
// strings, unclean and encoded paths) — and requires the same answer, or
// one of the documented, deliberate differences:
//
//  1. An unclean path (//, /./, /../, a ".." wildcard value) is redirected
//     to its clean form; chi routed it as it came. No handler runs, and the
//     redirected request goes through every check again.
//  2. Path values arrive percent-decoded; chi handed out the raw segment.
//  3. HEAD on a GET route inside a method-less subtree (the admin API under
//     the SPA): chi fell through to the SPA, this router answers 405.
//  4. A download subtree answers only GET and HEAD: chi handed every method
//     to the download handler, which refused it itself.
//  5. The admin prefix without its slash (/admin) serves the SPA, as the
//     generated admin's chi Route did (the recorded table had lost it).
func TestParityWithChi(t *testing.T) {
	f, err := os.Open("testdata/chi-parity.tsv.gz")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	z, err := gzip.NewReader(f)
	if err != nil {
		t.Fatal(err)
	}
	tbl := tables(t)
	routers := map[string]http.Handler{}
	kinds := map[string]map[string]string{} // table → path → "*"/"DL"
	for name, routes := range tbl {
		r, err := build(routes, tagged)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		routers[name] = r
		kinds[name] = map[string]string{}
		for _, rt := range routes {
			if rt.method == "*" || rt.method == "DL" {
				kinds[name][strings.TrimSuffix(rt.path, "*")] = rt.method
			}
		}
	}
	counts := map[string]int{}
	sc := bufio.NewScanner(z)
	sc.Buffer(make([]byte, 1<<20), 1<<20)
	n := 0
	for sc.Scan() {
		f := strings.Split(sc.Text(), "\t")
		name, method, target, why, want := f[0], f[1], f[2], f[3], f[4]
		n++
		got := outcome(routers[name], method, target)
		if got == want {
			counts["same"]++
			continue
		}
		u, _ := url.Parse(target)
		subtree := func() string {
			for p, k := range kinds[name] {
				if strings.HasPrefix(u.Path, p) || u.Path+"/" == p {
					return k
				}
			}
			return ""
		}
		switch {
		case cleanPath(u.Path) != u.Path:
			wantLoc := cleanPath(u.Path)
			if u.RawQuery != "" {
				wantLoc += "?" + u.RawQuery
			}
			if !strings.HasPrefix(got, "30") || !strings.HasSuffix(got, " loc="+wantLoc) {
				t.Errorf("%s %s %s (%s): got %q, want a redirect to %s", name, method, target, why, got, wantLoc)
			}
			counts["1 clean-path redirect"]++
		case decodedEqual(got, want):
			counts["2 decoded path value"]++
		case method == http.MethodHead && subtree() == "*" && strings.HasPrefix(got, "405 allow=") &&
			strings.Contains(want, " route=/admin/*"):
			counts["3 HEAD refused under the SPA"]++
		case subtree() == "DL" && method != http.MethodGet && method != http.MethodHead &&
			got == "405 allow=GET,HEAD":
			counts["4 download answers GET/HEAD only"]++
		case subtree() == "*" && why == "catch-all root without slash" && strings.HasPrefix(got, "200 route=/admin "):
			counts["5 bare admin prefix serves the SPA"]++
		default:
			t.Errorf("%s %s %s (%s):\n    chi:    %s\n    router: %s", name, method, target, why, want, got)
		}
	}
	if err := sc.Err(); err != nil {
		t.Fatal(err)
	}
	if n < 7000 {
		t.Fatalf("replayed %d probes, want the whole golden", n)
	}
	t.Logf("%d probes: %v", n, counts)
}

// decodedEqual: the same route, path and status, with chi's raw path
// values equal to this router's once percent-decoded.
func decodedEqual(got, want string) bool {
	gi, wi := strings.Index(got, "params=["), strings.Index(want, "params=[")
	if gi < 0 || wi < 0 || got[:gi] != want[:wi] {
		return false
	}
	gRest, wRest := got[gi+8:], want[wi+8:]
	ge, we := strings.Index(gRest, "] path="), strings.Index(wRest, "] path=")
	if ge < 0 || we < 0 || gRest[ge:] != wRest[we:] {
		return false
	}
	gv, wv := strings.Split(gRest[:ge], "|"), strings.Split(wRest[:we], "|")
	if len(gv) != len(wv) {
		return false
	}
	for i := range gv {
		d, err := url.PathUnescape(wv[i])
		if err != nil || d != gv[i] {
			return false
		}
	}
	return true
}
