package frontendserve

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/fstest"
)

const indexBody = "<!doctype html><title>app</title>"

func bundle() fstest.MapFS {
	return fstest.MapFS{
		"index.html":                  {Data: []byte(indexBody)},
		"favicon.ico":                 {Data: []byte("ico")},
		"robots.txt":                  {Data: []byte("User-agent: *")},
		"assets/index-B1a2c3D4.js":    {Data: []byte("console.log(1)")},
		"assets/index-Dx_9-kLm.css":   {Data: []byte("body{}")},
		"assets/logo.svg":             {Data: []byte("<svg/>")},
		"assets/my-component-name.js": {Data: []byte("x")},
		"docs/index.html":             {Data: []byte("<title>docs</title>")},
		".env":                        {Data: []byte("SECRET=1")},
		".vite/manifest.json":         {Data: []byte("{}")},
	}
}

// api stands for the gateway: what the handler passes on answers 418 with the
// path, so a test can tell it from a file.
var api = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusTeapot)
	_, _ = fmt.Fprintf(w, `{"gateway":%q,"host":%q}`, r.URL.Path, r.Host)
})

func newHandler(t *testing.T, hosts ...string) http.Handler {
	t.Helper()
	if hosts == nil {
		hosts = []string{"www.example.com", "example.com"}
	}
	h, err := New(api, Options{Name: "web", Files: bundle(), Hosts: hosts})
	if err != nil {
		t.Fatal(err)
	}
	return h
}

type resp struct {
	code int
	hdr  http.Header
	body string
}

func do(h http.Handler, method, host, target string, hdr ...string) resp {
	r := httptest.NewRequest(method, target, nil)
	r.Host = host
	for i := 0; i+1 < len(hdr); i += 2 {
		r.Header.Set(hdr[i], hdr[i+1])
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	b, _ := io.ReadAll(w.Result().Body)
	return resp{code: w.Code, hdr: w.Header(), body: string(b)}
}

func TestRootIsIndexHTML(t *testing.T) {
	r := do(newHandler(t), "GET", "www.example.com", "/")
	if r.code != 200 || r.body != indexBody {
		t.Fatalf("GET / = %d %q, want index.html", r.code, r.body)
	}
	if ct := r.hdr.Get("Content-Type"); ct != "text/html; charset=utf-8" {
		t.Errorf("Content-Type = %q", ct)
	}
	if cc := r.hdr.Get("Cache-Control"); cc != "no-cache" {
		t.Errorf("index.html Cache-Control = %q, want no-cache", cc)
	}
}

func TestHashedAssetIsImmutable(t *testing.T) {
	for _, p := range []string{"/assets/index-B1a2c3D4.js", "/assets/index-Dx_9-kLm.css"} {
		r := do(newHandler(t), "GET", "www.example.com", p)
		if r.code != 200 {
			t.Fatalf("GET %s = %d", p, r.code)
		}
		if cc := r.hdr.Get("Cache-Control"); cc != "public, max-age=31536000, immutable" {
			t.Errorf("GET %s Cache-Control = %q, want immutable", p, cc)
		}
	}
	if ct := do(newHandler(t), "GET", "www.example.com", "/assets/index-B1a2c3D4.js").hdr.Get("Content-Type"); ct != "text/javascript; charset=utf-8" {
		t.Errorf("js Content-Type = %q", ct)
	}
}

func TestUnhashedFileIsRevalidated(t *testing.T) {
	for _, p := range []string{"/favicon.ico", "/robots.txt", "/assets/logo.svg", "/assets/my-component-name.js"} {
		r := do(newHandler(t), "GET", "www.example.com", p)
		if r.code != 200 {
			t.Fatalf("GET %s = %d", p, r.code)
		}
		if cc := r.hdr.Get("Cache-Control"); cc != "no-cache" {
			t.Errorf("GET %s Cache-Control = %q, want no-cache", p, cc)
		}
	}
}

func TestImmutable(t *testing.T) {
	for name, want := range map[string]bool{
		"assets/index-B1a2c3D4.js":     true,
		"assets/index-B-x_2a9Q.js":     true,
		"assets/vendor.3f9a1c2b.js":    true,
		"app/assets/chunk-Ab12Cd34.js": true,
		"assets/my-component-name.js":  false,
		"assets/logo.svg":              false,
		"index-B1a2c3D4.js":            false, // not under assets/
		"assets/index-B1a2.js":         false, // too short to be a hash
		"assets/index-abcdefgh.js":     false, // a word, not a hash
	} {
		if got := Immutable(name); got != want {
			t.Errorf("Immutable(%q) = %v, want %v", name, got, want)
		}
	}
}

func TestDeepLinkFallsBackToIndex(t *testing.T) {
	for _, p := range []string{"/some/deep/link", "/orders/42", "/settings/"} {
		r := do(newHandler(t), "GET", "www.example.com", p)
		if r.code != 200 || r.body != indexBody {
			t.Errorf("GET %s = %d %q, want index.html", p, r.code, r.body)
		}
		if cc := r.hdr.Get("Cache-Control"); cc != "no-cache" {
			t.Errorf("GET %s Cache-Control = %q, want no-cache", p, cc)
		}
	}
}

func TestMissingAssetIsNotFound(t *testing.T) {
	r := do(newHandler(t), "GET", "www.example.com", "/assets/index-XXXXXXX1.js", "Accept", "*/*")
	if r.code != 404 || strings.Contains(r.body, "<title>") {
		t.Fatalf("missing script = %d %q, want a 404 (never HTML as script)", r.code, r.body)
	}
	r = do(newHandler(t), "GET", "www.example.com", "/report.pdf", "Accept", "text/html,application/xhtml+xml")
	if r.code != 200 || r.body != indexBody {
		t.Fatalf("a page request with an extension = %d %q, want index.html", r.code, r.body)
	}
}

func TestDirectoryIndex(t *testing.T) {
	r := do(newHandler(t), "GET", "www.example.com", "/docs/")
	if r.code != 200 || r.body != "<title>docs</title>" {
		t.Fatalf("GET /docs/ = %d %q", r.code, r.body)
	}
}

func TestGatewayPathsAreNeverShadowed(t *testing.T) {
	for _, p := range []string{"/api", "/api/", "/api/v1/notes", "/api/x", "/api/events", "/.well-known/oauth-protected-resource", "/healthz"} {
		for _, m := range []string{"GET", "POST", "DELETE"} {
			r := do(newHandler(t), m, "www.example.com", p)
			if r.code != http.StatusTeapot || !strings.Contains(r.body, `"gateway":"`+p+`"`) {
				t.Errorf("%s %s = %d %q, want the gateway's answer", m, p, r.code, r.body)
			}
		}
	}
	// A path that only begins with the letters is the app's.
	if r := do(newHandler(t), "GET", "www.example.com", "/apiary"); r.code != 200 || r.body != indexBody {
		t.Errorf("GET /apiary = %d %q, want the app", r.code, r.body)
	}
}

func TestOtherHostIsTheGateways(t *testing.T) {
	for _, host := range []string{"api.example.com", "evil.example.com", "example.com.evil", "", "www.example.com.evil:443"} {
		r := do(newHandler(t), "GET", host, "/")
		if r.code != http.StatusTeapot {
			t.Errorf("host %q GET / = %d %q, want the gateway", host, r.code, r.body)
		}
	}
}

func TestHostMatching(t *testing.T) {
	h := newHandler(t, "www.example.com", "localhost:5173", "[::1]:8080", "Example.ORG.")
	for host, want := range map[string]bool{
		"www.example.com":      true,
		"www.example.com:8443": true, // a host without a port matches any port
		"WWW.EXAMPLE.COM":      true,
		"www.example.com.":     true,
		"localhost:5173":       true,
		"localhost:5174":       false, // a host with a port matches that port only
		"localhost":            false,
		"[::1]:8080":           true,
		"[::1]:8081":           false,
		"example.org":          true,
		"example.org:80":       true,
		"sub.www.example.com":  false,
		"www.example.com.co":   false,
		"wwwXexample.com":      false,
	} {
		got := do(h, "GET", host, "/").code == 200
		if got != want {
			t.Errorf("host %q served = %v, want %v", host, got, want)
		}
	}
}

func TestOnlyGetAndHead(t *testing.T) {
	h := newHandler(t)
	for _, m := range []string{"POST", "PUT", "PATCH", "DELETE", "OPTIONS"} {
		r := do(h, m, "www.example.com", "/some/page")
		if r.code != 405 || r.hdr.Get("Allow") != "GET, HEAD" {
			t.Errorf("%s /some/page = %d Allow=%q, want 405 GET, HEAD", m, r.code, r.hdr.Get("Allow"))
		}
	}
	r := do(h, "HEAD", "www.example.com", "/")
	if r.code != 200 || r.body != "" || r.hdr.Get("Content-Type") != "text/html; charset=utf-8" {
		t.Errorf("HEAD / = %d %q %q", r.code, r.body, r.hdr.Get("Content-Type"))
	}
}

func TestNoTraversalAndNoHiddenFiles(t *testing.T) {
	h := newHandler(t)
	for _, p := range []string{"/../../etc/passwd", "/assets/../../../etc/passwd", "/%2e%2e/%2e%2e/etc/passwd"} {
		r := do(h, "GET", "www.example.com", p)
		if strings.Contains(r.body, "root:") || (r.code == 200 && r.body != indexBody) {
			t.Errorf("GET %s = %d %q", p, r.code, r.body)
		}
	}
	for _, p := range []string{"/.env", "/.vite/manifest.json"} {
		r := do(h, "GET", "www.example.com", p)
		if strings.Contains(r.body, "SECRET") || r.body == "{}" {
			t.Errorf("GET %s served the hidden file: %d %q", p, r.code, r.body)
		}
	}
}

func TestDirModeStaysInsideAndSeesChanges(t *testing.T) {
	root := t.TempDir()
	dist := filepath.Join(root, "dist")
	if err := os.MkdirAll(filepath.Join(dist, "assets"), 0o755); err != nil {
		t.Fatal(err)
	}
	write := func(name, body string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dist, name), []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write("index.html", "v1")
	if err := os.WriteFile(filepath.Join(root, "secret.txt"), []byte("outside"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(root, "secret.txt"), filepath.Join(dist, "assets", "leak.txt")); err != nil {
		t.Fatal(err)
	}
	env := map[string]string{"APP_GATEWAY_FRONTEND_DIR": dist, "APP_GATEWAY_FRONTEND_HOSTS": "localhost:17100"}
	var logs []string
	h, err := FromEnv(api, "APP_GATEWAY", "web", nil, "", func(k string) string { return env[k] }, func(f string, a ...any) { logs = append(logs, fmt.Sprintf(f, a...)) })
	if err != nil {
		t.Fatal(err)
	}
	if r := do(h, "GET", "localhost:17100", "/"); r.body != "v1" {
		t.Fatalf("GET / = %q", r.body)
	}
	write("index.html", "v2 changed")
	r := do(h, "GET", "localhost:17100", "/deep/link")
	if r.body != "v2 changed" {
		t.Fatalf("after a rebuild GET /deep/link = %q, want the new index.html", r.body)
	}
	if r.hdr.Get("ETag") == "" || !strings.HasPrefix(r.hdr.Get("ETag"), "W/") {
		t.Errorf("a file on disk gets a weak ETag, got %q", r.hdr.Get("ETag"))
	}
	if r := do(h, "GET", "localhost:17100", "/assets/leak.txt"); strings.Contains(r.body, "outside") {
		t.Fatalf("a symlink out of the directory was followed: %d %q", r.code, r.body)
	}
	if !strings.Contains(strings.Join(logs, "\n"), "serving "+dist) {
		t.Errorf("logs = %q, want the directory named", logs)
	}
}

func TestDirModeRefusesAMissingDirectory(t *testing.T) {
	env := map[string]string{"P_FRONTEND_DIR": filepath.Join(t.TempDir(), "nope"), "P_FRONTEND_HOSTS": "x"}
	_, err := FromEnv(api, "P", "web", bundle(), ".", func(k string) string { return env[k] }, nil)
	if err == nil || !strings.Contains(err.Error(), "P_FRONTEND_DIR") {
		t.Fatalf("err = %v, want one naming P_FRONTEND_DIR", err)
	}
}

func TestEmbeddedPlaceholderAndNoHostsAreSaid(t *testing.T) {
	embedded := fstest.MapFS{"frontend/web/index.html": {Data: []byte("<!doctype html>" + PlaceholderMarker + "the frontend has not been built")}}
	var logs []string
	h, err := FromEnv(api, "APP_GATEWAY", "web", embedded, "frontend/web", func(string) string { return "" }, func(f string, a ...any) { logs = append(logs, fmt.Sprintf(f, a...)) })
	if err != nil {
		t.Fatal(err)
	}
	all := strings.Join(logs, "\n")
	if !strings.Contains(all, "APP_GATEWAY_FRONTEND_HOSTS is empty") || !strings.Contains(all, "placeholder") {
		t.Errorf("logs = %q", logs)
	}
	if r := do(h, "GET", "www.example.com", "/"); r.code != http.StatusTeapot {
		t.Errorf("no hosts: GET / = %d, want the gateway", r.code)
	}
}

func TestEmbeddedIsRootedAndRevalidates(t *testing.T) {
	embedded := fstest.MapFS{"frontend/web/index.html": {Data: []byte(indexBody)}}
	env := map[string]string{"P_FRONTEND_HOSTS": " www.example.com , example.com "}
	h, err := FromEnv(api, "P", "web", embedded, "frontend/web", func(k string) string { return env[k] }, nil)
	if err != nil {
		t.Fatal(err)
	}
	r := do(h, "GET", "example.com", "/")
	if r.body != indexBody {
		t.Fatalf("GET / = %q", r.body)
	}
	tag := r.hdr.Get("ETag")
	if tag == "" || strings.HasPrefix(tag, "W/") {
		t.Fatalf("an embedded file gets a strong ETag, got %q", tag)
	}
	if r := do(h, "GET", "example.com", "/", "If-None-Match", tag); r.code != 304 {
		t.Errorf("If-None-Match = %d, want 304", r.code)
	}
}

func TestNewRefusesWhatItCannotMatch(t *testing.T) {
	for _, hosts := range [][]string{{"https://example.com"}, {"example.com/app"}, {":443"}} {
		if _, err := New(api, Options{Name: "web", Files: bundle(), Hosts: hosts}); err == nil {
			t.Errorf("New(%q) accepted", hosts)
		}
	}
	if _, err := New(nil, Options{Name: "web", Files: bundle()}); err == nil {
		t.Error("New without a next handler accepted")
	}
	if _, err := New(api, Options{Name: "web"}); err == nil {
		t.Error("New without files accepted")
	}
}

func TestContentType(t *testing.T) {
	for name, want := range map[string]string{
		"a.js": "text/javascript; charset=utf-8", "a.mjs": "text/javascript; charset=utf-8",
		"a.css": "text/css; charset=utf-8", "a.svg": "image/svg+xml", "a.woff2": "font/woff2",
		"a.wasm": "application/wasm", "a.webmanifest": "application/manifest+json",
		"A.PNG": "image/png", "a.unknownext": "application/octet-stream",
	} {
		if got := ContentType(name); got != want {
			t.Errorf("ContentType(%q) = %q, want %q", name, got, want)
		}
	}
}
