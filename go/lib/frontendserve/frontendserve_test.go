package frontendserve

import (
	"compress/gzip"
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
		"assets/index-B-x_2a9Q.js":     true, // the hash itself may hold - and _
		"assets/index-Dx_9-kLm.css":    true,
		"assets/logo-C9xYz123.svg":     true,
		"assets/my-component-name.js":  false,
		"assets/logo.svg":              false,
		"index-B1a2c3D4.js":            false, // not under assets/
		"app/assets/chunk-Ab12Cd34.js": false, // not the top-level assets/ (public/app/assets)
		"assets/sub/chunk-Ab12Cd34.js": false, // Vite writes assets/ flat
		"assets/index-B1a2.js":         false, // too short to be a hash
		"assets/index-abcdefgh.js":     false, // a word, not a hash
		// Names a public/assets/ file plausibly has: a CamelCase word, a
		// number, a word with a digit — none of them a content hash.
		"assets/hero-Background.jpg":   false,
		"assets/report-2024Q4.pdf":     false,
		"assets/logo-header2x.png":     false,
		"assets/photo-20241231.jpg":    false, // digits only
		"assets/icon-ABCDEFGH.png":     false, // capitals only
		"assets/font-Inter-Bold.woff2": false,
		"assets/index-B1a2c3D4e.js":    false, // nine characters: not Vite's eight
		"assets/vendor.3f9a1c2b.js":    false, // hex, a webpack shape: not Vite's
	} {
		if got := Immutable(name); got != want {
			t.Errorf("Immutable(%q) = %v, want %v", name, got, want)
		}
	}
}

// A Vite build with build.manifest names exactly the files it hashed: then
// the manifest decides, and the shape is not guessed at all.
func TestImmutableByTheManifest(t *testing.T) {
	files := fstest.MapFS{
		"index.html":                   {Data: []byte(indexBody)},
		"assets/index-D_axkgKH.js":     {Data: []byte("x")}, // hashed, no digit: the shape alone would not say
		"assets/index-Bx12Cd34.css":    {Data: []byte("x")}, // listed as css
		"assets/logo-Zz99Yy88.png":     {Data: []byte("x")}, // listed as an asset
		"assets/hero-Ab12Cd34.jpg":     {Data: []byte("x")}, // the shape, but copied from public/
		"widget.js":                    {Data: []byte("x")}, // entryFileNames: '[name].js'
		"assets/style.css":             {Data: []byte("x")}, // assetFileNames without [hash]
		"assets/logo-header2x.svg":     {Data: []byte("x")}, // without [hash], its source's own name
		"assets/chunk-settings.js":     {Data: []byte("x")}, // a word, not a hash
		"assets/vendor-20241231.js":    {Data: []byte("x")}, // a date, not a hash
		"nested/deep/page-Qw3rTy9u.js": {Data: []byte("x")}, // hashed anywhere, when listed
		".vite/manifest.json": {Data: []byte(`{
			"index.html": {"file": "assets/index-D_axkgKH.js", "src": "index.html", "css": ["assets/index-Bx12Cd34.css"], "assets": ["assets/logo-Zz99Yy88.png"], "isEntry": true},
			"src/widget.ts": {"file": "widget.js", "src": "src/widget.ts", "css": ["assets/style.css"], "isEntry": true},
			"src/logo-header2x.svg": {"file": "assets/logo-header2x.svg", "src": "src/logo-header2x.svg"},
			"_settings.js": {"file": "assets/chunk-settings.js"},
			"_vendor.js": {"file": "assets/vendor-20241231.js"},
			"src/page.ts": {"file": "nested/deep/page-Qw3rTy9u.js", "src": "src/page.ts"}
		}`)},
	}
	h, err := New(api, Options{Name: "web", Files: files, Hosts: []string{"example.com"}})
	if err != nil {
		t.Fatal(err)
	}
	for p, want := range map[string]string{
		"/assets/index-D_axkgKH.js":     "public, max-age=31536000, immutable",
		"/assets/index-Bx12Cd34.css":    "public, max-age=31536000, immutable",
		"/assets/logo-Zz99Yy88.png":     "public, max-age=31536000, immutable",
		"/nested/deep/page-Qw3rTy9u.js": "public, max-age=31536000, immutable",
		"/assets/hero-Ab12Cd34.jpg":     "no-cache",
		"/widget.js":                    "no-cache",
		"/assets/style.css":             "no-cache",
		"/assets/logo-header2x.svg":     "no-cache",
		"/assets/chunk-settings.js":     "no-cache",
		"/assets/vendor-20241231.js":    "no-cache",
		"/":                             "no-cache",
	} {
		if cc := do(h, "GET", "example.com", p).hdr.Get("Cache-Control"); cc != want {
			t.Errorf("GET %s Cache-Control = %q, want %q", p, cc, want)
		}
	}
	// A manifest that does not parse is ignored: the shape decides.
	files[".vite/manifest.json"] = &fstest.MapFile{Data: []byte("{not json")}
	h, err = New(api, Options{Name: "web", Files: files, Hosts: []string{"example.com"}})
	if err != nil {
		t.Fatal(err)
	}
	if cc := do(h, "GET", "example.com", "/assets/hero-Ab12Cd34.jpg").hdr.Get("Cache-Control"); cc != "public, max-age=31536000, immutable" {
		t.Errorf("a broken manifest: Cache-Control = %q, want the shape's verdict", cc)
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
	h, err := New(api, Options{Name: "web", Files: bundle(), Hosts: []string{"www.example.com"}, WellKnown: []string{"/.well-known/oauth-authorization-server"}})
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range []string{"/api", "/api/", "/api/v1/notes", "/api/x", "/api/events", "/healthz",
		"/.well-known/oauth-authorization-server", "/.well-known/oauth-authorization-server/tenant"} {
		for _, m := range []string{"GET", "POST", "DELETE"} {
			r := do(h, m, "www.example.com", p)
			if r.code != http.StatusTeapot || !strings.Contains(r.body, `"gateway":"`+p+`"`) {
				t.Errorf("%s %s = %d %q, want the gateway's answer", m, p, r.code, r.body)
			}
		}
	}
	// A path that only begins with the letters is the app's.
	if r := do(h, "GET", "www.example.com", "/apiary"); r.code != 200 || r.body != indexBody {
		t.Errorf("GET /apiary = %d %q, want the app", r.code, r.body)
	}
}

// Only the /.well-known/ paths the gateway answers are its own: the rest of
// the directory is the app's, so it can publish app-association files.
func TestWellKnownIsTheAppsButTheGatewaysOwn(t *testing.T) {
	files := bundle()
	files[".well-known/apple-app-site-association"] = &fstest.MapFile{Data: []byte(`{"applinks":{}}`)}
	files[".well-known/assetlinks.json"] = &fstest.MapFile{Data: []byte(`[]`)}
	files[".well-known/security.txt"] = &fstest.MapFile{Data: []byte("Contact: mailto:security@example.com")}
	files[".well-known/.secret"] = &fstest.MapFile{Data: []byte("hidden")}
	h, err := New(api, Options{Name: "web", Files: files, Hosts: []string{"example.com"}, WellKnown: []string{"/.well-known/oauth-authorization-server"}})
	if err != nil {
		t.Fatal(err)
	}
	for p, want := range map[string]string{
		"/.well-known/apple-app-site-association": `{"applinks":{}}`,
		"/.well-known/assetlinks.json":            `[]`,
		"/.well-known/security.txt":               "Contact: mailto:security@example.com",
	} {
		if r := do(h, "GET", "example.com", p); r.code != 200 || r.body != want {
			t.Errorf("GET %s = %d %q, want the bundle's file", p, r.code, r.body)
		}
	}
	if r := do(h, "GET", "example.com", "/.well-known/oauth-authorization-server"); r.code != http.StatusTeapot {
		t.Errorf("the gateway's metadata = %d, want the gateway", r.code)
	}
	// A /.well-known/ path the bundle lacks is a 404, never the app's page.
	for _, p := range []string{"/.well-known/change-password", "/.well-known/nothing.json", "/.well-known/.secret", "/.well-known"} {
		if r := do(h, "GET", "example.com", p, "Accept", "text/html"); r.code != 404 {
			t.Errorf("GET %s = %d %q, want 404", p, r.code, r.body)
		}
	}
	// Without the OAuth server the metadata path is the app's too.
	h, err = New(api, Options{Name: "web", Files: files, Hosts: []string{"example.com"}})
	if err != nil {
		t.Fatal(err)
	}
	if r := do(h, "GET", "example.com", "/.well-known/oauth-authorization-server"); r.code != 404 {
		t.Errorf("no OAuth server: metadata = %d, want the app's 404", r.code)
	}
	if _, err := New(api, Options{Name: "web", Files: files, WellKnown: []string{"/api/x"}}); err == nil {
		t.Error("a well-known path outside /.well-known/ accepted")
	}
}

// HSTS on a frontend's hosts covers the host alone, unless subdomains were
// asked for: the default host is the environment's bare domain, and pinning
// every name under it to https is not the app's to decide.
func TestHSTSOnTheFrontendsHosts(t *testing.T) {
	gwHSTS := "max-age=31536000; includeSubDomains"
	// The gateway's security headers wrap the handler, as in serve.go.
	wrap := func(h http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Strict-Transport-Security", gwHSTS)
			w.Header().Set("Content-Security-Policy", "frame-ancestors 'none'")
			w.Header().Set("X-Frame-Options", "DENY")
			h.ServeHTTP(w, r)
		})
	}
	for _, c := range []struct {
		sub  string
		want string
	}{{"", "max-age=31536000"}, {"false", "max-age=31536000"}, {"true", gwHSTS}} {
		env := map[string]string{"P_FRONTEND_HOSTS": "example.com", "P_FRONTEND_HSTS_SUBDOMAINS": c.sub}
		fh, err := FromEnv(api, Config{Prefix: "P", Name: "web", Embedded: bundle(), Root: ".", Getenv: func(k string) string { return env[k] }})
		if err != nil {
			t.Fatal(err)
		}
		h := wrap(fh)
		for _, p := range []string{"/", "/assets/index-B1a2c3D4.js", "/api/x", "/nope.js"} {
			if got := do(h, "GET", "example.com", p).hdr.Get("Strict-Transport-Security"); got != c.want {
				t.Errorf("SUBDOMAINS=%q GET %s HSTS = %q, want %q", c.sub, p, got, c.want)
			}
		}
		// Another host keeps the gateway's.
		if got := do(h, "GET", "api.example.com", "/api/x").hdr.Get("Strict-Transport-Security"); got != gwHSTS {
			t.Errorf("the API's own host HSTS = %q, want the gateway's", got)
		}
	}
	env := map[string]string{"P_FRONTEND_HOSTS": "example.com", "P_FRONTEND_HSTS_SUBDOMAINS": "yes please"}
	if _, err := FromEnv(api, Config{Prefix: "P", Name: "web", Embedded: bundle(), Root: ".", Getenv: func(k string) string { return env[k] }}); err == nil || !strings.Contains(err.Error(), "P_FRONTEND_HSTS_SUBDOMAINS") {
		t.Errorf("a value that is no boolean: err = %v", err)
	}
}

// A node frontend's hosts reach the gateway too — its WebSocket upgrades
// through the edge (Host kept), its API calls through the app's proxy
// (X-Forwarded-Host) — and get the same host-only HSTS there
// (<P>_FRONTEND_HSTS_HOSTS); every other host keeps the gateway's.
func TestHostOnlyHSTS(t *testing.T) {
	gwHSTS := "max-age=31536000; includeSubDomains"
	wrap := func(h http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Strict-Transport-Security", gwHSTS)
			h.ServeHTTP(w, r)
		})
	}
	env := map[string]string{"P_FRONTEND_HSTS_HOSTS": "example.com, shop.example.org:8443"}
	hh, err := HostOnlyHSTS(api, "P", func(k string) string { return env[k] })
	if err != nil {
		t.Fatal(err)
	}
	h := wrap(hh)
	for _, c := range []struct {
		host string
		hdr  []string
		want string
	}{
		{"example.com", nil, HSTS},
		{"EXAMPLE.com.:443", nil, HSTS},
		{"app-gateway:8080", []string{"X-Forwarded-Host", "example.com"}, HSTS},
		{"app-gateway:8080", []string{"X-Forwarded-Host", "example.com, proxy.internal"}, HSTS},
		{"shop.example.org:8443", nil, HSTS},
		{"shop.example.org", nil, gwHSTS},
		{"api.example.com", nil, gwHSTS},
		{"app-gateway:8080", nil, gwHSTS},
		{"app-gateway:8080", []string{"X-Forwarded-Host", "evil.example.com"}, gwHSTS},
	} {
		r := do(h, "GET", c.host, "/api/x", c.hdr...)
		if got := r.hdr.Get("Strict-Transport-Security"); got != c.want {
			t.Errorf("Host %q %v: HSTS = %q, want %q", c.host, c.hdr, got, c.want)
		}
		if r.code != http.StatusTeapot {
			t.Errorf("Host %q: the request did not reach the gateway (%d)", c.host, r.code)
		}
	}
	// Unset: the gateway's handler, as it was.
	if got, err := HostOnlyHSTS(api, "P", func(string) string { return "" }); err != nil || fmt.Sprintf("%p", got) != fmt.Sprintf("%p", api) {
		t.Errorf("no hosts: %v, %v — want next itself", got, err)
	}
	bad := map[string]string{"P_FRONTEND_HSTS_HOSTS": "https://example.com/"}
	if _, err := HostOnlyHSTS(api, "P", func(k string) string { return bad[k] }); err == nil || !strings.Contains(err.Error(), "P_FRONTEND_HSTS_HOSTS") {
		t.Errorf("a URL for a host: err = %v", err)
	}
}

// The app's pages keep the gateway's framing refusal by default; an operator
// may let the app frame its own pages (or name who may) and add a policy.
func TestFramingAndCSPAreConfigurable(t *testing.T) {
	wrap := func(h http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Security-Policy", "frame-ancestors 'none'")
			w.Header().Set("X-Frame-Options", "DENY")
			h.ServeHTTP(w, r)
		})
	}
	for _, c := range []struct {
		fa, csp      string
		wantCSP, xfo string
	}{
		{"", "", "frame-ancestors 'none'", "DENY"},
		{"'self'", "", "frame-ancestors 'self'", "SAMEORIGIN"},
		{"'none'", "", "frame-ancestors 'none'", "DENY"},
		{"'self' https://partner.example.org", "", "frame-ancestors 'self' https://partner.example.org", ""},
		{"", "default-src 'self'; script-src 'self'", "default-src 'self'; script-src 'self'; frame-ancestors 'none'", "DENY"},
		{"'self'", "default-src 'self'", "default-src 'self'; frame-ancestors 'self'", "SAMEORIGIN"},
	} {
		env := map[string]string{"P_FRONTEND_HOSTS": "example.com", "P_FRONTEND_FRAME_ANCESTORS": c.fa, "P_FRONTEND_CSP": c.csp}
		fh, err := FromEnv(api, Config{Prefix: "P", Name: "web", Embedded: bundle(), Root: ".", Getenv: func(k string) string { return env[k] }})
		if err != nil {
			t.Fatalf("%+v: %v", c, err)
		}
		h := wrap(fh)
		r := do(h, "GET", "example.com", "/")
		if got := r.hdr.Get("Content-Security-Policy"); got != c.wantCSP {
			t.Errorf("%+v: CSP = %q, want %q", c, got, c.wantCSP)
		}
		if got := r.hdr.Get("X-Frame-Options"); got != c.xfo {
			t.Errorf("%+v: X-Frame-Options = %q, want %q", c, got, c.xfo)
		}
		// The API on the same host keeps the gateway's.
		if got := do(h, "GET", "example.com", "/api/x").hdr.Get("Content-Security-Policy"); got != "frame-ancestors 'none'" {
			t.Errorf("%+v: the API's CSP = %q", c, got)
		}
	}
	for _, bad := range []map[string]string{
		{"P_FRONTEND_FRAME_ANCESTORS": "'self'; script-src *"},
		{"P_FRONTEND_FRAME_ANCESTORS": "'self'\nX: y"},
		{"P_FRONTEND_CSP": "default-src 'self'; frame-ancestors *"},
		// A comma starts a second policy, whose frame-ancestors would win.
		{"P_FRONTEND_CSP": "default-src 'self', frame-ancestors *"},
		{"P_FRONTEND_CSP": "default-src 'self',frame-ancestors *"},
		{"P_FRONTEND_CSP": "default-src 'self', script-src 'self'"},
		{"P_FRONTEND_CSP": "default-src 'self'\r\nSet-Cookie: x"},
	} {
		env := map[string]string{"P_FRONTEND_HOSTS": "example.com"}
		for k, v := range bad {
			env[k] = v
		}
		if _, err := FromEnv(api, Config{Prefix: "P", Name: "web", Embedded: bundle(), Root: ".", Getenv: func(k string) string { return env[k] }}); err == nil {
			t.Errorf("%q accepted", bad)
		}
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
	h, err := FromEnv(api, Config{Prefix: "APP_GATEWAY", Name: "web", Getenv: func(k string) string { return env[k] }, Logf: func(f string, a ...any) { logs = append(logs, fmt.Sprintf(f, a...)) }})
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
	_, err := FromEnv(api, Config{Prefix: "P", Name: "web", Embedded: bundle(), Root: ".", Getenv: func(k string) string { return env[k] }})
	if err == nil || !strings.Contains(err.Error(), "P_FRONTEND_DIR") {
		t.Fatalf("err = %v, want one naming P_FRONTEND_DIR", err)
	}
}

func TestEmbeddedPlaceholderAndNoHostsAreSaid(t *testing.T) {
	embedded := fstest.MapFS{"frontend/web/index.html": {Data: []byte("<!doctype html>" + PlaceholderMarker + "the frontend has not been built")}}
	var logs []string
	h, err := FromEnv(api, Config{Prefix: "APP_GATEWAY", Name: "web", Embedded: embedded, Root: "frontend/web", Getenv: func(string) string { return "" }, Logf: func(f string, a ...any) { logs = append(logs, fmt.Sprintf(f, a...)) }})
	if err != nil {
		t.Fatal(err)
	}
	all := strings.Join(logs, "\n")
	if !strings.Contains(all, "APP_GATEWAY_FRONTEND_HOSTS is empty") || !strings.Contains(all, "placeholder") ||
		!strings.Contains(all, "set APP_GATEWAY_FRONTEND_HOSTS to the frontend's hosts") || !strings.Contains(all, "APP_GATEWAY_FRONTEND_DIR") {
		t.Errorf("logs = %q", logs)
	}
	if r := do(h, "GET", "www.example.com", "/"); r.code != http.StatusTeapot {
		t.Errorf("no hosts: GET / = %d, want the gateway", r.code)
	}
}

func TestEmbeddedIsRootedAndRevalidates(t *testing.T) {
	embedded := fstest.MapFS{"frontend/web/index.html": {Data: []byte(indexBody)}}
	env := map[string]string{"P_FRONTEND_HOSTS": " www.example.com , example.com "}
	h, err := FromEnv(api, Config{Prefix: "P", Name: "web", Embedded: embedded, Root: "frontend/web", Getenv: func(k string) string { return env[k] }})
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
		".well-known/apple-app-site-association": "application/json",
		".well-known/assetlinks.json":            "application/json",
		"apple-app-site-association":             "application/json",
		"LICENSE":                                "application/octet-stream",
	} {
		if got := ContentType(name); got != want {
			t.Errorf("ContentType(%q) = %q, want %q", name, got, want)
		}
	}
}

// The bundle is compressed where the target's edge does not (a cloud load
// balancer does not): a precompressed variant the build wrote is preferred,
// else a text file is gzipped; Vary tells a cache the two apart.
func TestCompression(t *testing.T) {
	big := strings.Repeat("console.log('a fairly compressible line of script');\n", 100)
	files := fstest.MapFS{
		"index.html":                  {Data: []byte(indexBody)},
		"assets/index-B1a2c3D4.js":    {Data: []byte(big)},
		"assets/index-B1a2c3D4.js.br": {Data: []byte("BROTLI")},
		"assets/app-Q9w8E7r6.js":      {Data: []byte(big)},
		"assets/tiny-Q9w8E7r6.css":    {Data: []byte("a{}")},
		"assets/photo-Q9w8E7r6.png":   {Data: []byte(big)},
	}
	h, err := New(api, Options{Name: "web", Files: files, Hosts: []string{"example.com"}})
	if err != nil {
		t.Fatal(err)
	}
	gunzip := func(b string) string {
		t.Helper()
		zr, err := gzip.NewReader(strings.NewReader(b))
		if err != nil {
			t.Fatalf("not gzip: %v", err)
		}
		out, _ := io.ReadAll(zr)
		return string(out)
	}
	// Precompressed brotli, where the client takes it.
	r := do(h, "GET", "example.com", "/assets/index-B1a2c3D4.js", "Accept-Encoding", "gzip, deflate, br")
	if r.body != "BROTLI" || r.hdr.Get("Content-Encoding") != "br" || r.hdr.Get("Content-Type") != "text/javascript; charset=utf-8" {
		t.Errorf("br variant: %q %q %q", r.body, r.hdr.Get("Content-Encoding"), r.hdr.Get("Content-Type"))
	}
	if r.hdr.Get("Cache-Control") != "public, max-age=31536000, immutable" || !strings.Contains(r.hdr.Get("Vary"), "Accept-Encoding") {
		t.Errorf("br variant headers: %v", r.hdr)
	}
	brTag := r.hdr.Get("ETag")
	// gzip on the fly when there is no variant the client takes.
	r = do(h, "GET", "example.com", "/assets/index-B1a2c3D4.js", "Accept-Encoding", "gzip")
	if r.hdr.Get("Content-Encoding") != "gzip" || gunzip(r.body) != big {
		t.Errorf("gzip: %q", r.hdr.Get("Content-Encoding"))
	}
	gzTag := r.hdr.Get("ETag")
	plain := do(h, "GET", "example.com", "/assets/index-B1a2c3D4.js")
	if plain.hdr.Get("Content-Encoding") != "" || plain.body != big || !strings.Contains(plain.hdr.Get("Vary"), "Accept-Encoding") {
		t.Errorf("identity: %q", plain.hdr.Get("Content-Encoding"))
	}
	if brTag == "" || gzTag == "" || brTag == gzTag || gzTag == plain.hdr.Get("ETag") || brTag == plain.hdr.Get("ETag") {
		t.Errorf("each representation needs its own ETag: br %q gzip %q identity %q", brTag, gzTag, plain.hdr.Get("ETag"))
	}
	if r := do(h, "GET", "example.com", "/assets/index-B1a2c3D4.js", "Accept-Encoding", "gzip", "If-None-Match", gzTag); r.code != 304 {
		t.Errorf("If-None-Match on the gzip ETag = %d, want 304", r.code)
	}
	// q=0 refuses a coding.
	if r := do(h, "GET", "example.com", "/assets/index-B1a2c3D4.js", "Accept-Encoding", "br;q=0, gzip"); r.hdr.Get("Content-Encoding") != "gzip" {
		t.Errorf("br;q=0: Content-Encoding = %q, want gzip", r.hdr.Get("Content-Encoding"))
	}
	if r := do(h, "GET", "example.com", "/assets/app-Q9w8E7r6.js", "Accept-Encoding", "identity"); r.hdr.Get("Content-Encoding") != "" || r.body != big {
		t.Errorf("identity only: %q", r.hdr.Get("Content-Encoding"))
	}
	// Small files and what is compressed already are sent as they are.
	for _, p := range []string{"/assets/tiny-Q9w8E7r6.css", "/assets/photo-Q9w8E7r6.png"} {
		if r := do(h, "GET", "example.com", p, "Accept-Encoding", "gzip, br"); r.hdr.Get("Content-Encoding") != "" {
			t.Errorf("GET %s Content-Encoding = %q, want none", p, r.hdr.Get("Content-Encoding"))
		}
	}
	// HEAD answers the same headers.
	if r := do(h, "HEAD", "example.com", "/assets/app-Q9w8E7r6.js", "Accept-Encoding", "gzip"); r.code != 200 || r.hdr.Get("Content-Encoding") != "gzip" || r.body != "" {
		t.Errorf("HEAD gzip = %d %q %q", r.code, r.hdr.Get("Content-Encoding"), r.body)
	}
	// A compressed representation's size is known: it is said, on GET and
	// HEAD alike; a range of it says its own.
	gzBody := do(h, "GET", "example.com", "/assets/app-Q9w8E7r6.js", "Accept-Encoding", "gzip").body
	for _, c := range []struct {
		method, path, ae string
		want             int
	}{
		{"GET", "/assets/index-B1a2c3D4.js", "br", len("BROTLI")},
		{"HEAD", "/assets/index-B1a2c3D4.js", "br", len("BROTLI")},
		{"GET", "/assets/app-Q9w8E7r6.js", "gzip", len(gzBody)},
		{"HEAD", "/assets/app-Q9w8E7r6.js", "gzip", len(gzBody)},
	} {
		if got := do(h, c.method, "example.com", c.path, "Accept-Encoding", c.ae).hdr.Get("Content-Length"); got != fmt.Sprint(c.want) {
			t.Errorf("%s %s (%s) Content-Length = %q, want %d", c.method, c.path, c.ae, got, c.want)
		}
	}
	if r := do(h, "GET", "example.com", "/assets/index-B1a2c3D4.js", "Accept-Encoding", "br", "Range", "bytes=0-1"); r.code != 206 || r.body != "BR" || r.hdr.Get("Content-Length") != "2" {
		t.Errorf("a range of the br variant = %d %q Content-Length %q", r.code, r.body, r.hdr.Get("Content-Length"))
	}
	if r := do(h, "GET", "example.com", "/assets/index-B1a2c3D4.js", "Accept-Encoding", "br", "If-None-Match", brTag); r.code != 304 || r.hdr.Get("Content-Length") != "" {
		t.Errorf("304 = %d Content-Length %q", r.code, r.hdr.Get("Content-Length"))
	}
}

// The app's requests go through the gateway's observability and panic
// recovery (Wrap); the gateway's own paths do not pass it twice.
func TestWrapCoversTheAppOnly(t *testing.T) {
	var seen []string
	wrap := func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			seen = append(seen, r.URL.Path)
			w.Header().Set("X-Request-ID", "rid")
			next.ServeHTTP(w, r)
		})
	}
	h, err := New(api, Options{Name: "web", Files: bundle(), Hosts: []string{"example.com"}, Wrap: wrap})
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range []string{"/", "/deep/link", "/assets/index-B1a2c3D4.js", "/nope.js"} {
		if r := do(h, "GET", "example.com", p); r.hdr.Get("X-Request-ID") != "rid" {
			t.Errorf("GET %s not wrapped", p)
		}
	}
	if r := do(h, "POST", "example.com", "/"); r.code != 405 || r.hdr.Get("X-Request-ID") != "rid" {
		t.Errorf("POST / = %d, not wrapped", r.code)
	}
	seen = nil
	do(h, "GET", "example.com", "/api/x")
	do(h, "GET", "api.example.com", "/")
	if len(seen) != 0 {
		t.Errorf("the gateway's paths went through the app's wrap: %q", seen)
	}
}
