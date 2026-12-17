// Package frontendserve serves a static frontend's built bundle from the
// gateway that serves its API, on the frontend's own hosts
// (a-frontend-is-a-target-on-the-same-origin-as-its-api, §2 of the platform's
// decision).
//
// The gateway mounts the handler as the root of its listener, around
// everything it already answers. On a request for one of the frontend's hosts
// it:
//
//   - passes /api and everything under it, /healthz and the /.well-known/
//     paths the gateway answers itself (Config.WellKnown) to the
//     gateway, so an API route is never shadowed and an unknown /api path
//     stays the gateway's own 404, never the app's index.html; the rest of
//     /.well-known/ is the app's (app-association files, security.txt);
//   - answers GET and HEAD with the bundle's file at the path, and every
//     other method with 405;
//   - answers a path that names no file with index.html (the single-page
//     app's fallback), except a path whose last segment has an extension and
//     whose request does not accept HTML, and a /.well-known/ path: a missing
//     script or image is a 404, never a page of HTML served as JavaScript.
//
// A request for any other host goes to the gateway untouched: on the API's
// own host a path that is not the API is the gateway's 404, not the app.
//
// # Caching
//
// A file that never changes under its name is sent with `Cache-Control:
// public, max-age=31536000, immutable`: one a Vite manifest
// (`.vite/manifest.json`, `build.manifest: true`) lists as built and whose
// name carries a hash (a build may emit `widget.js` under a fixed name), or
// — with no manifest — one directly under the top-level assets/ whose name
// ends in a token of Vite's default hash shape ([Immutable]). Everything else,
// index.html and the SPA fallback included, is `no-cache`: the browser keeps
// it but asks again every time, and an unchanged file answers 304 on its
// ETag. A new deploy is therefore seen on the next load.
//
// # Compression
//
// The handler compresses: not every target has an edge that does (a cloud
// load balancer does not). A precompressed variant the build wrote beside a
// file (`x.js.br`, `x.js.gz`) is sent when the request accepts its coding;
// otherwise a text file of 1 KiB or more is gzipped (once, for an embedded
// file). Each representation has its own ETag, and `Vary: Accept-Encoding`
// tells a cache they differ. An edge that compresses leaves a response that
// already has a Content-Encoding as it is.
//
// # Headers
//
// On the frontend's hosts every response, the API's included, carries
// `Strict-Transport-Security: max-age=31536000` without includeSubDomains —
// the host is often the environment's bare domain, and pinning every name
// under it to https is the operator's call (`<PREFIX>_FRONTEND_HSTS_SUBDOMAINS`).
// A node frontend's hosts, which the gateway does not serve but which reach
// it (WebSocket upgrades, the app's API proxy), get the same from
// [HostOnlyHSTS] (`<PREFIX>_FRONTEND_HSTS_HOSTS`).
// The app's own responses keep the gateway's framing refusal
// (`frame-ancestors 'none'`, `X-Frame-Options: DENY`) unless
// `<PREFIX>_FRONTEND_FRAME_ANCESTORS` names who may frame them, and carry
// `<PREFIX>_FRONTEND_CSP` when it is set; with neither the app supplies its
// own policy (a `<meta http-equiv="Content-Security-Policy">`).
//
// # Server-side rendering
//
// With Options.Pages (lib/ssr) a page request — GET or HEAD of `/`, of
// index.html or of a path the SPA fallback answers — is offered to the
// renderer first, with the shell (the bundle's index.html): a crawler or a
// preview bot gets the rendered page, and a person, for whom the renderer
// declines, the shell as without it. Every page response then carries
// `Vary: User-Agent`, so a cache between keeps the two apart. Options.Hidden
// names what the bundle carries but never serves (the server bundle's
// directory). Without Pages and Hidden nothing of this runs: the responses
// are byte for byte what they were.
//
// # Where the files come from
//
// The bundle is embedded in the binary at build time. With
// `<PREFIX>_FRONTEND_DIR` set the handler serves that directory instead and
// ignores what is embedded — the local loop, where a one-shot build rewrites
// the directory and a reload shows it. The directory is opened as an
// [os.Root], so neither a `..` in the path nor a symbolic link in the tree
// reaches a file outside it.
package frontendserve

import (
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"mime"
	"net"
	"net/http"
	"os"
	"path"
	"strconv"
	"strings"
	"sync"

	"github.com/wandering-compiler/sdk/go/lib/httpheader"
)

// The variables [FromEnv] reads, after the gateway's env prefix.
const (
	// HostsVar names the hosts the bundle is served on, comma-separated:
	// `www.example.com,example.com`. A host without a port matches that host
	// on any port; a host with one (`localhost:5173`) matches that port only.
	HostsVar = "_FRONTEND_HOSTS"
	// DirVar names a directory to serve instead of the embedded bundle.
	DirVar = "_FRONTEND_DIR"
	// HSTSSubdomainsVar, `true`, keeps includeSubDomains in the frontend
	// hosts' Strict-Transport-Security (default false: the host alone).
	HSTSSubdomainsVar = "_FRONTEND_HSTS_SUBDOMAINS"
	// FrameAncestorsVar is the CSP frame-ancestors source list of the app's
	// responses (`'self'`, `'self' https://partner.example`); unset keeps
	// the gateway's `'none'`.
	FrameAncestorsVar = "_FRONTEND_FRAME_ANCESTORS"
	// CSPVar is a Content-Security-Policy for the app's responses, without
	// frame-ancestors (FrameAncestorsVar says that): `default-src 'self'`.
	// One policy: a comma, which would start another, is refused.
	CSPVar = "_FRONTEND_CSP"
	// HSTSHostsVar names the hosts of the frontends the gateway does not
	// serve itself (serve: node, whose app proxies the API and whose edge
	// sends WebSocket upgrades here), comma-separated like HostsVar: every
	// response for one gets the host-only HSTS ([HostOnlyHSTS]).
	HSTSHostsVar = "_FRONTEND_HSTS_HOSTS"
)

// HSTS is the Strict-Transport-Security a frontend's hosts get: the host
// alone; HSTSSubdomains with HSTSSubdomainsVar.
const (
	HSTS           = "max-age=31536000"
	HSTSSubdomains = "max-age=31536000; includeSubDomains"
)

// PlaceholderMarker is in the index.html codegen writes where the bundle
// will go, so a binary built without the frontend's build says so at boot.
const PlaceholderMarker = `<meta name="w17-frontend-placeholder" content="1">`

// ManifestPath is where a Vite build with build.manifest writes the list of
// the files it emitted under content-hashed names.
const ManifestPath = ".vite/manifest.json"

// wellKnownDir is the one hidden directory a bundle's files are served from.
const wellKnownDir = ".well-known"

// Options configure [New].
type Options struct {
	// Name is the frontend's name (its workload), for messages.
	Name string
	// Files is the bundle, rooted where index.html is.
	Files fs.FS
	// Hosts are the hosts the bundle is served on (see HostsVar).
	Hosts []string
	// WellKnown are the /.well-known/ paths the gateway answers itself: they
	// and every path under them reach the gateway; the rest of /.well-known/
	// is the bundle's.
	WellKnown []string
	// HSTS, set, is the Strict-Transport-Security of every response for
	// one of Hosts, the API's included; "" leaves the gateway's.
	HSTS string
	// FrameAncestors and CSP make the app's responses' framing and policy
	// (FrameAncestorsVar, CSPVar); "" leaves the gateway's.
	FrameAncestors, CSP string
	// Wrap, set, wraps what answers the app's paths: the gateway's
	// observability and panic recovery (the API has its own).
	Wrap func(http.Handler) http.Handler
	// Pages, set, renders page requests for the clients it chooses (SSR,
	// lib/ssr): see "Server-side rendering" above.
	Pages PageRenderer
	// Hidden are bundle paths never served, each a file or a directory
	// relative to the bundle's root (`server` for dist/server/): the server
	// bundle, which is code for the gateway, not for the browser.
	Hidden []string
}

// PageRenderer renders a page request itself, or declines. ServePage gets
// the shell (index.html) and reports whether it answered; false lets the
// shell be served as it is.
type PageRenderer interface {
	ServePage(w http.ResponseWriter, r *http.Request, shell []byte) bool
}

// New returns a handler that serves o.Files on o.Hosts and passes every
// other request to next. It refuses a host it cannot match by, and a
// header value that would not be one.
func New(next http.Handler, o Options) (http.Handler, error) {
	if next == nil {
		return nil, errors.New("frontendserve: no handler to pass the API to")
	}
	if o.Files == nil {
		return nil, fmt.Errorf("frontendserve: frontend %s has no files", o.Name)
	}
	hosts, err := parseHosts(o.Hosts)
	if err != nil {
		return nil, fmt.Errorf("frontendserve: frontend %s: %w", o.Name, err)
	}
	for _, p := range o.WellKnown {
		if !strings.HasPrefix(p, "/"+wellKnownDir+"/") || strings.ContainsAny(p, "?#") {
			return nil, fmt.Errorf("frontendserve: frontend %s: %q is not a /.well-known/ path", o.Name, p)
		}
	}
	csp, xfo, err := framing(o.FrameAncestors, o.CSP)
	if err != nil {
		return nil, fmt.Errorf("frontendserve: frontend %s: %w", o.Name, err)
	}
	var hidden []string
	for _, p := range o.Hidden {
		c := strings.Trim(p, "/")
		if c == "" || !fs.ValidPath(c) {
			return nil, fmt.Errorf("frontendserve: frontend %s: hidden path %q is not a path inside the bundle", o.Name, p)
		}
		hidden = append(hidden, c)
	}
	h := &handler{next: next, name: o.Name, files: o.Files, hosts: hosts, wellKnown: o.WellKnown,
		hsts: o.HSTS, csp: csp, xfo: xfo, hashed: manifestFiles(o.Files), pages: o.Pages, hidden: hidden}
	h.app = http.HandlerFunc(h.serveApp)
	if o.Wrap != nil {
		h.app = o.Wrap(h.app)
	}
	return h, nil
}

// Config configures [FromEnv]: what the generated gateway knows at build
// time.
type Config struct {
	// Prefix is the gateway's env prefix (`APP_GATEWAY`), Name the
	// frontend's workload.
	Prefix, Name string
	// Embedded is the bundle the binary carries, rooted at Root inside it.
	Embedded fs.FS
	Root     string
	// WellKnown, Wrap, Pages and Hidden are Options'.
	WellKnown []string
	Wrap      func(http.Handler) http.Handler
	Pages     PageRenderer
	Hidden    []string
	// Getenv reads the environment (os.Getenv when nil); Logf writes the
	// boot log (nothing when nil).
	Getenv func(string) string
	Logf   func(string, ...any)
}

// FromEnv is [New] configured from the gateway's environment: the hosts from
// `<prefix>_FRONTEND_HOSTS`, the files from `<prefix>_FRONTEND_DIR` when it
// is set, else embedded (rooted at Root inside it), and the headers of
// HSTSSubdomainsVar, FrameAncestorsVar and CSPVar. Logf reports what a
// reader of the boot log needs: no hosts (the bundle is served nowhere, and
// which variable says where), the directory served, an embedded placeholder
// (the image was built without the frontend).
func FromEnv(next http.Handler, c Config) (http.Handler, error) {
	getenv, logf := c.Getenv, c.Logf
	if getenv == nil {
		getenv = os.Getenv
	}
	if logf == nil {
		logf = func(string, ...any) {}
	}
	prefix, name := c.Prefix, c.Name
	hostList := getenv(prefix + HostsVar)
	var hosts []string
	for _, h := range strings.Split(hostList, ",") {
		if h = strings.TrimSpace(h); h != "" {
			hosts = append(hosts, h)
		}
	}
	if len(hosts) == 0 {
		logf("frontend %s: %s%s is empty, so the bundle is served on no host — set %s%s to the frontend's hosts, comma-separated (the deploy derives it from w17/infra.yaml); %s%s serves a directory instead of the embedded bundle",
			name, prefix, HostsVar, prefix, HostsVar, prefix, DirVar)
	}
	o := Options{Name: name, Hosts: hosts, WellKnown: c.WellKnown, Wrap: c.Wrap, HSTS: HSTS, Pages: c.Pages, Hidden: c.Hidden,
		FrameAncestors: getenv(prefix + FrameAncestorsVar), CSP: getenv(prefix + CSPVar)}
	switch v := strings.TrimSpace(getenv(prefix + HSTSSubdomainsVar)); v {
	case "", "false", "0":
	case "true", "1":
		o.HSTS = HSTSSubdomains
	default:
		return nil, fmt.Errorf("frontendserve: frontend %s: %s%s=%q — want true or false", name, prefix, HSTSSubdomainsVar, v)
	}
	if dir := getenv(prefix + DirVar); dir != "" {
		r, err := os.OpenRoot(dir)
		if err != nil {
			return nil, fmt.Errorf("frontendserve: frontend %s: %s%s=%s: %w", name, prefix, DirVar, dir, err)
		}
		o.Files = r.FS()
		logf("frontend %s: serving %s (%s%s), not the embedded bundle", name, dir, prefix, DirVar)
	} else {
		if c.Embedded == nil {
			return nil, fmt.Errorf("frontendserve: frontend %s has no embedded bundle and %s%s is not set", name, prefix, DirVar)
		}
		sub, err := fs.Sub(c.Embedded, c.Root)
		if err != nil {
			return nil, fmt.Errorf("frontendserve: frontend %s: embedded root %q: %w", name, c.Root, err)
		}
		o.Files = sub
		if b, err := fs.ReadFile(sub, "index.html"); err == nil && bytes.Contains(b, []byte(PlaceholderMarker)) {
			logf("frontend %s: the embedded bundle is codegen's placeholder — this binary was built without the frontend's build (the gateway image's Node stage), so its hosts answer \"the frontend has not been built\"", name)
		}
	}
	h, err := New(next, o)
	if err != nil && (o.FrameAncestors != "" || o.CSP != "") {
		err = fmt.Errorf("%w (%s%s, %s%s)", err, prefix, FrameAncestorsVar, prefix, CSPVar)
	}
	return h, err
}

// HostOnlyHSTS wraps next so that every response for one of the hosts in
// `<prefix>_FRONTEND_HSTS_HOSTS` (HSTSHostsVar) carries
// `Strict-Transport-Security: max-age=31536000`, without includeSubDomains:
// the hosts of a node frontend, which the gateway does not serve but which
// reach it — the edge sends their WebSocket upgrades under /api/ here with
// the Host kept, and the app's proxy forwards their API calls, naming the
// host in X-Forwarded-Host. Either one matches (a forged X-Forwarded-Host
// only weakens the requester's own HSTS). Like [New], it sits inside the
// gateway's security headers and replaces their value. Unset, next comes
// back as it is; a host it cannot match by is refused.
func HostOnlyHSTS(next http.Handler, prefix string, getenv func(string) string) (http.Handler, error) {
	if getenv == nil {
		getenv = os.Getenv
	}
	var in []string
	for _, h := range strings.Split(getenv(prefix+HSTSHostsVar), ",") {
		if h = strings.TrimSpace(h); h != "" {
			in = append(in, h)
		}
	}
	if len(in) == 0 {
		return next, nil
	}
	hosts, err := parseHosts(in)
	if err != nil {
		return nil, fmt.Errorf("frontendserve: %s%s: %w", prefix, HSTSHostsVar, err)
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fwd, _, _ := strings.Cut(httpheader.First(r.Header, httpheader.XForwardedHost), ",")
		if matchHost(hosts, r.Host) || (fwd != "" && matchHost(hosts, strings.TrimSpace(fwd))) {
			w.Header()[httpheader.StrictTransportSecurity] = []string{HSTS}
		}
		next.ServeHTTP(w, r)
	}), nil
}

// framing is the Content-Security-Policy and X-Frame-Options of the app's
// responses: "" and "" leave the gateway's. X-Frame-Options can say only
// DENY or SAMEORIGIN, so a list of origins drops it (xfo "-") and the CSP
// alone decides, as every current browser does.
func framing(ancestors, policy string) (csp, xfo string, err error) {
	ancestors, policy = strings.TrimSpace(ancestors), strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(policy), ";"))
	if ancestors == "" && policy == "" {
		return "", "", nil
	}
	if !headerSafe(ancestors) || strings.ContainsAny(ancestors, ";,") {
		return "", "", fmt.Errorf("frame ancestors %q are not one CSP source list (`'self'`, `'self' https://partner.example`)", ancestors)
	}
	if !headerSafe(policy) {
		return "", "", fmt.Errorf("content security policy %q is not one header value", policy)
	}
	if strings.Contains(policy, ",") {
		return "", "", fmt.Errorf("content security policy %q is more than one policy (a comma starts another, and a frame-ancestors in it would win) — give one policy, its directives separated by ';'", policy)
	}
	for _, d := range strings.Split(policy, ";") {
		if f := strings.Fields(d); len(f) > 0 && strings.EqualFold(f[0], "frame-ancestors") {
			return "", "", fmt.Errorf("content security policy %q names frame-ancestors — set the frame ancestors on their own", policy)
		}
	}
	fa := ancestors
	if fa == "" {
		fa = "'none'"
	}
	csp = "frame-ancestors " + fa
	if policy != "" {
		csp = policy + "; " + csp
	}
	switch fa {
	case "'none'":
		xfo = "DENY"
	case "'self'":
		xfo = "SAMEORIGIN"
	default:
		xfo = "-"
	}
	return csp, xfo, nil
}

// headerSafe reports whether s is printable ASCII: no line break, no NUL.
func headerSafe(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] < 0x20 || s[i] > 0x7e {
			return false
		}
	}
	return true
}

type handler struct {
	next      http.Handler
	app       http.Handler
	name      string
	files     fs.FS
	hosts     []hostMatch
	wellKnown []string
	hsts      string
	csp, xfo  string
	// hashed is the files a Vite manifest lists as built; nil without one
	// (the shape decides then).
	hashed map[string]bool
	etags  sync.Map // name → strong ETag, for files that never change (embedded)
	gz     sync.Map // name → gzipped content, for files that never change
	// pages renders page requests (nil without SSR); hidden are the cleaned
	// bundle paths never served.
	pages  PageRenderer
	hidden []string
}

type hostMatch struct {
	host string // lower-case, no trailing dot
	port string // "" = any port
}

func parseHosts(in []string) ([]hostMatch, error) {
	var out []hostMatch
	for _, raw := range in {
		h := strings.ToLower(strings.TrimSpace(raw))
		if h == "" {
			continue
		}
		if strings.ContainsAny(h, "/?#@ ") {
			return nil, fmt.Errorf("host %q is not a host name (no scheme, path or user)", raw)
		}
		host, port := splitHostPort(h)
		if host == "" {
			return nil, fmt.Errorf("host %q has no name", raw)
		}
		out = append(out, hostMatch{host: host, port: port})
	}
	return out, nil
}

// splitHostPort splits a Host header value: `example.com`, `example.com:8443`,
// `[::1]:80`, `::1`. The host comes back without brackets or a trailing dot.
func splitHostPort(h string) (host, port string) {
	host = h
	if hh, p, err := net.SplitHostPort(h); err == nil {
		host, port = hh, p
	} else if strings.HasPrefix(h, "[") && strings.HasSuffix(h, "]") {
		host = h[1 : len(h)-1]
	}
	return strings.TrimSuffix(strings.ToLower(host), "."), port
}

func (h *handler) matches(r *http.Request) bool {
	return matchHost(h.hosts, r.Host)
}

// matchHost reports whether a Host header value is one of hosts.
func matchHost(hosts []hostMatch, value string) bool {
	host, port := splitHostPort(value)
	for _, m := range hosts {
		if m.host == host && (m.port == "" || m.port == port) {
			return true
		}
	}
	return false
}

// gatewayPath reports whether p belongs to the gateway on every host: /api,
// /healthz and the /.well-known/ paths it answers.
func (h *handler) gatewayPath(p string) bool {
	if p == "/api" || strings.HasPrefix(p, "/api/") || p == "/healthz" {
		return true
	}
	for _, w := range h.wellKnown {
		if p == w || strings.HasPrefix(p, w+"/") {
			return true
		}
	}
	return false
}

func (h *handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if !h.matches(r) {
		h.next.ServeHTTP(w, r)
		return
	}
	if h.hsts != "" {
		w.Header()[httpheader.StrictTransportSecurity] = []string{h.hsts}
	}
	if h.gatewayPath(r.URL.Path) {
		h.next.ServeHTTP(w, r)
		return
	}
	h.app.ServeHTTP(w, r)
}

// serveApp answers one of the app's paths on one of the frontend's hosts.
func (h *handler) serveApp(w http.ResponseWriter, r *http.Request) {
	if h.csp != "" {
		w.Header()[httpheader.ContentSecurityPolicy] = []string{h.csp}
		if h.xfo == "-" {
			delete(w.Header(), httpheader.XFrameOptions)
		} else {
			w.Header()[httpheader.XFrameOptions] = []string{h.xfo}
		}
	}
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header()[httpheader.Allow] = []string{"GET, HEAD"}
		http.Error(w, http.StatusText(http.StatusMethodNotAllowed), http.StatusMethodNotAllowed)
		return
	}
	if strings.ContainsRune(r.URL.Path, 0) {
		http.Error(w, http.StatusText(http.StatusBadRequest), http.StatusBadRequest)
		return
	}
	// Clean resolves every `..` against the root, so the name never leaves
	// the bundle; fs.FS refuses one anyway.
	name := strings.TrimPrefix(path.Clean("/"+r.URL.Path), "/")
	if f, n, ok := h.open(name); ok {
		if n == "index.html" && h.renderPage(w, r, f) {
			return
		}
		h.serve(w, r, f, n)
		return
	}
	if !spaFallback(r, name) {
		http.NotFound(w, r)
		return
	}
	f, n, ok := h.open("index.html")
	if !ok {
		http.Error(w, "frontend "+h.name+" has no index.html", http.StatusNotFound)
		return
	}
	if h.renderPage(w, r, f) {
		return
	}
	h.serve(w, r, f, n)
}

// renderPage offers a page request (f is the shell, index.html, opened for
// serve) to Pages. It reports whether Pages answered; f is closed then, and
// left as it was for serve otherwise. Without Pages it does nothing.
func (h *handler) renderPage(w http.ResponseWriter, r *http.Request, f fs.File) bool {
	if h.pages == nil {
		return false
	}
	addVary(w.Header(), httpheader.UserAgent)
	shell, err := fs.ReadFile(h.files, "index.html")
	if err != nil {
		return false
	}
	if !h.pages.ServePage(w, r, shell) {
		return false
	}
	_ = f.Close()
	return true
}

// addVary adds a field name to Vary unless it is there.
func addVary(hd http.Header, name string) {
	for _, v := range hd[httpheader.Vary] {
		for _, f := range strings.Split(v, ",") {
			if strings.EqualFold(strings.TrimSpace(f), name) {
				return
			}
		}
	}
	hd.Add(httpheader.Vary, name)
}

// WriteCompressed writes body as a complete response with status: gzipped
// when it is 1 KiB or more and the request accepts gzip, with
// `Vary: Accept-Encoding` and its Content-Length, and no body on HEAD. For a
// page that is not a bundle file (a rendered page).
func WriteCompressed(w http.ResponseWriter, r *http.Request, status int, contentType string, body []byte) {
	hd := w.Header()
	hd[httpheader.ContentType] = []string{contentType}
	addVary(hd, httpheader.AcceptEncoding)
	if len(body) >= gzipMin && accepts(r, "gzip") {
		var buf bytes.Buffer
		zw, err := gzip.NewWriterLevel(&buf, gzip.DefaultCompression)
		if err == nil {
			_, werr := zw.Write(body)
			if cerr := zw.Close(); werr == nil && cerr == nil {
				hd[httpheader.ContentEncoding] = []string{"gzip"}
				body = buf.Bytes()
			}
		}
	}
	hd[httpheader.ContentLength] = []string{strconv.Itoa(len(body))}
	w.WriteHeader(status)
	if r.Method != http.MethodHead {
		_, _ = w.Write(body)
	}
}

// open finds the file a cleaned name stands for: the file, or a directory's
// index.html. A hidden segment (`.env`, `.vite/`) is never served, except a
// leading .well-known/ (the app's app-association files).
func (h *handler) open(name string) (fs.File, string, bool) {
	if name == "" {
		name = "index.html"
	}
	for i, seg := range strings.Split(name, "/") {
		if strings.HasPrefix(seg, ".") && (i != 0 || seg != wellKnownDir || name == wellKnownDir) {
			return nil, "", false
		}
	}
	for _, hp := range h.hidden {
		if name == hp || strings.HasPrefix(name, hp+"/") {
			return nil, "", false
		}
	}
	if !fs.ValidPath(name) {
		return nil, "", false
	}
	f, err := h.files.Open(name)
	if err != nil {
		return nil, "", false
	}
	st, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, "", false
	}
	if st.IsDir() {
		_ = f.Close()
		return h.open(path.Join(name, "index.html"))
	}
	if !st.Mode().IsRegular() {
		_ = f.Close()
		return nil, "", false
	}
	return f, name, true
}

// spaFallback reports whether a path that names no file gets index.html: a
// route of the app does; a missing asset (a last segment with an extension)
// does only when the request asks for a page; a /.well-known/ path never.
func spaFallback(r *http.Request, name string) bool {
	if name == wellKnownDir || strings.HasPrefix(name, wellKnownDir+"/") {
		return false
	}
	if path.Ext(path.Base(name)) == "" {
		return true
	}
	return strings.Contains(httpheader.First(r.Header, httpheader.Accept), "text/html")
}

// gzipMin is the smallest file the handler gzips: below it the coding's
// framing outweighs what it saves.
const gzipMin = 1024

// precompressed are the variants a build may write beside a file, in the
// order they are preferred.
var precompressed = []struct{ coding, ext string }{{"br", ".br"}, {"gzip", ".gz"}}

func (h *handler) serve(w http.ResponseWriter, r *http.Request, f fs.File, name string) {
	defer func() { _ = f.Close() }()
	st, err := f.Stat()
	if err != nil {
		http.Error(w, http.StatusText(http.StatusInternalServerError), http.StatusInternalServerError)
		return
	}
	hd := w.Header()
	ct := ContentType(name)
	hd[httpheader.ContentType] = []string{ct}
	if h.immutable(name) {
		hd[httpheader.CacheControl] = []string{"public, max-age=31536000, immutable"}
	} else {
		hd[httpheader.CacheControl] = []string{"no-cache"}
	}
	if compressible(ct) {
		hd.Add(httpheader.Vary, httpheader.AcceptEncoding)
		for _, v := range precompressed {
			if !accepts(r, v.coding) {
				continue
			}
			if vf, vn, ok := h.open(name + v.ext); ok {
				hd[httpheader.ContentEncoding] = []string{v.coding}
				if vst, err := vf.Stat(); err == nil {
					w = &fullLength{ResponseWriter: w, size: vst.Size()}
				}
				h.send(w, r, vf, vn)
				_ = vf.Close()
				return
			}
		}
		if st.Size() >= gzipMin && accepts(r, "gzip") {
			if b, err := h.gzipped(name, st, f); err == nil {
				hd[httpheader.ContentEncoding] = []string{"gzip"}
				if tag, err := h.etag(name, st, f); err == nil && tag != "" {
					hd[httpheader.ETag] = []string{variantTag(tag, "gzip")}
				}
				http.ServeContent(&fullLength{ResponseWriter: w, size: int64(len(b))}, r, name, st.ModTime(), bytes.NewReader(b))
				return
			}
		}
	}
	h.send(w, r, f, name)
}

// send writes f (named name) with an ETag of its own content.
func (h *handler) send(w http.ResponseWriter, r *http.Request, f fs.File, name string) {
	st, err := f.Stat()
	if err != nil {
		http.Error(w, http.StatusText(http.StatusInternalServerError), http.StatusInternalServerError)
		return
	}
	rs, ok := f.(io.ReadSeeker)
	if !ok {
		b, err := io.ReadAll(f)
		if err != nil {
			http.Error(w, http.StatusText(http.StatusInternalServerError), http.StatusInternalServerError)
			return
		}
		rs = bytes.NewReader(b)
	}
	if tag, err := h.etag(name, st, rs); err == nil && tag != "" {
		w.Header()[httpheader.ETag] = []string{tag}
	}
	http.ServeContent(w, r, name, st.ModTime(), rs)
}

// fullLength says the size of a compressed representation on a full (200)
// response: http.ServeContent leaves Content-Length out whenever a
// Content-Encoding is set (it cannot tell a coding the handler applied
// beforehand from one a wrapper applies while writing), and here the bytes
// are the representation. A range, a 304 and an error say their own.
type fullLength struct {
	http.ResponseWriter
	size int64
}

func (w *fullLength) WriteHeader(code int) {
	if code == http.StatusOK && httpheader.First(w.Header(), httpheader.ContentLength) == "" {
		w.Header()[httpheader.ContentLength] = []string{strconv.FormatInt(w.size, 10)}
	}
	w.ResponseWriter.WriteHeader(code)
}

func (w *fullLength) Unwrap() http.ResponseWriter { return w.ResponseWriter }

// variantTag is an ETag of another representation of the same content.
func variantTag(tag, coding string) string {
	return strings.TrimSuffix(tag, `"`) + "-" + coding + `"`
}

// gzipped is f's content gzipped: once for a file that never changes
// (embedded), on every request for one on disk.
func (h *handler) gzipped(name string, st fs.FileInfo, f fs.File) ([]byte, error) {
	fixed := st.ModTime().IsZero()
	if fixed {
		if v, ok := h.gz.Load(name); ok {
			return v.([]byte), nil
		}
	}
	src, err := io.ReadAll(f)
	if err != nil {
		return nil, err
	}
	if s, ok := f.(io.Seeker); ok {
		if _, err := s.Seek(0, io.SeekStart); err != nil {
			return nil, err
		}
	}
	level := gzip.DefaultCompression
	if fixed {
		level = gzip.BestCompression
	}
	var buf bytes.Buffer
	zw, err := gzip.NewWriterLevel(&buf, level)
	if err != nil {
		return nil, err
	}
	if _, err := zw.Write(src); err != nil {
		return nil, err
	}
	if err := zw.Close(); err != nil {
		return nil, err
	}
	if fixed {
		h.gz.Store(name, buf.Bytes())
	}
	return buf.Bytes(), nil
}

// compressible reports whether a Content-Type is text a coding shrinks (not
// an image, a font or a media file, which are compressed already).
func compressible(ct string) bool {
	t, _, _ := strings.Cut(ct, ";")
	switch t = strings.TrimSpace(t); {
	case strings.HasPrefix(t, "text/"):
		return true
	case t == "application/json", t == "application/manifest+json", t == "application/xml",
		t == "application/javascript", t == "image/svg+xml", t == "application/wasm":
		return true
	}
	return false
}

// accepts reports whether the request's Accept-Encoding takes coding: named
// with a q above 0, or `*` with one when it is not named.
func accepts(r *http.Request, coding string) bool {
	star := false
	for _, part := range strings.Split(httpheader.First(r.Header, httpheader.AcceptEncoding), ",") {
		tok, params, _ := strings.Cut(part, ";")
		tok = strings.ToLower(strings.TrimSpace(tok))
		q := 1.0
		for _, p := range strings.Split(params, ";") {
			k, v, ok := strings.Cut(strings.TrimSpace(p), "=")
			if ok && strings.EqualFold(strings.TrimSpace(k), "q") {
				if f, err := strconv.ParseFloat(strings.TrimSpace(v), 64); err == nil {
					q = f
				}
			}
		}
		switch tok {
		case coding:
			return q > 0
		case "*":
			star = q > 0
		}
	}
	return star
}

// etag is a strong tag of the content for a file that has no modification
// time (embedded: it never changes, so it is hashed once), and a weak one of
// size and time for a file on disk.
func (h *handler) etag(name string, st fs.FileInfo, r io.Reader) (string, error) {
	if !st.ModTime().IsZero() {
		return fmt.Sprintf(`W/"%x-%x"`, st.Size(), st.ModTime().UnixNano()), nil
	}
	if v, ok := h.etags.Load(name); ok {
		return v.(string), nil
	}
	rs, ok := r.(io.ReadSeeker)
	if !ok {
		return "", nil
	}
	sum := sha256.New()
	if _, err := io.Copy(sum, rs); err != nil {
		return "", err
	}
	if _, err := rs.Seek(0, io.SeekStart); err != nil {
		return "", err
	}
	tag := `"` + hex.EncodeToString(sum.Sum(nil)[:16]) + `"`
	h.etags.Store(name, tag)
	return tag, nil
}

// immutable reports whether a bundle file never changes under its name: the
// manifest's word when the bundle has one, else the shape's ([Immutable]).
func (h *handler) immutable(name string) bool {
	if h.hashed != nil {
		return h.hashed[name]
	}
	return Immutable(name)
}

// manifestFiles is the set of files a Vite manifest (ManifestPath) lists as
// built (every entry's file, css and assets) whose name carries a hash: the
// manifest lists what the build wrote, and a build may write a name of its
// own choosing (`entryFileNames: '[name].js'` gives widget.js, an
// assetFileNames without [hash] keeps a file's own name), which a deploy
// changes under the same name. A listed name is taken as hashed when it
// ends, before its extension, in a `-` or `.` and 8 characters of the
// base64url alphabet that are neither all lower-case letters nor all digits
// (a word, a date) — and not when it is the entry's own source's name. Nil
// when the bundle has no manifest, one that does not parse, or one that
// lists nothing.
func manifestFiles(files fs.FS) map[string]bool {
	b, err := fs.ReadFile(files, ManifestPath)
	if err != nil {
		return nil
	}
	var m map[string]struct {
		File   string   `json:"file"`
		Src    string   `json:"src"`
		CSS    []string `json:"css"`
		Assets []string `json:"assets"`
	}
	if json.Unmarshal(b, &m) != nil || len(m) == 0 {
		return nil
	}
	stem := func(p string) string { base := path.Base(p); return strings.TrimSuffix(base, path.Ext(base)) }
	out := map[string]bool{}
	for _, c := range m {
		for i, f := range append(append([]string{c.File}, c.CSS...), c.Assets...) {
			if f == "" || (i == 0 && c.Src != "" && stem(f) == stem(c.Src)) {
				continue
			}
			if name := strings.TrimPrefix(path.Clean("/"+f), "/"); hashedName(name) {
				out[name] = true
			}
		}
	}
	return out
}

// hashedName reports whether a built file's name ends, before its
// extension, in a token a content hash has the shape of (looseHashToken).
func hashedName(name string) bool {
	stem := strings.TrimSuffix(path.Base(name), path.Ext(name))
	for i := len(stem) - 1; i > 0; i-- {
		if (stem[i] == '-' || stem[i] == '.') && looseHashToken(stem[i+1:]) {
			return true
		}
	}
	return false
}

// looseHashToken is a hash of a file the manifest lists: 8 characters of the
// base64url alphabet, not all lower-case letters (a word) and not all digits
// (a date).
func looseHashToken(s string) bool {
	if len(s) != 8 {
		return false
	}
	word, number := true, true
	for _, c := range s {
		switch {
		case c >= '0' && c <= '9':
			word = false
		case c >= 'a' && c <= 'z':
			number = false
		case c >= 'A' && c <= 'Z', c == '-', c == '_':
			word, number = false, false
		default:
			return false
		}
	}
	return !word && !number
}

// contentTypes are the types of the files a bundle carries, fixed here so
// they do not depend on the image's /etc/mime.types (a distroless image has
// none, and Go's built-in table lacks several).
var contentTypes = map[string]string{
	".html":        "text/html; charset=utf-8",
	".htm":         "text/html; charset=utf-8",
	".js":          "text/javascript; charset=utf-8",
	".mjs":         "text/javascript; charset=utf-8",
	".cjs":         "text/javascript; charset=utf-8",
	".css":         "text/css; charset=utf-8",
	".json":        "application/json",
	".map":         "application/json",
	".webmanifest": "application/manifest+json",
	".txt":         "text/plain; charset=utf-8",
	".xml":         "application/xml",
	".svg":         "image/svg+xml",
	".png":         "image/png",
	".jpg":         "image/jpeg",
	".jpeg":        "image/jpeg",
	".gif":         "image/gif",
	".webp":        "image/webp",
	".avif":        "image/avif",
	".ico":         "image/x-icon",
	".woff":        "font/woff",
	".woff2":       "font/woff2",
	".ttf":         "font/ttf",
	".otf":         "font/otf",
	".wasm":        "application/wasm",
	".pdf":         "application/pdf",
	".mp4":         "video/mp4",
	".webm":        "video/webm",
	".mp3":         "audio/mpeg",
}

// contentTypesByName are the types of the extensionless files a bundle
// serves: Apple's app-association file is JSON, and its validators want it
// said.
var contentTypesByName = map[string]string{
	"apple-app-site-association": "application/json",
}

// ContentType is the Content-Type a bundle file is served with: the fixed
// names and table, then the system's, then application/octet-stream (the gateway sends
// nosniff, so a type is never guessed from the bytes).
func ContentType(name string) string {
	if t, ok := contentTypesByName[path.Base(name)]; ok {
		return t
	}
	ext := strings.ToLower(path.Ext(name))
	if t, ok := contentTypes[ext]; ok {
		return t
	}
	if t := mime.TypeByExtension(ext); t != "" {
		return t
	}
	return "application/octet-stream"
}

// Immutable reports whether a bundle file never changes under its name, by
// the shape of Vite's default output (`build.assetsDir: assets`, names
// `[name]-[hash][extname]`): a file directly under the top-level assets/
// whose name ends, before its extension, in a `-` or `.` and a token of
// exactly 8 characters of the base64url alphabet with at least one digit
// and at least one upper-case letter — `assets/index-B1a2c3D4.js`.
//
// The shape is a guess, and it guesses towards `no-cache`: a word of a
// file's own name (`hero-Background`, `report-2024Q4`, `logo-header2x`,
// `photo-20241231`) is not one, and about a quarter of real hashes (those
// with no digit or no capital) are not either — revalidated, never stale. A
// bundle that carries Vite's manifest (`build.manifest: true`) is not
// guessed at the same way: the manifest names the built files, and a listed
// name with a hash token of any letters is immutable ([New]).
func Immutable(name string) bool {
	dir, base := path.Split(name)
	if dir != "assets/" {
		return false
	}
	stem := strings.TrimSuffix(base, path.Ext(base))
	for i := len(stem) - 1; i > 0; i-- {
		if stem[i] != '-' && stem[i] != '.' {
			continue
		}
		if hashToken(stem[i+1:]) {
			return true
		}
	}
	return false
}

// hashToken reports whether s has the shape of Vite's default content hash:
// 8 characters of the base64url alphabet, a digit and a capital among them.
func hashToken(s string) bool {
	if len(s) != 8 {
		return false
	}
	digit, upper := false, false
	for _, c := range s {
		switch {
		case c >= '0' && c <= '9':
			digit = true
		case c >= 'A' && c <= 'Z':
			upper = true
		case c >= 'a' && c <= 'z', c == '-', c == '_':
		default:
			return false
		}
	}
	return digit && upper
}
