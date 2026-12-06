// Package frontendserve serves a static frontend's built bundle from the
// gateway that serves its API, on the frontend's own hosts
// (a-frontend-is-a-target-on-the-same-origin-as-its-api, §2 of the platform's
// decision).
//
// The gateway mounts the handler as the root of its listener, around
// everything it already answers. On a request for one of the frontend's hosts
// it:
//
//   - passes /api and everything under it, /.well-known/* and /healthz to the
//     gateway, so an API route is never shadowed and an unknown /api path
//     stays the gateway's own 404, never the app's index.html;
//   - answers GET and HEAD with the bundle's file at the path, and every
//     other method with 405;
//   - answers a path that names no file with index.html (the single-page
//     app's fallback), except a path whose last segment has an extension and
//     whose request does not accept HTML: a missing script or image is a 404,
//     never a page of HTML served as JavaScript.
//
// A request for any other host goes to the gateway untouched: on the API's
// own host a path that is not the API is the gateway's 404, not the app.
//
// # Caching
//
// A file under assets/ whose name carries a content hash (Vite's
// `index-B1a2c3D4.js`) never changes under that name: it is sent with
// `Cache-Control: public, max-age=31536000, immutable`. Everything else,
// index.html and the SPA fallback included, is `no-cache`: the browser keeps
// it but asks again every time, and an unchanged file answers 304 on its
// ETag. A new deploy is therefore seen on the next load.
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
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"mime"
	"net"
	"net/http"
	"os"
	"path"
	"strings"
	"sync"
)

// The variables [FromEnv] reads, after the gateway's env prefix.
const (
	// HostsVar names the hosts the bundle is served on, comma-separated:
	// `www.example.com,example.com`. A host without a port matches that host
	// on any port; a host with one (`localhost:5173`) matches that port only.
	HostsVar = "_FRONTEND_HOSTS"
	// DirVar names a directory to serve instead of the embedded bundle.
	DirVar = "_FRONTEND_DIR"
)

// PlaceholderMarker is in the index.html codegen writes where the bundle
// will go, so a binary built without the frontend's build says so at boot.
const PlaceholderMarker = `<meta name="w17-frontend-placeholder" content="1">`

// Options configure [New].
type Options struct {
	// Name is the frontend's name (its workload), for messages.
	Name string
	// Files is the bundle, rooted where index.html is.
	Files fs.FS
	// Hosts are the hosts the bundle is served on (see HostsVar).
	Hosts []string
}

// New returns a handler that serves o.Files on o.Hosts and passes every
// other request to next. It refuses a host it cannot match by.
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
	return &handler{next: next, name: o.Name, files: o.Files, hosts: hosts}, nil
}

// FromEnv is [New] configured from the gateway's environment: the hosts from
// `<prefix>_FRONTEND_HOSTS`, the files from `<prefix>_FRONTEND_DIR` when it
// is set, else embedded (rooted at root inside it). logf reports what a
// reader of the boot log needs: no hosts (the bundle is served nowhere), the
// directory served, an embedded placeholder (the image was built without the
// frontend).
func FromEnv(next http.Handler, prefix, name string, embedded fs.FS, root string, getenv func(string) string, logf func(string, ...any)) (http.Handler, error) {
	if getenv == nil {
		getenv = os.Getenv
	}
	if logf == nil {
		logf = func(string, ...any) {}
	}
	hostList := getenv(prefix + HostsVar)
	var hosts []string
	for _, h := range strings.Split(hostList, ",") {
		if h = strings.TrimSpace(h); h != "" {
			hosts = append(hosts, h)
		}
	}
	if len(hosts) == 0 {
		logf("frontend %s: %s%s is empty, so the bundle is served on no host", name, prefix, HostsVar)
	}
	var files fs.FS
	if dir := getenv(prefix + DirVar); dir != "" {
		r, err := os.OpenRoot(dir)
		if err != nil {
			return nil, fmt.Errorf("frontendserve: frontend %s: %s%s=%s: %w", name, prefix, DirVar, dir, err)
		}
		files = r.FS()
		logf("frontend %s: serving %s (%s%s), not the embedded bundle", name, dir, prefix, DirVar)
	} else {
		if embedded == nil {
			return nil, fmt.Errorf("frontendserve: frontend %s has no embedded bundle and %s%s is not set", name, prefix, DirVar)
		}
		sub, err := fs.Sub(embedded, root)
		if err != nil {
			return nil, fmt.Errorf("frontendserve: frontend %s: embedded root %q: %w", name, root, err)
		}
		files = sub
		if b, err := fs.ReadFile(sub, "index.html"); err == nil && bytes.Contains(b, []byte(PlaceholderMarker)) {
			logf("frontend %s: the embedded bundle is codegen's placeholder — this binary was built without the frontend's build (the gateway image's Node stage), so its hosts answer \"the frontend has not been built\"", name)
		}
	}
	return New(next, Options{Name: name, Files: files, Hosts: hosts})
}

type handler struct {
	next  http.Handler
	name  string
	files fs.FS
	hosts []hostMatch
	etags sync.Map // name → strong ETag, for files that never change (embedded)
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
	host, port := splitHostPort(r.Host)
	for _, m := range h.hosts {
		if m.host == host && (m.port == "" || m.port == port) {
			return true
		}
	}
	return false
}

// gatewayPath reports whether p belongs to the gateway on every host.
func gatewayPath(p string) bool {
	return p == "/api" || strings.HasPrefix(p, "/api/") ||
		p == "/.well-known" || strings.HasPrefix(p, "/.well-known/") ||
		p == "/healthz"
}

func (h *handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if !h.matches(r) || gatewayPath(r.URL.Path) {
		h.next.ServeHTTP(w, r)
		return
	}
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, HEAD")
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
	h.serve(w, r, f, n)
}

// open finds the file a cleaned name stands for: the file, or a directory's
// index.html. A hidden segment (`.env`, `.vite/`) is never served.
func (h *handler) open(name string) (fs.File, string, bool) {
	if name == "" {
		name = "index.html"
	}
	for _, seg := range strings.Split(name, "/") {
		if strings.HasPrefix(seg, ".") {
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
// does only when the request asks for a page.
func spaFallback(r *http.Request, name string) bool {
	if path.Ext(path.Base(name)) == "" {
		return true
	}
	return strings.Contains(r.Header.Get("Accept"), "text/html")
}

func (h *handler) serve(w http.ResponseWriter, r *http.Request, f fs.File, name string) {
	defer func() { _ = f.Close() }()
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
	hd := w.Header()
	hd.Set("Content-Type", ContentType(name))
	if Immutable(name) {
		hd.Set("Cache-Control", "public, max-age=31536000, immutable")
	} else {
		hd.Set("Cache-Control", "no-cache")
	}
	if tag, err := h.etag(name, st, rs); err == nil && tag != "" {
		hd.Set("ETag", tag)
	}
	http.ServeContent(w, r, name, st.ModTime(), rs)
}

// etag is a strong tag of the content for a file that has no modification
// time (embedded: it never changes, so it is hashed once), and a weak one of
// size and time for a file on disk.
func (h *handler) etag(name string, st fs.FileInfo, rs io.ReadSeeker) (string, error) {
	if !st.ModTime().IsZero() {
		return fmt.Sprintf(`W/"%x-%x"`, st.Size(), st.ModTime().UnixNano()), nil
	}
	if v, ok := h.etags.Load(name); ok {
		return v.(string), nil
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

// ContentType is the Content-Type a bundle file is served with: the fixed
// table, then the system's, then application/octet-stream (the gateway sends
// nosniff, so a type is never guessed from the bytes).
func ContentType(name string) string {
	ext := strings.ToLower(path.Ext(name))
	if t, ok := contentTypes[ext]; ok {
		return t
	}
	if t := mime.TypeByExtension(ext); t != "" {
		return t
	}
	return "application/octet-stream"
}

// Immutable reports whether a bundle file never changes under its name: a
// file under an assets/ directory (Vite's build.assetsDir) whose name ends in
// a content hash before its extension — `assets/index-B1a2c3D4.js`. A file
// copied from the app's public/ directory keeps its own name, and is not one
// unless that name itself ends in a token of the hash's shape.
func Immutable(name string) bool {
	dir, base := path.Split(name)
	if !strings.HasPrefix(dir, "assets/") && !strings.Contains(dir, "/assets/") {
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

// hashToken reports whether s looks like a content hash: 8 to 64 characters
// of the base64url alphabet with a digit or an upper-case letter in it (a
// word of the file's own name has neither).
func hashToken(s string) bool {
	if len(s) < 8 || len(s) > 64 {
		return false
	}
	mixed := false
	for _, c := range s {
		switch {
		case c >= '0' && c <= '9', c >= 'A' && c <= 'Z':
			mixed = true
		case c >= 'a' && c <= 'z', c == '-', c == '_':
		default:
			return false
		}
	}
	return mixed
}
