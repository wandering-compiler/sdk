package frontendserve

import (
	"bytes"
	"compress/gzip"
	"io"
	"net/http"
	"net/http/httptest"
	"os/exec"
	"strings"
	"testing"
	"testing/fstest"
)

// botPages renders for the User-Agent "bot" and declines everyone else.
type botPages struct {
	calls  []string
	shells []string
}

func (p *botPages) ServePage(w http.ResponseWriter, r *http.Request, shell []byte) bool {
	p.calls = append(p.calls, r.Method+" "+r.URL.Path)
	p.shells = append(p.shells, string(shell))
	if r.UserAgent() != "bot" {
		return false
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_, _ = w.Write([]byte("<rendered>"))
	return true
}

func withPages(t *testing.T, p PageRenderer, hidden ...string) http.Handler {
	t.Helper()
	files := bundle()
	files["server/entry-server.js"] = &fstest.MapFile{Data: []byte("globalThis.__ssr = {}")}
	h, err := New(api, Options{Name: "web", Files: files, Hosts: []string{"example.com"}, Pages: p, Hidden: hidden})
	if err != nil {
		t.Fatal(err)
	}
	return h
}

// Break-proof: without Pages a page response is exactly what it was before
// SSR existed — headers and body — and in particular has no
// `Vary: User-Agent`.
func TestWithoutPagesNothingChanges(t *testing.T) {
	h := newHandler(t)
	for _, target := range []string{"/", "/index.html", "/deep/link"} {
		for _, m := range []string{"GET", "HEAD"} {
			r := do(h, m, "example.com", target)
			want := http.Header{
				"Content-Type":   {"text/html; charset=utf-8"},
				"Cache-Control":  {"no-cache"},
				"Vary":           {"Accept-Encoding"},
				"Etag":           {r.hdr.Get("Etag")},
				"Content-Length": {"33"},
				"Accept-Ranges":  {"bytes"},
			}
			if r.hdr.Get("Etag") == "" {
				t.Errorf("%s %s: no ETag", m, target)
			}
			if target == "/index.html" {
				// http.ServeContent redirects /index.html to ./
				continue
			}
			if r.code != 200 || !equalHeaders(r.hdr, want) {
				t.Errorf("%s %s: %d %v, want 200 %v", m, target, r.code, r.hdr, want)
			}
			if m == "GET" && r.body != indexBody {
				t.Errorf("%s %s: body %q", m, target, r.body)
			}
		}
	}
}

func equalHeaders(a, b http.Header) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range b {
		if strings.Join(a.Values(k), "|") != strings.Join(v, "|") {
			return false
		}
	}
	return true
}

// A person's page with Pages (the renderer declines) is the page without
// Pages plus `Vary: User-Agent`; a bot's is the renderer's.
func TestPagesForBotsShellForPeople(t *testing.T) {
	p := &botPages{}
	with := withPages(t, p, "server")
	without := newHandler(t)
	for _, target := range []string{"/", "/deep/link"} {
		person := do(with, "GET", "example.com", target, "User-Agent", "Firefox")
		plain := do(without, "GET", "example.com", target, "User-Agent", "Firefox")
		if person.body != plain.body || person.code != plain.code {
			t.Fatalf("%s: a person's page differs: %d %q vs %d %q", target, person.code, person.body, plain.code, plain.body)
		}
		ph := person.hdr.Clone()
		ph.Del("Vary")
		pl := plain.hdr.Clone()
		pl.Del("Vary")
		if !equalHeaders(ph, pl) {
			t.Fatalf("%s: headers differ beyond Vary:\n%v\n%v", target, ph, pl)
		}
		if v := strings.Join(person.hdr.Values("Vary"), ","); !strings.Contains(v, "User-Agent") || !strings.Contains(v, "Accept-Encoding") {
			t.Fatalf("%s: Vary %q on a person's page", target, v)
		}
		bot := do(with, "GET", "example.com", target, "User-Agent", "bot")
		if bot.body != "<rendered>" || !strings.Contains(strings.Join(bot.hdr.Values("Vary"), ","), "User-Agent") {
			t.Fatalf("%s: bot got %q, Vary %v", target, bot.body, bot.hdr.Values("Vary"))
		}
	}
	for _, s := range p.shells {
		if s != indexBody {
			t.Fatalf("the renderer got %q as the shell", s)
		}
	}
}

// Only page requests are offered to the renderer: never an asset, another
// directory's index, the API, or a method other than GET and HEAD.
func TestOnlyPagePathsAreOffered(t *testing.T) {
	p := &botPages{}
	h := withPages(t, p, "server")
	for _, c := range [][2]string{{"GET", "/assets/index-B1a2c3D4.js"}, {"GET", "/docs/"}, {"GET", "/api/v1/x"}, {"POST", "/"}, {"GET", "/robots.txt"}, {"GET", "/missing.js"}} {
		do(h, c[0], "example.com", c[1], "User-Agent", "bot")
	}
	if len(p.calls) != 0 {
		t.Fatalf("offered: %v", p.calls)
	}
	do(h, "HEAD", "example.com", "/x", "User-Agent", "bot")
	do(h, "GET", "example.com", "/", "User-Agent", "bot")
	if strings.Join(p.calls, ",") != "HEAD /x,GET /" {
		t.Fatalf("calls %v", p.calls)
	}
}

// The server bundle (Hidden) is never served, whoever asks.
func TestHiddenIsNeverServed(t *testing.T) {
	h := withPages(t, &botPages{}, "server")
	for _, target := range []string{"/server/entry-server.js", "/server/", "/server", "/./server/entry-server.js"} {
		r := do(h, "GET", "example.com", target)
		if strings.Contains(r.body, "__ssr") {
			t.Fatalf("%s served the server bundle", target)
		}
	}
	if r := do(h, "GET", "example.com", "/server/entry-server.js"); r.code != 404 {
		t.Fatalf("the hidden script: %d, want 404", r.code)
	}
	if _, err := New(api, Options{Name: "w", Files: bundle(), Hidden: []string{"../x"}}); err == nil {
		t.Fatal("a hidden path outside the bundle accepted")
	}
}

func TestWriteCompressed(t *testing.T) {
	big := bytes.Repeat([]byte("<p>x</p>"), 512)
	r := httptest.NewRequest("GET", "/", nil)
	r.Header.Set("Accept-Encoding", "gzip")
	w := httptest.NewRecorder()
	WriteCompressed(w, r, 404, "text/html; charset=utf-8", big)
	if w.Code != 404 || w.Header().Get("Content-Encoding") != "gzip" || !strings.Contains(w.Header().Get("Vary"), "Accept-Encoding") {
		t.Fatalf("%d %v", w.Code, w.Header())
	}
	zr, err := gzip.NewReader(w.Body)
	if err != nil {
		t.Fatal(err)
	}
	got, _ := io.ReadAll(zr)
	if !bytes.Equal(got, big) {
		t.Fatal("gzip round trip")
	}
	r = httptest.NewRequest("HEAD", "/", nil)
	w = httptest.NewRecorder()
	WriteCompressed(w, r, 200, "text/html", []byte("small"))
	if w.Body.Len() != 0 || w.Header().Get("Content-Length") != "5" || w.Header().Get("Content-Encoding") != "" {
		t.Fatalf("HEAD: %q %v", w.Body.String(), w.Header())
	}
}

// Break-proof: a program that serves a frontend links no JavaScript engine —
// neither frontendserve nor the engine-neutral lib/ssr imports moejs.
func TestNoJavaScriptEngineLinked(t *testing.T) {
	gobin, err := exec.LookPath("go")
	if err != nil {
		t.Skip("no go tool")
	}
	out, err := exec.Command(gobin, "list", "-deps",
		"github.com/wandering-compiler/sdk/go/lib/frontendserve",
		"github.com/wandering-compiler/sdk/go/lib/ssr").CombinedOutput()
	if err != nil {
		t.Fatalf("go list: %v\n%s", err, out)
	}
	if strings.Contains(string(out), "MoeForge") {
		t.Fatalf("a JavaScript engine is linked:\n%s", grep(string(out), "MoeForge"))
	}
	if !strings.Contains(string(out), "github.com/wandering-compiler/sdk/go/lib/frontendserve") {
		t.Fatal("go list listed nothing")
	}
}

func grep(s, sub string) string {
	var out []string
	for _, l := range strings.Split(s, "\n") {
		if strings.Contains(l, sub) {
			out = append(out, l)
		}
	}
	return strings.Join(out, "\n")
}
