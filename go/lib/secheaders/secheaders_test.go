package secheaders_test

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/wandering-compiler/sdk/go/lib/secheaders"
)

func TestMiddleware_SetsEveryDefault(t *testing.T) {
	// A bare 404 — the shape of every early return the wrap must cover.
	h := secheaders.Middleware(http.NotFoundHandler())
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/nope", nil))
	if rec.Code != http.StatusNotFound {
		t.Fatalf("status %d, want 404", rec.Code)
	}
	for k, want := range secheaders.Defaults {
		if got := rec.Header().Values(k); len(got) != 1 || got[0] != want {
			t.Errorf("%s = %q, want exactly [%q]", k, got, want)
		}
	}
	if got := rec.Header().Get("Strict-Transport-Security"); got != "max-age=31536000; includeSubDomains" {
		t.Errorf("HSTS = %q", got)
	}
	if got := rec.Header().Get("Content-Security-Policy"); got != "frame-ancestors 'none'" {
		t.Errorf("CSP = %q", got)
	}
}

func TestMiddleware_HandlerValueWins(t *testing.T) {
	h := secheaders.Middleware(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Referrer-Policy", "no-referrer")
		w.Header().Set("Content-Security-Policy", "default-src 'none'")
		w.WriteHeader(http.StatusOK)
	}))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	if got := rec.Header().Values("Referrer-Policy"); len(got) != 1 || got[0] != "no-referrer" {
		t.Errorf("Referrer-Policy = %q, want the handler's [no-referrer]", got)
	}
	if got := rec.Header().Values("Content-Security-Policy"); len(got) != 1 || got[0] != "default-src 'none'" {
		t.Errorf("CSP = %q, want the handler's", got)
	}
	if got := rec.Header().Get("X-Content-Type-Options"); got != "nosniff" {
		t.Errorf("nosniff dropped beside a handler's own headers: %q", got)
	}
}

// The values are shared between responses: a handler that adds to one must
// not change what the next response gets.
func TestMiddleware_AddDoesNotLeakIntoTheNextResponse(t *testing.T) {
	h := secheaders.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/add" {
			w.Header().Add("X-Frame-Options", "SAMEORIGIN")
		}
	}))
	first := httptest.NewRecorder()
	h.ServeHTTP(first, httptest.NewRequest(http.MethodGet, "/add", nil))
	if got := first.Header().Values("X-Frame-Options"); len(got) != 2 {
		t.Fatalf("X-Frame-Options = %q, want the default and the handler's", got)
	}
	second := httptest.NewRecorder()
	h.ServeHTTP(second, httptest.NewRequest(http.MethodGet, "/", nil))
	if got := second.Header().Values("X-Frame-Options"); len(got) != 1 || got[0] != "DENY" {
		t.Errorf("next response X-Frame-Options = %q, want exactly [DENY]", got)
	}
}

func TestMiddleware_Allocations(t *testing.T) {
	h := secheaders.Middleware(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	w := &headerOnly{h: http.Header{}}
	if n := testing.AllocsPerRun(100, func() {
		clear(w.h)
		h.ServeHTTP(w, req)
	}); n > 0 {
		t.Errorf("%v allocations per response, want 0", n)
	}
}

type headerOnly struct{ h http.Header }

func (w *headerOnly) Header() http.Header         { return w.h }
func (w *headerOnly) Write(b []byte) (int, error) { return len(b), nil }
func (w *headerOnly) WriteHeader(int)             {}

// ForAPIBody removes X-Frame-Options and nothing else; a later response from
// the same middleware still gets it.
func TestForAPIBody_DropsOnlyFrameOptions(t *testing.T) {
	h := secheaders.Middleware(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		secheaders.ForAPIBody(w.Header())
		w.WriteHeader(http.StatusOK)
	}))
	api := httptest.NewRecorder()
	h.ServeHTTP(api, httptest.NewRequest(http.MethodGet, "/v1/notes", nil))
	if got := api.Header().Values("X-Frame-Options"); len(got) != 0 {
		t.Errorf("X-Frame-Options = %q after ForAPIBody, want none", got)
	}
	for name, want := range secheaders.Defaults {
		if name != "X-Frame-Options" && api.Header().Get(name) != want {
			t.Errorf("%s = %q after ForAPIBody, want %q", name, api.Header().Get(name), want)
		}
	}
	page := httptest.NewRecorder()
	secheaders.Middleware(http.NotFoundHandler()).ServeHTTP(page, httptest.NewRequest(http.MethodGet, "/", nil))
	if got := page.Header().Get("X-Frame-Options"); got != "DENY" {
		t.Errorf("X-Frame-Options = %q on a response that did not call ForAPIBody, want DENY", got)
	}
}

// A served file is isolated from other sites: CORP same-site, COOP
// same-origin; a handler adding to one gets its own slice, never changing
// the next response's.
func TestForFileBody(t *testing.T) {
	h := http.Header{}
	secheaders.ForFileBody(h, false)
	if c, o := h.Get("Cross-Origin-Resource-Policy"), h.Get("Cross-Origin-Opener-Policy"); c != "same-site" || o != "same-origin" {
		t.Fatalf("CORP %q COOP %q, want same-site / same-origin", c, o)
	}
	h.Add("Cross-Origin-Resource-Policy", "cross-origin")
	next := http.Header{}
	secheaders.ForFileBody(next, false)
	if v := next.Values("Cross-Origin-Resource-Policy"); len(v) != 1 || v[0] != "same-site" {
		t.Fatalf("an Add on one response changed the next one's: %q", v)
	}
	public := http.Header{}
	secheaders.ForFileBody(public, true)
	if c, o := public.Get("Cross-Origin-Resource-Policy"), public.Get("Cross-Origin-Opener-Policy"); c != "cross-origin" || o != "same-origin" {
		t.Fatalf("a public file: CORP %q COOP %q, want cross-origin / same-origin", c, o)
	}
}
