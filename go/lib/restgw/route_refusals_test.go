package restgw

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/wandering-compiler/sdk/go/lib/httproute"
)

// An unknown path and an unserved method answer the JSON error envelope,
// not the router's plain-text defaults.
func TestRouteRefusals_AnswerTheEnvelope(t *testing.T) {
	r := httproute.NewRouter(NotFound(), MethodNotAllowed())
	r.Handle(http.MethodGet, "/notes", http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {}))
	r.Handle(http.MethodPost, "/notes", http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {}))
	if err := r.Freeze(); err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		method, path string
		status       int
		code         string
	}{
		{http.MethodGet, "/x", http.StatusNotFound, "NOT_FOUND"},
		{http.MethodDelete, "/notes", http.StatusMethodNotAllowed, "UNIMPLEMENTED"},
	} {
		w := httptest.NewRecorder()
		r.ServeHTTP(w, httptest.NewRequest(tc.method, tc.path, nil))
		if w.Code != tc.status || !strings.HasPrefix(w.Header().Get("Content-Type"), "application/json") {
			t.Fatalf("%s %s: %d %q", tc.method, tc.path, w.Code, w.Header().Get("Content-Type"))
		}
		// Only the router's own 404 is marked: a handler's says a record is missing.
		if marked := w.Header().Get(NoRouteHeader) != ""; marked != (tc.status == http.StatusNotFound) {
			t.Fatalf("%s %s: %s marked = %v", tc.method, tc.path, NoRouteHeader, marked)
		}
		var env struct {
			Error struct {
				Code, Message string
			}
		}
		if err := json.Unmarshal(w.Body.Bytes(), &env); err != nil || env.Error.Code != tc.code || env.Error.Message == "" {
			t.Fatalf("%s %s: body %s (%v)", tc.method, tc.path, w.Body, err)
		}
		if tc.status == http.StatusMethodNotAllowed && w.Header().Get("Allow") != "GET, POST" {
			t.Fatalf("405 Allow = %q, want exactly the path's methods", w.Header().Get("Allow"))
		}
	}
}

// The generated gateway's shape: an API router behind middleware, behind
// the public front. The Allow header names the methods the API route
// serves, never the refused one (report 01a27e89: with chi's outer
// Mount("/") every method read as allowed).
func TestMethodNotAllowed_BehindTheFront(t *testing.T) {
	ok := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {})
	api := httproute.NewRouter(NotFound(), MethodNotAllowed())
	api.Handle(http.MethodGet, "/api/v1/bookings", ok)
	api.Handle(http.MethodPost, "/api/v1/bookings", ok)
	if err := api.Freeze(); err != nil {
		t.Fatal(err)
	}
	wrapped := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { api.ServeHTTP(w, r) })
	front := httproute.NewFront(wrapped, MethodNotAllowed())
	front.HandleMethod(http.MethodGet, "/healthz", ok)

	w := httptest.NewRecorder()
	front.ServeHTTP(w, httptest.NewRequest(http.MethodDelete, "/api/v1/bookings", nil))
	if w.Code != http.StatusMethodNotAllowed {
		t.Fatalf("DELETE: %d", w.Code)
	}
	allow := strings.Join(w.Header().Values("Allow"), ", ")
	if !strings.Contains(allow, http.MethodGet) || !strings.Contains(allow, http.MethodPost) || strings.Contains(allow, http.MethodDelete) || strings.Contains(allow, http.MethodPut) {
		t.Errorf("Allow = %q, want GET and POST only (HEAD with GET)", allow)
	}
}
