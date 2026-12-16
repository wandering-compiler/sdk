package restgw

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/go-chi/chi/v5"
)

// An unknown path and an unserved method answer the JSON error envelope,
// not the router's plain-text defaults.
func TestRouteRefusals_AnswerTheEnvelope(t *testing.T) {
	r := chi.NewRouter()
	r.Get("/notes", func(w http.ResponseWriter, _ *http.Request) {})
	r.NotFound(NotFound())
	r.MethodNotAllowed(MethodNotAllowed())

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
		var env struct {
			Error struct {
				Code, Message string
			}
		}
		if err := json.Unmarshal(w.Body.Bytes(), &env); err != nil || env.Error.Code != tc.code || env.Error.Message == "" {
			t.Fatalf("%s %s: body %s (%v)", tc.method, tc.path, w.Body, err)
		}
		if tc.status == http.StatusMethodNotAllowed && w.Header().Get("Allow") == "" {
			t.Fatal("405 without Allow")
		}
	}
}

// The generated gateway's shape: an API router behind middleware, mounted at
// the root of a public router. The Allow header names the methods the API
// route serves, not every method the outer mount matches.
func TestMethodNotAllowedOn_TheMountedRouter(t *testing.T) {
	api := chi.NewRouter()
	api.Get("/api/v1/bookings", func(w http.ResponseWriter, _ *http.Request) {})
	api.Post("/api/v1/bookings", func(w http.ResponseWriter, _ *http.Request) {})
	api.NotFound(NotFound())
	api.MethodNotAllowed(MethodNotAllowedOn(api))
	wrapped := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { api.ServeHTTP(w, r) })
	public := chi.NewRouter()
	public.MethodNotAllowed(MethodNotAllowed())
	public.Get("/healthz", func(w http.ResponseWriter, _ *http.Request) {})
	public.Mount("/", wrapped)

	w := httptest.NewRecorder()
	public.ServeHTTP(w, httptest.NewRequest(http.MethodDelete, "/api/v1/bookings", nil))
	if w.Code != http.StatusMethodNotAllowed {
		t.Fatalf("DELETE: %d", w.Code)
	}
	if got := strings.Join(w.Header().Values("Allow"), ", "); got != "GET, POST" {
		t.Errorf("Allow = %q, want \"GET, POST\"", got)
	}
	// The outer router's own route keeps its answer.
	w = httptest.NewRecorder()
	public.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/healthz", nil))
	if w.Code != http.StatusMethodNotAllowed {
		t.Fatalf("POST /healthz: %d", w.Code)
	}
}
