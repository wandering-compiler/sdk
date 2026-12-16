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
