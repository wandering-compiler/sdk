package restgw

import (
	"net/http"
	"net/http/httptest"
	"regexp"
	"testing"

	"github.com/google/uuid"

	"github.com/wandering-compiler/sdk/go/internal/reqstate"
)

var uuidV4 = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)

// newRequestID formats exactly what uuid.NewString would: a version 4 UUID
// in lower-case canonical text form that parses back.
func TestNewRequestID_IsAVersion4UUID(t *testing.T) {
	for i := 0; i < 1000; i++ {
		id := newRequestID()
		if !uuidV4.MatchString(id) {
			t.Fatalf("%q is not a canonical version 4 UUID", id)
		}
		if _, err := uuid.Parse(id); err != nil {
			t.Fatalf("%q does not parse: %v", id, err)
		}
	}
}

// The request-id step of a request that came without an id allocates the id
// string, its one value slice, the context layer (WithValue + the boxed id)
// and the request copy — nothing for the random bytes, header-name
// canonicalisation or a header-map copy.
func TestRequestIDMiddleware_Allocations(t *testing.T) {
	if raceEnabled {
		t.Skip("the race detector's instrumentation allocates")
	}
	next := http.HandlerFunc(func(http.ResponseWriter, *http.Request) {})
	h := RequestIDMiddleware(RequestIDConfig{}, next)
	req := httptest.NewRequest(http.MethodGet, "/x", nil)
	req.Header.Set("Accept", "application/json")
	w := httptest.NewRecorder()
	allocs := testing.AllocsPerRun(200, func() {
		delete(req.Header, "X-Request-Id")
		delete(w.Header(), "X-Request-Id")
		h.ServeHTTP(w, req)
	})
	if allocs > 5 {
		t.Errorf("request-id middleware allocates %.0f per request, want at most 5", allocs)
	}
	t.Logf("allocs per request: %.0f", allocs)
}

// In a request with the gateway's per-request state (RecoverPanicMiddleware
// installs it) the id is the step's only allocation: the value slice is the
// state's own array, and neither a context layer nor a request copy is made.
func TestRequestIDMiddleware_AllocationsInState(t *testing.T) {
	if raceEnabled {
		t.Skip("the race detector's instrumentation allocates")
	}
	h := RequestIDMiddleware(RequestIDConfig{}, http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	base := httptest.NewRequest(http.MethodGet, "/x", nil)
	w := httptest.NewRecorder()
	allocs := testing.AllocsPerRun(200, func() {
		// A fresh state per request, as RecoverPanicMiddleware makes: one
		// allocation, the state being its own context node.
		st := reqstate.New(base.Context())
		req := *base
		req.Header = base.Header
		h.ServeHTTP(w, req.WithContext(st))
		delete(base.Header, "X-Request-Id")
		delete(w.Header(), "X-Request-Id")
	})
	// The state + the request copy above + the id (4 when the state needed
	// a context value of its own).
	if allocs > 3 {
		t.Errorf("request-id step in a request state allocates %.0f, want at most 3 (2 of them the test's own)", allocs)
	}
	t.Logf("allocs per request: %.0f", allocs)
}
