package restgw

import (
	"net/http"
	"net/http/httptest"
	"regexp"
	"testing"

	"github.com/google/uuid"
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
