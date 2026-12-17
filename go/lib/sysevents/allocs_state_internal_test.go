//go:build !race

package sysevents

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/wandering-compiler/sdk/go/core/tracectx"
	"github.com/wandering-compiler/sdk/go/internal/callchain"
	"github.com/wandering-compiler/sdk/go/lib/reqmd"
)

// An HTTP request that keeps its metadata in its state (lib/reqmd) gets
// the edge's trace and chain through that state: no context node per
// value, no copy of the request. Measured (sdk work/md2, Go 1.27): 21 → 18
// for the request with lib/reqmd's middleware outside the edge.
const ceilHTTPInState = 18

func TestAllocs_HTTPRequestInState(t *testing.T) {
	r, q := allocRecorder()
	var sawTrace, sawChain bool
	h := reqmd.Middleware(r.HTTPMiddleware(HTTPOptions{Origin: OriginREST})(http.HandlerFunc(func(_ http.ResponseWriter, req *http.Request) {
		c := CallFrom(req.Context())
		c.SetMethod(echoMethod)
		c.SetRoute("/api/echo")
		c.SetMetadata(allocMD())
		_, sawTrace = tracectx.FromContext(req.Context())
		sawChain = len(callchain.From(req.Context())) == 1
	})))
	req := httptest.NewRequest(http.MethodGet, "/api/echo", nil)
	req.Header.Set(TraceparentKey, "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
	req.Header.Set("User-Agent", "allocs/1")
	w := httptest.NewRecorder()
	var enc eventEncoder
	arena := make([]byte, 0, 4096)
	n := testing.AllocsPerRun(200, func() {
		h.ServeHTTP(w, req)
		arena = writeOne(r, q, &enc, arena)
	})
	if !sawTrace || !sawChain {
		t.Fatalf("the handler does not see the edge's trace (%v) and chain (%v)", sawTrace, sawChain)
	}
	atMost(t, "HTTP request in its state + writer", n, ceilHTTPInState)
}
