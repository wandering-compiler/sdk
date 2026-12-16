package dpopgw_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/wandering-compiler/sdk/go/internal/reqstate"
	"github.com/wandering-compiler/sdk/go/lib/restgw"
	"github.com/wandering-compiler/sdk/go/lib/restgw/dpopgw"
)

type edgeMarker struct{ name string }

// In a request with the gateway's state the edge's state is a field of it:
// r itself comes back, and the handlers find it. A second edge on the
// chain, or a request without the gateway's state, gets one of its own on a
// copy of r.
func TestBeginEdgeRequest(t *testing.T) {
	var r *http.Request
	restgw.RecoverPanicMiddleware(http.HandlerFunc(func(_ http.ResponseWriter, in *http.Request) { r = in })).
		ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/x", nil))
	outer := &edgeMarker{"outer"}
	st, r2 := dpopgw.BeginEdgeRequest(r, outer)
	if r2 != r || st.Edge != any(outer) || st.URL != r.URL {
		t.Fatal("the state's slot was not used")
	}
	if dpopgw.EdgeRequestFrom(r.Context()) != st {
		t.Fatal("EdgeRequestFrom does not find it")
	}
	inner := &edgeMarker{"inner"}
	st2, r3 := dpopgw.BeginEdgeRequest(r2, inner)
	if r3 == r2 || st2 == st || st2.Edge != any(inner) {
		t.Fatal("a second edge took the first one's state")
	}
	if dpopgw.EdgeRequestFrom(r3.Context()) != st2 || dpopgw.EdgeRequestFrom(r2.Context()) != st {
		t.Fatal("each edge's handlers must find their own state")
	}
	bare := httptest.NewRequest(http.MethodGet, "/x", nil)
	st3, r4 := dpopgw.BeginEdgeRequest(bare, outer)
	if r4 == bare || dpopgw.EdgeRequestFrom(r4.Context()) != st3 || dpopgw.EdgeRequestFrom(context.Background()) != nil {
		t.Fatal("a request without the gateway's state")
	}
	if !raceEnabled {
		rs := reqstate.From(r.Context())
		if got := testing.AllocsPerRun(200, func() {
			rs.DPoPEdgeOn = false
			_, _ = dpopgw.BeginEdgeRequest(r, outer)
		}); got != 0 {
			t.Errorf("BeginEdgeRequest in the gateway's state: %v allocs, want 0", got)
		}
	}
}
