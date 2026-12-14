package dpopgw_test

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/wandering-compiler/sdk/go/lib/restgw"
	"github.com/wandering-compiler/sdk/go/lib/restgw/dpopgw"
)

func TestEdgeState_InStateAndWithout(t *testing.T) {
	type edge struct{ n int }
	// Without the gateway's state: a context value on a copy.
	r := httptest.NewRequest(http.MethodGet, "/p", nil)
	e1 := &edge{1}
	r1 := dpopgw.WithEdgeState(r, e1)
	if r1 == r || dpopgw.EdgeState(r1.Context()) != e1 || dpopgw.EdgeState(r.Context()) != nil {
		t.Fatal("edge state without the request state")
	}
	// With it: in the state, no copy; a second edge shadows for its inner
	// layers only.
	var outer, inner *http.Request
	restgw.RecoverPanicMiddleware(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		outer = dpopgw.WithEdgeState(r, e1)
		if outer != r {
			t.Error("WithEdgeState copied a request that has a state")
		}
		inner = dpopgw.WithEdgeState(outer, &edge{2})
	})).ServeHTTP(httptest.NewRecorder(), r)
	if dpopgw.EdgeState(outer.Context()) != e1 {
		t.Error("outer edge state")
	}
	if st, _ := dpopgw.EdgeState(inner.Context()).(*edge); st == nil || st.n != 2 {
		t.Error("inner edge state")
	}
}

func TestVerifyOnce_InState(t *testing.T) {
	r := httptest.NewRequest(http.MethodGet, "/p", nil)
	restgw.RecoverPanicMiddleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		dpopgw.VerifyOnce(http.HandlerFunc(func(_ http.ResponseWriter, got *http.Request) {
			if got != r {
				t.Error("VerifyOnce copied a request that has a state")
			}
		})).ServeHTTP(w, r)
	})).ServeHTTP(httptest.NewRecorder(), r)
	if _, ok := dpopgw.FromContext(r.Context()); ok {
		t.Error("an unverified request has a verdict")
	}
}
