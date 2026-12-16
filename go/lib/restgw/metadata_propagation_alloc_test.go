package restgw

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"

	"github.com/wandering-compiler/sdk/go/internal/reqstate"
)

var propagationHeaders = []string{"X-Request-Id", "traceparent", "tracestate", "baggage"}

// deferredRequest is a request whose state keeps its metadata in the
// library (lib/reqmd's Middleware ran), carrying the given headers.
func deferredRequest(st *reqstate.State, hdr map[string]string) *http.Request {
	r := httptest.NewRequest(http.MethodGet, "/x", nil)
	for k, v := range hdr {
		r.Header.Set(k, v)
	}
	return r.WithContext(reqstate.With(r.Context(), st))
}

// In a request that keeps its metadata in the library, the deferred
// propagation layer writes the pairs into the state's own array: nothing
// allocated, whether the layers outside wrote pairs before it or none (st.MD
// still nil).
func TestDeferredPropagation_AllocationsInLibraryState(t *testing.T) {
	if raceEnabled {
		t.Skip("the race detector's instrumentation allocates")
	}
	h := DeferredMetadataPropagationMiddleware(propagationHeaders, http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	st := &reqstate.State{MDOn: true}
	req := deferredRequest(st, map[string]string{
		"X-Request-Id": "4b0b7c8e-2d4e-4f7a-9c1e-1f2e3d4c5b6a",
		"Traceparent":  "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01",
		"Tracestate":   "congo=t61rcWkgMzE",
		"Baggage":      "userId=alice",
	})
	w := httptest.NewRecorder()
	for _, outer := range [][]string{nil, {"x-w17-audience", "app"}} {
		allocs := testing.AllocsPerRun(200, func() {
			st.MD = nil
			if outer != nil {
				st.MDAppendPairs(outer...) // else st.MD stays nil: no layer outside wrote
			}
			h.ServeHTTP(w, req)
		})
		t.Logf("outer pairs %v: allocs per request: %.0f", outer, allocs)
		if allocs != 0 {
			t.Errorf("outer pairs %v: deferred propagation allocates %.0f per request, want 0", outer, allocs)
		}
	}
}

// legacyLibraryRead is the library-state branch's write as it was: the
// pairs appended to st.MD as it stood, nil included.
func legacyLibraryRead(p *propagation, r *http.Request, md []string) []string {
	return p.read(r, md)
}

// The library-state branch keeps the same pairs in the same order as
// appending to st.MD did — after the outer layers' pairs, which it leaves
// as they were — for any number of headers, present or absent, including
// more than the state's array holds.
func TestDeferredPropagation_LibraryStateSamePairs(t *testing.T) {
	many := make([]string, 0, 24)
	for i := range 24 {
		many = append(many, fmt.Sprintf("X-H%02d", i))
	}
	for _, tc := range []struct {
		name    string
		headers []string
		present map[string]string
		outer   []string
	}{
		{"none present", propagationHeaders, nil, nil},
		{"some present", propagationHeaders, map[string]string{"Baggage": "b", "X-Request-Id": "id"}, nil},
		{"after outer pairs", propagationHeaders, map[string]string{"Traceparent": "tp", "Tracestate": "ts"}, []string{"x-w17-audience", "app", "w17-language", "cs"}},
		{"more than the array", many, func() map[string]string {
			m := map[string]string{}
			for i, h := range many {
				if i%3 != 1 {
					m[h] = fmt.Sprintf("v%d", i)
				}
			}
			return m
		}(), []string{"x-w17-audience", "app"}},
		{"outer pairs fill the array", many, func() map[string]string {
			m := map[string]string{}
			for i, h := range many {
				m[h] = fmt.Sprintf("v%d", i)
			}
			return m
		}(), slices.Repeat([]string{"k", "v"}, 15)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := newPropagation(tc.headers)
			st := &reqstate.State{MDOn: true}
			if tc.outer != nil {
				st.MDAppendPairs(tc.outer...)
			}
			r := deferredRequest(st, tc.present)
			want := legacyLibraryRead(p, r, slices.Clone(st.MD))

			var got []string
			h := DeferredMetadataPropagationMiddleware(tc.headers, http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
				got = slices.Clone(reqstate.From(r.Context()).MD)
			}))
			h.ServeHTTP(httptest.NewRecorder(), r)
			if !slices.Equal(got, want) {
				t.Fatalf("pairs\n got %q\nwant %q", got, want)
			}
			if !slices.Equal(got[:len(tc.outer)], tc.outer) {
				t.Fatalf("outer pairs changed: %q", got[:len(tc.outer)])
			}
		})
	}
}

// Two requests never share the pairs' storage: each state's array is its
// own, so writing one request's metadata leaves the other's as it was.
func TestDeferredPropagation_LibraryStateNotShared(t *testing.T) {
	h := DeferredMetadataPropagationMiddleware(propagationHeaders, http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	a, b := &reqstate.State{MDOn: true}, &reqstate.State{MDOn: true}
	h.ServeHTTP(httptest.NewRecorder(), deferredRequest(a, map[string]string{"X-Request-Id": "a"}))
	h.ServeHTTP(httptest.NewRecorder(), deferredRequest(b, map[string]string{"X-Request-Id": "b"}))
	if !slices.Equal(a.MD, []string{"x-request-id", "a"}) || !slices.Equal(b.MD, []string{"x-request-id", "b"}) {
		t.Fatalf("a %q, b %q", a.MD, b.MD)
	}
}
