package dpopgw_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/wandering-compiler/sdk/go/internal/reqstate"
	"github.com/wandering-compiler/sdk/go/lib/restgw"
	"github.com/wandering-compiler/sdk/go/lib/restgw/dpopgw"
)

// The fingerprint tells two header maps apart exactly when they differ
// outside Authorization: a name, a value, the number or the order of the
// values — and an encoding with no separator to shift (a value moved from
// one name or position to the next changes it).
func TestHeaderFingerprint(t *testing.T) {
	base := func() http.Header {
		return http.Header{
			"Accept":          {"application/json"},
			"Accept-Language": {"cs", "en;q=0.5"},
			"W17-Org":         {"acme"},
			"Authorization":   {"DPoP tok"},
			"X-Empty":         {},
			"X-Nil":           nil,
		}
	}
	want := dpopgw.HeaderFingerprint(base())
	same := map[string]func(h http.Header){
		"unchanged":                func(http.Header) {},
		"another Authorization":    func(h http.Header) { h["Authorization"] = []string{"DPoP other"} },
		"no Authorization":         func(h http.Header) { delete(h, "Authorization") },
		"two Authorization values": func(h http.Header) { h["Authorization"] = []string{"a", "b"} },
		"a value set to itself":    func(h http.Header) { h.Set("W17-Org", "acme") },
		"a clone": func(h http.Header) {
			c := h.Clone()
			clear(h)
			for k, v := range c {
				h[k] = v
			}
		},
		"the nil list made empty": func(h http.Header) { h["X-Nil"] = []string{} },
		"the empty list made nil": func(h http.Header) { h["X-Empty"] = nil },
	}
	for name, f := range same {
		h := base()
		f(h)
		if got := dpopgw.HeaderFingerprint(h); got != want {
			t.Errorf("%s: the fingerprint changed", name)
		}
	}
	differ := map[string]func(h http.Header){
		"a value changed":               func(h http.Header) { h.Set("W17-Org", "rival") },
		"a header added":                func(h http.Header) { h.Set("X-Added", "1") },
		"an empty header added":         func(h http.Header) { h["X-Added"] = nil },
		"a header removed":              func(h http.Header) { delete(h, "Accept") },
		"the empty list removed":        func(h http.Header) { delete(h, "X-Empty") },
		"a value appended":              func(h http.Header) { h.Add("Accept-Language", "de") },
		"the values reordered":          func(h http.Header) { h["Accept-Language"] = []string{"en;q=0.5", "cs"} },
		"two values joined":             func(h http.Header) { h["Accept-Language"] = []string{"csen;q=0.5"} },
		"a value split":                 func(h http.Header) { h["W17-Org"] = []string{"ac", "me"} },
		"an empty value added":          func(h http.Header) { h["W17-Org"] = []string{"acme", ""} },
		"the nil list given a value":    func(h http.Header) { h.Set("X-Nil", "v") },
		"a name renamed":                func(h http.Header) { h["W17-Orh"] = h["W17-Org"]; delete(h, "W17-Org") },
		"a value moved to a name":       func(h http.Header) { delete(h, "W17-Org"); h["W17-Orgacme"] = nil },
		"a non-canonical Authorization": func(h http.Header) { h["authorization"] = []string{"x"} },
		"a value edited in place":       func(h http.Header) { h["Accept"][0] = "text/html" },
	}
	for name, f := range differ {
		h := base()
		f(h)
		if got := dpopgw.HeaderFingerprint(h); got == want {
			t.Errorf("%s: the fingerprint did not change", name)
		}
	}
	// More names than the stack holds sort on the heap, the same way.
	big := http.Header{}
	for i := range 100 {
		big.Set("X-H"+strings.Repeat("a", i), "v")
	}
	if dpopgw.HeaderFingerprint(big) != dpopgw.HeaderFingerprint(big.Clone()) {
		t.Error("a large header set fingerprints differently")
	}
}

func TestHeaderFingerprint_Allocs(t *testing.T) {
	if raceEnabled {
		t.Skip("the race detector's instrumentation allocates")
	}
	h := http.Header{
		"Accept":          {"application/json"},
		"Accept-Language": {"cs", "en;q=0.5"},
		"User-Agent":      {strings.Repeat("Mozilla/5.0 ", 20)},
		"Cookie":          {strings.Repeat("c=1; ", 100)},
		"Authorization":   {"DPoP tok"},
	}
	if got := testing.AllocsPerRun(200, func() { _ = dpopgw.HeaderFingerprint(h) }); got != 0 {
		t.Errorf("HeaderFingerprint: %v allocs, want 0", got)
	}
}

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
