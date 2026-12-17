package dpopgw_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"testing"
	"time"

	"github.com/wandering-compiler/sdk/go/lib/dpop"
	"github.com/wandering-compiler/sdk/go/lib/reqmeta"
	"github.com/wandering-compiler/sdk/go/lib/restgw"
	"github.com/wandering-compiler/sdk/go/lib/restgw/dpopgw"
)

// addressed is r as the generated chain hands it to the auth call: with the
// per-request state restgw.ClientAddrMiddleware installs (the client's
// address and the host it arrived on).
func addressed(t testing.TB, r *http.Request) *http.Request {
	t.Helper()
	var out *http.Request
	restgw.ClientAddrMiddleware([]netip.Prefix{netip.MustParsePrefix("10.0.0.0/8")})(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		out = r
	})).ServeHTTP(httptest.NewRecorder(), r)
	return out
}

// A cache hit on a DPoP-bound request — the edge's binding call on every
// request once the cache holds the token: the key is built from the
// request's credential headers, the proved key, the client's address and
// the host with no allocation, and the hit hands out the cached principal
// itself — an immutable value, so no copy: none at all (one, the answer's
// copy, while the cache held a []byte).
//
// Before the key was a struct: 9 — the namespace concatenated with the
// thumbprint, the canonical name of the ignored DPoP header, the SHA-256
// hasher, the []byte of each written value, the sum, its base64, and the
// address and host prefixes with their lengths.
func TestCachedAuthFuncWithPossession_HitAllocs(t *testing.T) {
	if raceEnabled {
		t.Skip("the race detector's instrumentation allocates")
	}
	const thumb = "0ZcOCORZNYy-DWpqq30jZyJGHTN0d2HglBV3uiguA4I"
	answer := reqmeta.PrincipalFromBytes([]byte("principal"))
	inner := func(context.Context, *http.Request) (reqmeta.Principal, error) { return answer, nil }
	fn := dpopgw.CachedAuthFuncWithPossession(inner, time.Hour, nil, func(context.Context) string { return thumb })
	r := httptest.NewRequest(http.MethodGet, "http://gw.example/api/v1/notes", nil)
	r.RemoteAddr = "203.0.113.7:41000"
	r.Header.Set("Authorization", "DPoP tok")
	r.Header.Set("DPoP", "proof")
	r.Header.Set("User-Agent", "allocs/1")
	r.Header.Set("Accept", "application/json")
	r = addressed(t, r)
	ctx := r.Context()
	if _, err := fn(ctx, r); err != nil {
		t.Fatal(err)
	}
	allocs := testing.AllocsPerRun(500, func() {
		if _, err := fn(ctx, r); err != nil {
			t.Fatal(err)
		}
	})
	t.Logf("cached auth hit allocs: %v", allocs)
	if allocs != 0 {
		t.Errorf("a cache hit costs %v allocations, want 0", allocs)
	}
}

// The gate's binding lookup is no closure over the request's token: the
// verifier is handed the gate's lookup, made once, and the token
// (dpop.Request.TokenBindingLookup). A bound proof verified a second time
// inside its reuse window (the signature verdict cached, the jti record
// this very proof's): 7, 8 with the closure.
func TestGateVerify_BoundAllocs(t *testing.T) {
	if raceEnabled {
		t.Skip("the race detector's instrumentation allocates")
	}
	k, err := dpop.GenerateKey(dpop.KeyEd25519)
	if err != nil {
		t.Fatal(err)
	}
	v, err := dpop.NewVerifier(dpop.Config{Origin: dpOrigin})
	if err != nil {
		t.Fatal(err)
	}
	b := &bindings{}
	b.set("tok", k.Thumbprint())
	g := dpGate(t, v, b)
	r := dpReq(t, k, http.MethodGet, "/r", "tok", "")
	if _, err := g.Verify(r); err != nil {
		t.Fatal(err)
	}
	allocs := testing.AllocsPerRun(500, func() {
		if _, err := g.Verify(r); err != nil {
			t.Fatal(err)
		}
	})
	t.Logf("gate verify (bound, reused proof) allocs: %v", allocs)
	if allocs > gateVerifyBoundAllocsWant {
		t.Errorf("Gate.Verify of a reused bound proof costs %v allocations, want <= %d", allocs, gateVerifyBoundAllocsWant)
	}
}

const gateVerifyBoundAllocsWant = 7
