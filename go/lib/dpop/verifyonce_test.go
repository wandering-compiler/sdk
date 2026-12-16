package dpop_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	jose "github.com/go-jose/go-jose/v4"

	"github.com/wandering-compiler/sdk/go/lib/dpop"
	"github.com/wandering-compiler/sdk/go/lib/restgw/dpopgw"
)

// The verify-once path: an edge checks a bound proof's possession on a probe
// context (its replay store records nothing there), asks the auth method for
// the binding, and the gate runs the full verification that records the jti.
// With dpopgw.VerifyOnce in front, the gate reuses the edge's checks of that
// exact proof and request.

const onceOrigin = "https://api.example.com"

type onceProbeKey struct{}

// onceStore records nothing on the probe pass and counts real records.
type onceStore struct {
	inner   dpop.JTIStore
	mu      sync.Mutex
	records int
}

func (s *onceStore) Record(ctx context.Context, key dpop.JTIKey, rec dpop.JTIRecord, ttl time.Duration) (dpop.JTIRecord, bool, error) {
	if ctx.Value(onceProbeKey{}) != nil {
		return rec, true, nil
	}
	s.mu.Lock()
	s.records++
	s.mu.Unlock()
	return s.inner.Record(ctx, key, rec, ttl)
}

type onceRig struct {
	v       *dpop.Verifier
	store   *onceStore
	binding map[string]string // token → thumbprint the auth method reports
	gate    *dpopgw.Gate
}

func newOnceRig(t *testing.T, reuse time.Duration) *onceRig {
	t.Helper()
	st := &onceStore{inner: dpop.NewMemoryJTIStore(0)}
	v, err := dpop.NewVerifier(dpop.Config{Origin: onceOrigin, JTIs: st, MintJTIs: dpop.NewMemoryJTIStore(0), ReuseWindow: reuse})
	if err != nil {
		t.Fatal(err)
	}
	rig := &onceRig{v: v, store: st, binding: map[string]string{}}
	rig.gate, err = dpopgw.NewGate(v, dpopgw.WithBinding(func(_ context.Context, tok string) (string, error) {
		return rig.binding[tok], nil
	}))
	if err != nil {
		t.Fatal(err)
	}
	return rig
}

// edge is the generated edge's shape: possession on a probe context, then
// the gate. once mounts dpopgw.VerifyOnce in front.
func (rig *onceRig) handler(once bool, next http.Handler) http.Handler {
	gated := rig.gate.Middleware(next)
	var h http.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tok, _ := dpop.AccessToken(r.Header.Get("Authorization"))
		proofs := r.Header.Values(dpop.HeaderProof)
		// The edge self-binds on the probe: the real binding is the gate's.
		_, err := rig.v.Verify(context.WithValue(r.Context(), onceProbeKey{}, true), dpop.Request{
			Method: r.Method, Path: r.URL.EscapedPath(), Proofs: proofs, AccessToken: tok, Binding: probeThumb(proofs),
		})
		if err != nil {
			w.WriteHeader(dpop.HTTPStatus(err))
			return
		}
		gated.ServeHTTP(w, r)
	})
	if once {
		h = dpopgw.VerifyOnce(h)
	}
	return h
}

// probeThumb is the thumbprint of the proof's embedded key (the generated
// edge's dpopProofKey); a test proof is always well-formed.
func probeThumb(proofs []string) string {
	if len(proofs) != 1 {
		return ""
	}
	jws, err := jose.ParseSignedCompact(proofs[0], dpop.AllowedAlgs)
	if err != nil || len(jws.Signatures) != 1 || jws.Signatures[0].Header.JSONWebKey == nil {
		return ""
	}
	th, _ := dpop.Thumbprint(jws.Signatures[0].Header.JSONWebKey.Key)
	return th
}

func onceReq(t *testing.T, k *dpop.Key, token string) *http.Request {
	t.Helper()
	r := httptest.NewRequest(http.MethodGet, "/r", nil)
	r.Header.Set("Authorization", "DPoP "+token)
	p, err := dpop.NewProof(k, http.MethodGet, onceOrigin+"/r", token, "")
	if err != nil {
		t.Fatal(err)
	}
	r.Header.Set(dpop.HeaderProof, p)
	return r
}

func run(h http.Handler, r *http.Request) int {
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, r)
	return rec.Code
}

func okNext(seen *string) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		v, _ := dpopgw.FromContext(r.Context())
		*seen = v.Thumbprint
		w.WriteHeader(http.StatusOK)
	})
}

func TestVerifyOnce_GateReusesTheEdgesChecks(t *testing.T) {
	rig := newOnceRig(t, 0)
	k := mustKey(t)
	thumb, _ := dpop.Thumbprint(k.Public())
	rig.binding["tok"] = thumb
	count, stop := dpop.CountFullChecks()
	defer stop()

	var seen string
	code := run(rig.handler(true, okNext(&seen)), onceReq(t, k, "tok"))
	if code != http.StatusOK || seen != thumb {
		t.Fatalf("status %d, gate saw %q, want 200 + %q", code, seen, thumb)
	}
	if n := count(); n != 1 {
		t.Errorf("proof checked in full %d times, want 1 (the edge's)", n)
	}
	if rig.store.records != 1 {
		t.Errorf("jti recorded %d times, want exactly 1 (the gate's)", rig.store.records)
	}
}

func TestVerifyOnce_WithoutTheSlotTheGateVerifiesAgain(t *testing.T) {
	rig := newOnceRig(t, 0)
	k := mustKey(t)
	thumb, _ := dpop.Thumbprint(k.Public())
	rig.binding["tok"] = thumb
	count, stop := dpop.CountFullChecks()
	defer stop()

	var seen string
	if code := run(rig.handler(false, okNext(&seen)), onceReq(t, k, "tok")); code != http.StatusOK || seen != thumb {
		t.Fatalf("status %d, gate saw %q", code, seen)
	}
	if n := count(); n != 2 {
		t.Errorf("proof checked in full %d times, want 2 (edge + gate, no slot)", n)
	}
	// The gate alone (no edge), with or without the slot, verifies in full.
	for _, once := range []bool{false, true} {
		h := rig.gate.Middleware(okNext(&seen))
		if once {
			h = dpopgw.VerifyOnce(h)
		}
		before := count()
		if code := run(h, onceReq(t, k, "tok")); code != http.StatusOK {
			t.Fatalf("gate alone (once=%v): status %d", once, code)
		}
		if count()-before != 1 {
			t.Errorf("gate alone (once=%v): %d full checks, want 1", once, count()-before)
		}
	}
}

func TestVerifyOnce_ReplayStillRefused(t *testing.T) {
	rig := newOnceRig(t, -1) // no reuse window: the same bytes twice are a replay
	k := mustKey(t)
	thumb, _ := dpop.Thumbprint(k.Public())
	rig.binding["tok"] = thumb
	h := rig.handler(true, okNext(new(string)))

	first := onceReq(t, k, "tok")
	if code := run(h, first); code != http.StatusOK {
		t.Fatalf("first: status %d", code)
	}
	again := httptest.NewRequest(http.MethodGet, "/r", nil)
	again.Header = first.Header.Clone()
	if code := run(h, again); code != http.StatusUnauthorized {
		t.Fatalf("replay: status %d, want 401", code)
	}
	if rig.store.records != 2 {
		t.Errorf("jti records %d, want 2 (one per request; the second refused)", rig.store.records)
	}
}

func TestVerifyOnce_TheBindingIsStillChecked(t *testing.T) {
	rig := newOnceRig(t, 0)
	k, other := mustKey(t), mustKey(t)
	otherThumb, _ := dpop.Thumbprint(other.Public())
	rig.binding["tok"] = otherThumb // the token belongs to another key
	if code := run(rig.handler(true, okNext(new(string))), onceReq(t, k, "tok")); code != http.StatusUnauthorized {
		t.Fatalf("status %d, want 401: the edge self-binds, the gate must check the real binding", code)
	}
	if rig.store.records != 0 {
		t.Errorf("a refused proof was recorded")
	}
}

// Nothing a client sends fills the slot, and a slot filled for one proof,
// request or verifier is not reused for another.
func TestVerifyOnce_SlotCannotBeForgedOrCarriedOver(t *testing.T) {
	rig := newOnceRig(t, 0)
	k := mustKey(t)
	thumb, _ := dpop.Thumbprint(k.Public())
	rig.binding["tok"] = thumb
	count, stop := dpop.CountFullChecks()
	defer stop()

	// Headers a client might try: nothing reads them.
	r := onceReq(t, k, "tok")
	for _, h := range []string{"X-W17-DPoP-Verified", "X-DPoP-Checked", "DPoP-Verified"} {
		r.Header.Set(h, "1")
	}
	if code := run(rig.gate.Middleware(okNext(new(string))), r); code != http.StatusOK || count() != 1 {
		t.Fatalf("status %d, %d full checks; want 200 and 1", code, count())
	}

	// A slot filled on one request's context, carried onto another request
	// with another proof: verified in full.
	ctx := dpop.WithVerifyOnce(context.Background())
	a := onceReq(t, k, "tok")
	if _, err := rig.v.Verify(context.WithValue(ctx, onceProbeKey{}, true), dpop.Request{Method: "GET", Path: "/r", Proofs: a.Header.Values(dpop.HeaderProof), AccessToken: "tok", Binding: thumb}); err != nil {
		t.Fatal(err)
	}
	before := count()
	b := onceReq(t, k, "tok").WithContext(ctx)
	if _, err := rig.gate.Verify(b); err != nil || count()-before != 1 {
		t.Fatalf("other proof on a carried slot: err %v, %d full checks; want nil and 1", err, count()-before)
	}
	// The other way round: the slot now holds b's proof. Another path or
	// token for that proof does not match it.
	before = count()
	if _, err := rig.v.Verify(ctx, dpop.Request{Method: "GET", Path: "/other", Proofs: b.Header.Values(dpop.HeaderProof), AccessToken: "tok", Binding: thumb}); err == nil || count()-before != 1 {
		t.Fatalf("another path: err %v, %d full checks; want a refusal after 1", err, count()-before)
	}
	// The same proof presented again on a carried slot is still a replay
	// once its reuse window closed: the jti record always runs.
	ctx2 := dpop.WithVerifyOnce(context.Background())
	short := newOnceRig(t, -1)
	short.binding["tok"] = thumb
	c := onceReq(t, k, "tok").WithContext(ctx2)
	if _, err := short.gate.Verify(c); err != nil {
		t.Fatal(err)
	}
	if _, err := short.gate.Verify(c); err == nil {
		t.Fatal("the same proof on the same slot was accepted twice with no reuse window")
	}

	// A slot filled by another verifier is not trusted.
	ctx3 := dpop.WithVerifyOnce(context.Background())
	d := onceReq(t, k, "tok").WithContext(ctx3)
	if _, err := rig.gate.Verify(d); err != nil {
		t.Fatal(err)
	}
	other := newOnceRig(t, 0)
	other.binding["tok"] = thumb
	before = count()
	if _, err := other.gate.Verify(d); err != nil || count()-before != 1 {
		t.Fatalf("another verifier: err %v, %d full checks; want nil and 1", err, count()-before)
	}
}
