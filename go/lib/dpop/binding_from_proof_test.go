package dpop_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/wandering-compiler/sdk/go/lib/dpop"
)

// BindingFromProof binds a token-carrying proof to the key its own header
// names: a good proof verifies and answers that key's thumbprint, on a
// fresh context and on one whose verify-once slot already holds the proof.
func TestVerify_BindingFromProof(t *testing.T) {
	c := newClock()
	v := newVerifier(t, nil, func(cfg *dpop.Config) { cfg.Now = c.Now })
	k := mustKey(t)
	cl := claims(c, "")
	cl.ATH = dpop.AccessTokenHash("tok")
	proof := sign(t, k, cl)
	req := dpop.Request{Method: "GET", Path: "/r", Proofs: []string{proof}, AccessToken: "tok", BindingFromProof: true}

	ctx := dpop.WithVerifyOnce(context.Background())
	got, err := v.VerifyResult(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	if got.Thumbprint != k.Thumbprint() {
		t.Fatalf("thumbprint %q, want %q", got.Thumbprint, k.Thumbprint())
	}
	// The same request again on the slot (reuse window): the binding still
	// comes from the proof.
	if got, err := v.VerifyResult(ctx, req); err != nil || got.Thumbprint != k.Thumbprint() {
		t.Fatalf("again: %q, %v", got.Thumbprint, err)
	}
	// A slot filled by a request with an explicit binding, then asked to take
	// the binding from the proof.
	cl.JTI = "other"
	proof2 := sign(t, k, cl)
	ctx2 := dpop.WithVerifyOnce(context.Background())
	if _, err := v.Verify(ctx2, dpop.Request{Method: "GET", Path: "/r", Proofs: []string{proof2}, AccessToken: "tok", Binding: k.Thumbprint()}); err != nil {
		t.Fatal(err)
	}
	if got, err := v.VerifyResult(ctx2, dpop.Request{Method: "GET", Path: "/r", Proofs: []string{proof2}, AccessToken: "tok", BindingFromProof: true}); err != nil || got.Thumbprint != k.Thumbprint() {
		t.Fatalf("slot without the header thumbprint: %q, %v", got.Thumbprint, err)
	}
}

// Without BindingFromProof, a token with no binding is still refused; with
// it, a header whose key the generated edge read differently from the
// signing key (a second member named jwk in another case) is refused as a
// binding mismatch, as it was when the edge computed the binding itself.
func TestVerify_BindingFromProofRefusals(t *testing.T) {
	c := newClock()
	v := newVerifier(t, nil, func(cfg *dpop.Config) { cfg.Now = c.Now })
	k, other := mustKey(t), mustKey(t)
	cl := claims(c, "")
	cl.ATH = dpop.AccessTokenHash("tok")
	proof := sign(t, k, cl)
	if _, err := v.Verify(context.Background(), dpop.Request{Method: "GET", Path: "/r", Proofs: []string{proof}, AccessToken: "tok"}); !errors.Is(err, dpop.ErrBindingMismatch) {
		t.Fatalf("no binding: %v", err)
	}
	otherProof := sign(t, other, cl)
	otherJWK := headerJWK(t, otherProof)
	twoKeys := headerEdit(t, proof, func(h string) string {
		return strings.Replace(h, `"jwk":`, `"Jwk":`+otherJWK+`,"jwk":`, 1)
	})
	_, err := v.Verify(context.Background(), dpop.Request{Method: "GET", Path: "/r", Proofs: []string{twoKeys}, AccessToken: "tok", BindingFromProof: true})
	if !errors.Is(err, dpop.ErrBindingMismatch) && !errors.Is(err, dpop.ErrBadSignature) {
		t.Fatalf("two keys: %v", err)
	}
}

// headerJWK is the raw `jwk` object text of a proof's header.
func headerJWK(t *testing.T, proof string) string {
	t.Helper()
	h := string(b64(t, strings.Split(proof, ".")[0]))
	i := strings.Index(h, `"jwk":`)
	if i < 0 {
		t.Fatalf("no jwk in %s", h)
	}
	rest := h[i+len(`"jwk":`):]
	return rest[:strings.Index(rest, "}")+1]
}
