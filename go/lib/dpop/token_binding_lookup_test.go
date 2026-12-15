package dpop_test

import (
	"context"
	"errors"
	"testing"

	"github.com/wandering-compiler/sdk/go/lib/dpop"
)

// TokenBindingLookup is BindingLookup handed the access token: asked with
// the request's token once the proof verified, its answer the binding and
// its error returned as it is; BindingLookup, when set too, is asked
// instead; an explicit Binding asks neither.
func TestVerify_TokenBindingLookup(t *testing.T) {
	c := newClock()
	v := newVerifier(t, nil, func(cfg *dpop.Config) { cfg.Now = c.Now })
	k, other := mustKey(t), mustKey(t)
	jti := 0
	req := func() dpop.Request {
		jti++
		cl := claims(c, "")
		cl.JTI = "tbl-" + string(rune('a'+jti))
		cl.ATH = dpop.AccessTokenHash("tok")
		return dpop.Request{Method: "GET", Path: "/r", Proofs: []string{sign(t, k, cl)}, AccessToken: "tok"}
	}
	var asked []string
	lookup := func(answer string, err error) func(context.Context, string) (string, error) {
		return func(_ context.Context, token string) (string, error) {
			asked = append(asked, token)
			return answer, err
		}
	}

	r := req()
	r.TokenBindingLookup = lookup(k.Thumbprint(), nil)
	if got, err := v.VerifyResult(context.Background(), r); err != nil || got.Thumbprint != k.Thumbprint() {
		t.Fatalf("bound to the proof's key: %q, %v", got.Thumbprint, err)
	}
	if len(asked) != 1 || asked[0] != "tok" {
		t.Fatalf("the lookup was asked %q, want once with the request's token", asked)
	}

	asked = nil
	r = req()
	r.TokenBindingLookup = lookup(other.Thumbprint(), nil)
	if _, err := v.VerifyResult(context.Background(), r); !errors.Is(err, dpop.ErrBindingMismatch) {
		t.Fatalf("bound to another key: %v, want ErrBindingMismatch", err)
	}

	boom := errors.New("backend down")
	r = req()
	r.TokenBindingLookup = lookup("", boom)
	if _, err := v.VerifyResult(context.Background(), r); !errors.Is(err, boom) {
		t.Fatalf("lookup error: %v, want it returned as it is", err)
	}

	asked = nil
	r = req()
	r.TokenBindingLookup = lookup(other.Thumbprint(), nil)
	r.BindingLookup = func(context.Context) (string, error) { return k.Thumbprint(), nil }
	if got, err := v.VerifyResult(context.Background(), r); err != nil || got.Thumbprint != k.Thumbprint() || len(asked) != 0 {
		t.Fatalf("with BindingLookup set too: %q, %v, token lookup asked %q; want BindingLookup's answer alone", got.Thumbprint, err, asked)
	}

	r = req()
	r.Binding = k.Thumbprint()
	r.TokenBindingLookup = lookup(other.Thumbprint(), nil)
	if _, err := v.VerifyResult(context.Background(), r); err != nil || len(asked) != 0 {
		t.Fatalf("with an explicit Binding: %v, token lookup asked %q; want neither lookup asked", err, asked)
	}

	r = req()
	r.Proofs = []string{r.Proofs[0] + "x"}
	r.TokenBindingLookup = lookup(k.Thumbprint(), nil)
	if _, err := v.VerifyResult(context.Background(), r); err == nil || len(asked) != 0 {
		t.Fatalf("a proof that does not verify: %v, lookup asked %q; want a refusal before any lookup", err, asked)
	}
}
