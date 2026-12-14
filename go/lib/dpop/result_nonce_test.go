package dpop_test

import (
	"context"
	"testing"
	"time"

	"github.com/wandering-compiler/sdk/go/lib/dpop"
)

// Result.Nonce is the nonce the verified proof carried — the current
// bucket's or the previous one's — on the full check and on the
// WithVerifyOnce reuse alike, so a response can tell whether the client
// already holds the current nonce. With nonces off it is "".
func TestVerifyResult_ReportsTheProofsNonce(t *testing.T) {
	c := newClock()
	nonces := hmacNonces(t, c, time.Minute)
	v := newVerifier(t, nonces, func(cfg *dpop.Config) { cfg.Now = c.Now })
	k := mustKey(t)

	old, _ := nonces.Issue(k.Thumbprint())
	c.Advance(time.Minute)
	cur, _ := nonces.Issue(k.Thumbprint())
	if old == cur {
		t.Fatal("the two buckets issued the same nonce")
	}
	for _, n := range []string{old, cur} {
		req := get(sign(t, k, claims(c, n)))
		r, err := v.VerifyResult(context.Background(), req)
		if err != nil || r.Nonce != n {
			t.Fatalf("VerifyResult = (%+v, %v), want Nonce %q", r, err, n)
		}
	}

	// The reuse path (WithVerifyOnce): the same request verified a second
	// time in its context, inside the reuse window, reports the nonce too.
	ctx := dpop.WithVerifyOnce(context.Background())
	req := get(sign(t, k, dpop.Claims{JTI: "jti-once", HTM: "GET", HTU: testOrigin + "/r", IAT: c.Now().Unix(), Nonce: cur}))
	for i := range 2 {
		if r, err := v.VerifyResult(ctx, req); err != nil || r.Nonce != cur {
			t.Fatalf("verification %d in one context = (%+v, %v), want Nonce %q", i+1, r, err, cur)
		}
	}

	off := newVerifier(t, nil, func(cfg *dpop.Config) { cfg.Now = c.Now })
	r, err := off.VerifyResult(context.Background(), get(sign(t, k, claims(c, ""))))
	if err != nil || r.Nonce != "" {
		t.Fatalf("nonces off: VerifyResult = (%+v, %v), want no nonce", r, err)
	}
}
