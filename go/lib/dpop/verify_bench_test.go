package dpop_test

import (
	"context"
	"testing"
	"time"

	"github.com/wandering-compiler/sdk/go/lib/dpop"
)

// BenchmarkVerify_BoundProof is one authenticated request's verification:
// a fresh proof bound to a token, with nonces, recorded in the memory
// store — what the gateway's edge and gate do per request.
func BenchmarkVerify_BoundProof(b *testing.B) {
	now := time.Unix(1_800_000_000, 0)
	n, err := dpop.NewHMACNonces(make([]byte, 32), dpop.WithNonceClock(func() time.Time { return now }))
	if err != nil {
		b.Fatal(err)
	}
	v, err := dpop.NewVerifier(dpop.Config{Origin: testOrigin, Nonces: n, Now: func() time.Time { return now }})
	if err != nil {
		b.Fatal(err)
	}
	k, err := dpop.GenerateKey(dpop.KeyP256)
	if err != nil {
		b.Fatal(err)
	}
	nonce, _ := n.Issue(k.Thumbprint())
	proofs := make([]string, 256)
	for i := range proofs {
		p, err := dpop.SignClaims(k, dpop.Claims{JTI: "j" + string(rune('a'+i%26)) + string(rune('a'+i/26)), HTM: "GET", HTU: testOrigin + "/r", IAT: now.Unix(), Nonce: nonce, ATH: dpop.AccessTokenHash("tok")})
		if err != nil {
			b.Fatal(err)
		}
		proofs[i] = p
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, _ = v.Verify(context.Background(), dpop.Request{Method: "GET", Path: "/r", Proofs: []string{proofs[i%len(proofs)]}, AccessToken: "tok", Binding: k.Thumbprint()})
		_, _ = n.Issue(k.Thumbprint())
	}
}
