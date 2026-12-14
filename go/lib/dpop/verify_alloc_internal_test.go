//go:build !race

// The race detector changes what escapes and allocates, so allocation counts
// are only measured without it.

package dpop

import (
	"crypto/ecdsa"
	"crypto/ed25519"
	"testing"
	"time"
)

// The verify path's allocations per call, pinned. Before the verifier read
// the JWS itself (sdk 5ad5fd7e, go-jose's ParseSignedCompact and Verify):
// checkProof 184 for ES256 and 133 for EdDSA, 130 and 101 with the
// signature verdict cached; the htu comparison 5 (two NormalizeHTU), ath 2.
//
// Before the thumbprint was hashed directly (thumbprint.go; go-jose's
// JSONWebKey.Thumbprint, 19 allocations for P-256 and 10 for Ed25519):
// checkProof 40 for ES256 and 15 for EdDSA, 30 and 15 cached.
//
// What is left is mostly outside this package's code: of ES256's 22,
// crypto/ecdsa's key parse and VerifyASN1 are 7 and 10. The package's own
// are the header's and the payload's decode, the P-256 point the key keeps,
// the Ed25519 key, the claims, and the thumbprint string.
func TestVerifyPath_Allocations(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	for _, tc := range []struct {
		kt                  KeyType
		full, cached, check float64
	}{
		{KeyP256, 22, 12, 10},
		{KeyEd25519, 5, 5, 0},
	} {
		k, err := GenerateKey(tc.kt)
		if err != nil {
			t.Fatal(err)
		}
		proof, err := SignClaims(k, Claims{JTI: "j", HTM: "GET", HTU: "https://api.example.com/r", IAT: now.Unix(), ATH: AccessTokenHash("tok")})
		if err != nil {
			t.Fatal(err)
		}
		req := Request{Method: "GET", Path: "/r", Proofs: []string{proof}, AccessToken: "tok", Binding: k.Thumbprint()}
		v, err := NewVerifier(Config{Origin: "https://api.example.com", ReuseWindow: -1, Now: func() time.Time { return now }})
		if err != nil {
			t.Fatal(err)
		}
		if got := testing.AllocsPerRun(200, func() {
			if _, _, _, _, err := v.checkProof(req, now); err != nil {
				t.Fatal(err)
			}
		}); got != tc.full {
			t.Errorf("%s checkProof: %v allocations, want %v", tc.kt, got, tc.full)
		}

		vc, err := NewVerifier(Config{Origin: "https://api.example.com", Now: func() time.Time { return now }})
		if err != nil {
			t.Fatal(err)
		}
		sum := sumProof(proof)
		vc.remember(&sum, now)
		if got := testing.AllocsPerRun(200, func() {
			if _, _, _, cached, err := vc.checkProof(req, now); err != nil || !cached {
				t.Fatal(err)
			}
		}); got != tc.cached {
			t.Errorf("%s checkProof, verdict cached: %v allocations, want %v", tc.kt, got, tc.cached)
		}

		var hb, jb [strictObjectMembers]jsonMember
		h, jwk, alg, _, err := readHeader(proof, false, &hb, &jb)
		if err != nil {
			t.Fatal(err)
		}
		p, _, err := parseCompact(proof, h, jwk, alg)
		if err != nil {
			t.Fatal(err)
		}
		if got := testing.AllocsPerRun(200, func() {
			if err := p.verify(); err != nil {
				t.Fatal(err)
			}
		}); got != tc.check {
			t.Errorf("%s signature check: %v allocations, want %v", tc.kt, got, tc.check)
		}
	}
}

// The thumbprint's allocations: the returned string only, from the bytes the
// verifier holds and from an Ed25519 key; a *ecdsa.PublicKey adds the three
// of ecdsa.PublicKey.Bytes. go-jose's were 19 for P-256 and 10 for Ed25519.
func TestThumbprint_Allocations(t *testing.T) {
	for _, tc := range []struct {
		kt               KeyType
		direct, exported float64
	}{
		{KeyP256, 1, 4},
		{KeyEd25519, 1, 1},
	} {
		k, err := GenerateKey(tc.kt)
		if err != nil {
			t.Fatal(err)
		}
		pub := k.Public()
		var direct func() string
		switch p := pub.(type) {
		case *ecdsa.PublicKey:
			point, err := p.Bytes()
			if err != nil {
				t.Fatal(err)
			}
			direct = func() string { return p256Thumbprint(point) }
		case ed25519.PublicKey:
			direct = func() string { return ed25519Thumbprint(p) }
		}
		want := k.Thumbprint()
		if got := testing.AllocsPerRun(500, func() {
			if direct() != want {
				t.Fatal("thumbprint differs")
			}
		}); got != tc.direct {
			t.Errorf("%s thumbprint from the key bytes: %v allocations, want %v", tc.kt, got, tc.direct)
		}
		if got := testing.AllocsPerRun(500, func() {
			if tp, err := Thumbprint(pub); err != nil || tp != want {
				t.Fatal("thumbprint differs")
			}
		}); got != tc.exported {
			t.Errorf("%s Thumbprint: %v allocations, want %v", tc.kt, got, tc.exported)
		}
	}
}

func TestHTUAndATH_Allocations(t *testing.T) {
	v, err := NewVerifier(Config{Origin: "https://api.example.com", AlsoOrigins: []string{"https://b.example:8443"}})
	if err != nil {
		t.Fatal(err)
	}
	for _, claim := range []string{"https://api.example.com/r", "HTTPS://API.example.com:443/r?x=1", "https://b.example:8443/r"} {
		if got := testing.AllocsPerRun(500, func() {
			if err := v.checkHTU(claim, "/r?q"); err != nil {
				t.Fatal(err)
			}
		}); got != 0 {
			t.Errorf("htu %s: %v allocations, want 0", claim, got)
		}
	}
	ath := AccessTokenHash("tok")
	if got := testing.AllocsPerRun(500, func() {
		if !athMatches(ath, "tok") {
			t.Fatal("refused")
		}
	}); got != 0 {
		t.Errorf("ath: %v allocations, want 0", got)
	}
}
