//go:build !race

// The race detector changes what escapes and allocates, so allocation counts
// are only measured without it.

package dpop

import (
	"testing"
	"time"
)

const (
	allocHeader = `{"typ":"dpop+jwt","alg":"ES256","jwk":{"kty":"EC","crv":"P-256","x":"l8tFrhx-34tV3hRICRDY9zCkDlpBhF42UQUfWVAWBFs","y":"9VE4jf_Ok_o64zbTTlcuNJajHmt6v9TDVrU0CdvGRDA"}}`
	allocJWK    = `{"kty":"EC","crv":"P-256","x":"l8tFrhx-34tV3hRICRDY9zCkDlpBhF42UQUfWVAWBFs","y":"9VE4jf_Ok_o64zbTTlcuNJajHmt6v9TDVrU0CdvGRDA"}`
	allocClaims = `{"jti":"abcdefghijklmnop","htm":"GET","htu":"https://api.example.com/r","iat":1800000000,"nonce":"nnnnnnnnnnnnnnnnnnnnnnnnnnnnn","ath":"fUHyO2r2Z3DZ53EsNrWBb0xWXoaNy59IiKCAqksmQEo"}`
)

// The counts per call, pinned. Before the view (sdk ab8fed2c): strictObject
// 4 for the header and the jwk, 5 for the claims (the input's copy, then
// the members slice growing); checkHeaderThumb 10, 12 with the thumbprint;
// the proof's hash and its cache lookup 3.
func TestStrictView_Allocations(t *testing.T) {
	for _, tc := range []struct {
		name string
		in   string
		want float64
	}{
		{"header", allocHeader, 0},
		{"jwk", allocJWK, 0},
		{"claims", allocClaims, 0},
		// Past the backing array, the members slice grows once onto the heap.
		{"nine members", membersObject(9, func(int) string { return "1" }), 1},
	} {
		raw := []byte(tc.in)
		got := testing.AllocsPerRun(500, func() {
			var b [strictObjectMembers]jsonMember
			if _, err := strictObject(raw, &b); err != nil {
				t.Fatal(err)
			}
		})
		if got != tc.want {
			t.Errorf("strictObject %s: %v allocations, want %v", tc.name, got, tc.want)
		}
	}

	proof := encProof(allocHeader)
	// The header's decode is the one allocation; the thumbprint's string the
	// second.
	if got := testing.AllocsPerRun(500, func() { _, _, _ = checkHeaderThumb(proof, false) }); got != 1 {
		t.Errorf("checkHeaderThumb: %v allocations, want 1", got)
	}
	if got := testing.AllocsPerRun(500, func() { _, _, _ = checkHeaderThumb(proof, true) }); got != 2 {
		t.Errorf("checkHeaderThumb with the thumbprint: %v allocations, want 2", got)
	}

	v := &Verifier{reuse: 10 * time.Second, cacheMax: 100, cache: map[proofSum]time.Time{}}
	now := time.Unix(1_000, 0)
	seen := sumProof(proof)
	v.remember(&seen, now)
	if got := testing.AllocsPerRun(500, func() {
		sum := sumProof(proof)
		if !v.cached(&sum, now) {
			t.Fatal("not cached")
		}
	}); got != 0 {
		t.Errorf("the proof's hash and its cache lookup: %v allocations, want 0", got)
	}
	// The record's sum and key are typed: neither the hex of the sum (1
	// allocation before) nor the joined key (1) is built, and a store hashes
	// the key from the stack.
	key := JTIKey{Thumb: "l8tFrhx-34tV3hRICRDY9zCkDlpBhF42UQUfWVAWBFs", JTI: "abcdefghijklmnop"}
	if got := testing.AllocsPerRun(500, func() { _ = key.Sum() }); got != 0 {
		t.Errorf("the jti key's hash: %v allocations, want 0", got)
	}
}
