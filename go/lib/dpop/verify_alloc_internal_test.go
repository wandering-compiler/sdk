//go:build !race

// The race detector changes what escapes and allocates, so allocation counts
// are only measured without it.

package dpop

import (
	"context"
	"crypto/ecdsa"
	"crypto/ed25519"
	"fmt"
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
// Before the claims and the payload moved into the verify-once entry (one
// allocation for the entry, the claims and a payload of up to 512 bytes):
// checkProof 22 for ES256 and 5 for EdDSA, 12 and 5 cached.
//
// Before the device key cache (a proof's jwk parsed, its key built and its
// thumbprint computed once per key, not per proof): checkProof 21 for ES256
// and 4 for EdDSA, 11 and 4 cached — crypto/ecdsa's key parse was 7 of them,
// the P-256 point, the Ed25519 key and the thumbprint string 1 each.
//
// What is left, with the key cached (every proof after a key's first): of
// ES256's 12, crypto/ecdsa's VerifyASN1 is 10; the package's own are the
// header's decode and the entry (claims and payload inside). A key's first
// proof (uncached) costs what every proof cost before, plus the device key
// and, once its signature verified, the cache's copy of the jwk text.
func TestVerifyPath_Allocations(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	for _, tc := range []struct {
		kt                         KeyType
		full, cached, check, unkey float64
	}{
		{KeyP256, 12, 2, 10, 22},
		{KeyEd25519, 2, 2, 0, 5},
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
			if _, _, err := v.checkProof(req, now); err != nil {
				t.Fatal(err)
			}
		}); got != tc.full {
			t.Errorf("%s checkProof: %v allocations, want %v", tc.kt, got, tc.full)
		}
		// With a cache that keeps nothing, every proof builds its key (the
		// insert's text copy is skipped by that cache).
		withKeyCache(0, func() {
			if got := testing.AllocsPerRun(200, func() {
				if _, _, err := v.checkProof(req, now); err != nil {
					t.Fatal(err)
				}
			}); got != tc.unkey {
				t.Errorf("%s checkProof, key not cached: %v allocations, want %v", tc.kt, got, tc.unkey)
			}
		})

		vc, err := NewVerifier(Config{Origin: "https://api.example.com", Now: func() time.Time { return now }})
		if err != nil {
			t.Fatal(err)
		}
		sum := sumProof(proof)
		vc.remember(&sum, now)
		if got := testing.AllocsPerRun(200, func() {
			if _, cached, err := vc.checkProof(req, now); err != nil || !cached {
				t.Fatal(err)
			}
		}); got != tc.cached {
			t.Errorf("%s checkProof, verdict cached: %v allocations, want %v", tc.kt, got, tc.cached)
		}

		var hb, jb [strictObjectMembers]jsonMember
		h, jwk, _, key, alg, _, err := readHeader(proof, false, &hb, &jb)
		if err != nil {
			t.Fatal(err)
		}
		p, _, err := parseCompact(proof, h, jwk, key, alg, nil)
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

// The expiry heaps allocate nothing per push or pop beyond the slice's own
// growth (container/heap boxed each pushed and popped item): a memory
// store and the reuse cache in a steady state, entries expiring as fast as
// they arrive, take no allocation per call.
func TestExpiryHeaps_Allocations(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	s := NewMemoryJTIStore(1 << 20)
	keys := make([]JTIKey, 4000)
	for i := range keys {
		keys[i] = JTIKey{Thumb: "tp", JTI: fmt.Sprint("k", i)}
	}
	i := 0
	record := func() {
		i++
		if _, _, err := s.Record(context.Background(), keys[i%len(keys)], JTIRecord{Thumbprint: "tp", FirstSeen: now.Add(time.Duration(i) * time.Millisecond)}, 500*time.Millisecond); err != nil {
			t.Fatal(err)
		}
	}
	for range 2000 {
		record() // past the first expiries: the map and the heap at size
	}
	if got := testing.AllocsPerRun(3000, record); got != 0 {
		t.Errorf("memory store Record: %v allocations, want 0", got)
	}

	v, err := NewVerifier(Config{Origin: "https://api.example.com", ReuseWindow: 500 * time.Millisecond, Now: func() time.Time { return now }})
	if err != nil {
		t.Fatal(err)
	}
	sums := make([]proofSum, 4000)
	for i := range sums {
		sums[i][0], sums[i][1] = byte(i), byte(i>>8)
	}
	j := 0
	remember := func() {
		j++
		v.remember(&sums[j%len(sums)], now.Add(time.Duration(j)*time.Millisecond))
	}
	for range 2000 {
		remember()
	}
	if got := testing.AllocsPerRun(3000, remember); got != 0 {
		t.Errorf("reuse cache remember: %v allocations, want 0", got)
	}
}

// allocFreeStore records everything and allocates nothing, so the
// allocations counted are the verifier's own.
type allocFreeStore struct{}

func (allocFreeStore) Record(_ context.Context, _ JTIKey, rec JTIRecord, _ time.Duration) (JTIRecord, bool, error) {
	return rec, true, nil
}

// The verify path around the jti record, pinned: the second pass of a
// request on a verify-once context (the gate after the edge's possession
// check) takes no allocation. Before the record and its key were typed
// (JTIRecord.ProofSum, JTIKey) it took one, the proof hash's hex, and the
// first pass two more, the hex and the joined key; before the entry kept the
// key, each pass built it again. A pass without the slot (Ed25519, signature
// verdict not cached, no reuse, the key cached) takes 2: 7 with the hex and
// the joined key, 5 with the payload and the claims allocated apart from the
// entry, 4 with the Ed25519 key and the thumbprint built per proof. The
// first pass on a new verify-once context takes 4, of which the context and
// its slot are 2 (10 before the typed record, 8 before the one entry: the
// payload, the claims and the entry were three, 6 before the key cache).
func TestVerifyRecordPath_Allocations(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	k, err := GenerateKey(KeyEd25519)
	if err != nil {
		t.Fatal(err)
	}
	proof, err := SignClaims(k, Claims{JTI: "j", HTM: "GET", HTU: "https://api.example.com/r", IAT: now.Unix(), ATH: AccessTokenHash("tok")})
	if err != nil {
		t.Fatal(err)
	}
	req := Request{Method: "GET", Path: "/r", Proofs: []string{proof}, AccessToken: "tok", Binding: k.Thumbprint()}
	v, err := NewVerifier(Config{Origin: "https://api.example.com", ReuseWindow: -1, JTIs: allocFreeStore{}, MintJTIs: NewMemoryJTIStore(0), Now: func() time.Time { return now }})
	if err != nil {
		t.Fatal(err)
	}
	ctx := WithVerifyOnce(context.Background())
	if _, err := v.Verify(ctx, req); err != nil {
		t.Fatal(err)
	}
	if got := testing.AllocsPerRun(300, func() {
		if _, err := v.Verify(ctx, req); err != nil {
			t.Fatal(err)
		}
	}); got != 0 {
		t.Errorf("second pass on a verify-once context: %v allocations, want 0", got)
	}
	if got := testing.AllocsPerRun(300, func() {
		if _, err := v.Verify(context.Background(), req); err != nil {
			t.Fatal(err)
		}
	}); got != 2 {
		t.Errorf("a pass without the slot: %v allocations, want 2", got)
	}
	if got := testing.AllocsPerRun(300, func() {
		if _, err := v.Verify(WithVerifyOnce(context.Background()), req); err != nil {
			t.Fatal(err)
		}
	}); got != 4 {
		t.Errorf("a first pass on a new verify-once context: %v allocations, want 4", got)
	}
}
