package dpop

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
	"unsafe"

	jose "github.com/go-jose/go-jose/v4"
	"github.com/go-jose/go-jose/v4/cryptosigner"
)

// signPayload signs payload, as it is, into a proof carrying k's jwk.
func signPayload(t *testing.T, k Signer, payload string) string {
	t.Helper()
	opts := (&jose.SignerOptions{EmbedJWK: true}).WithType(ProofType)
	s, err := jose.NewSigner(jose.SigningKey{Algorithm: jose.ES256, Key: cryptosigner.Opaque(k)}, opts)
	if err != nil {
		t.Fatal(err)
	}
	jws, err := s.Sign([]byte(payload))
	if err != nil {
		t.Fatal(err)
	}
	out, err := jws.CompactSerialize()
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// inside reports whether s's bytes lie within b.
func inside(s string, b []byte) bool {
	p := uintptr(unsafe.Pointer(unsafe.StringData(s)))
	base := uintptr(unsafe.Pointer(unsafe.SliceData(b)))
	return p >= base && p+uintptr(len(s)) <= base+uintptr(len(b))
}

// The verify-once entry holds the claims and, while it fits, the payload
// they point into: a payload of up to claimsPayloadBytes is decoded into the
// entry's own array, a larger one onto the heap — whole, never cut — and
// both verify the same. The kept claims are those of the proof, in both
// cases, and a second pass reads them.
func TestOnceEntry_PayloadInTheEntryOrOnTheHeap(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	k, err := GenerateKey(KeyP256)
	if err != nil {
		t.Fatal(err)
	}
	const head = `{"jti":"jti-1","htm":"GET","htu":"https://api.example.com/r","iat":1800000000,"pad":"`
	const tail = `"}`
	fixed := len(head) + len(tail)
	for _, n := range []int{fixed, claimsPayloadBytes - 1, claimsPayloadBytes, claimsPayloadBytes + 1, 3000} {
		payload := head + strings.Repeat("p", n-fixed) + tail
		if len(payload) != n {
			t.Fatalf("payload of %d bytes, want %d", len(payload), n)
		}
		proof := signPayload(t, k, payload)
		v, err := NewVerifier(Config{Origin: "https://api.example.com", Now: func() time.Time { return now }})
		if err != nil {
			t.Fatal(err)
		}
		ctx := WithVerifyOnce(context.Background())
		req := Request{Method: "GET", Path: "/r", Proofs: []string{proof}}
		if _, err := v.Verify(ctx, req); err != nil {
			t.Fatalf("payload of %d bytes: %v", n, err)
		}
		e := onceSlotFrom(ctx).Load().(*onceEntry)
		if *e.claims.JTI != "jti-1" || *e.claims.HTU != "https://api.example.com/r" || *e.claims.IAT != 1_800_000_000 {
			t.Fatalf("payload of %d bytes: kept claims %q %q %d", n, *e.claims.JTI, *e.claims.HTU, *e.claims.IAT)
		}
		if got, want := inside(*e.claims.JTI, e.claims.payload[:]), n <= claimsPayloadBytes; got != want {
			t.Fatalf("payload of %d bytes: claims in the entry's own array %v, want %v", n, got, want)
		}
		if n <= claimsPayloadBytes && string(e.claims.payload[:n]) != payload {
			t.Fatalf("payload of %d bytes: the entry's array holds %q", n, e.claims.payload[:n])
		}
		// The second pass reads the entry and records the jti once more:
		// with the jti already recorded by the first, inside the reuse
		// window, it is the same proof presented again.
		calls := 0
		fullCheckHook = func() { calls++ }
		if _, err := v.Verify(ctx, req); err != nil || calls != 0 {
			fullCheckHook = nil
			t.Fatalf("payload of %d bytes: second pass %v, %d full checks", n, err, calls)
		}
		fullCheckHook = nil
	}
}

// decodePayload never lets an append to its result reach the rest of the
// entry's array, and decodes a payload that does not fit whole.
func TestDecodePayload_CappedAndWhole(t *testing.T) {
	var buf [claimsPayloadBytes]byte
	for i := range buf {
		buf[i] = 'x'
	}
	got := decodePayload("YWJj", &buf) // "abc"
	if string(got) != "abc" || cap(got) != 3 || !inside(unsafe.String(unsafe.SliceData(got), len(got)), buf[:]) {
		t.Fatalf("decoded %q, cap %d", got, cap(got))
	}
	_ = append(got, 'Z')
	if buf[3] != 'x' {
		t.Fatal("an append to the payload wrote into the entry's array")
	}
	long := strings.Repeat("QUJD", claimsPayloadBytes) // 3 * 512 bytes
	if got := decodePayload(long, &buf); len(got) != 3*claimsPayloadBytes || inside(unsafe.String(unsafe.SliceData(got), len(got)), buf[:]) {
		t.Fatalf("a payload past the array: %d bytes, inside %v", len(got), inside(unsafe.String(unsafe.SliceData(got), len(got)), buf[:]))
	}
	if got := decodePayload("YWJj", nil); string(got) != "abc" {
		t.Fatalf("without a buffer: %q", got)
	}
}

// A refused verification stores no entry, and an entry already in the slot
// stays as it was: the refused proof's entry is dropped.
func TestOnceEntry_RefusalStoresNothing(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	k, err := GenerateKey(KeyP256)
	if err != nil {
		t.Fatal(err)
	}
	v, err := NewVerifier(Config{Origin: "https://api.example.com", Now: func() time.Time { return now }})
	if err != nil {
		t.Fatal(err)
	}
	ctx := WithVerifyOnce(context.Background())
	good, _ := SignClaims(k, Claims{JTI: "a", HTM: "GET", HTU: "https://api.example.com/r", IAT: now.Unix()})
	if _, err := v.Verify(ctx, Request{Method: "GET", Path: "/r", Proofs: []string{good}}); err != nil {
		t.Fatal(err)
	}
	kept := onceSlotFrom(ctx).Load().(*onceEntry)
	bad, _ := SignClaims(k, Claims{JTI: "b", HTM: "POST", HTU: "https://api.example.com/r", IAT: now.Unix()})
	if _, err := v.Verify(ctx, Request{Method: "GET", Path: "/r", Proofs: []string{bad}}); !errors.Is(err, ErrHTMMismatch) {
		t.Fatalf("htm mismatch: %v", err)
	}
	if e := onceSlotFrom(ctx).Load().(*onceEntry); e != kept || *e.claims.JTI != "a" {
		t.Fatalf("the slot changed after a refusal: jti %q", *e.claims.JTI)
	}
}
