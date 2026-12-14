package dpop

import (
	"crypto"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"encoding/base64"
	"errors"
	"math/big"
	"testing"
	"time"
)

// The direct RFC 7638 thumbprints (thumbprint.go) against go-jose's
// (joseThumbprint), which Thumbprint used for every key before.

func mustB64(t testing.TB, s string) []byte {
	t.Helper()
	b, err := base64.RawURLEncoding.DecodeString(s)
	if err != nil {
		t.Fatalf("decode %q: %v", s, err)
	}
	return b
}

// sameThumbprint fails unless Thumbprint and go-jose agree on pub: the same
// thumbprint, or both a refusal of the same class.
func sameThumbprint(t testing.TB, what string, pub crypto.PublicKey) string {
	t.Helper()
	got, err := Thumbprint(pub)
	want, wantErr := joseThumbprint(pub)
	if got != want || (err == nil) != (wantErr == nil) || errors.Is(err, ErrUnsupportedKey) != errors.Is(wantErr, ErrUnsupportedKey) {
		t.Fatalf("%s: Thumbprint = %q, %v; go-jose %q, %v", what, got, err, want, wantErr)
	}
	return got
}

func TestThumbprint_MatchesGoJose(t *testing.T) {
	n := 3000
	if testing.Short() {
		n = 300
	}
	now := time.Unix(1_800_000_000, 0)
	for i := range n {
		ek, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		tp := sameThumbprint(t, "P-256", &ek.PublicKey)
		point, err := ek.PublicKey.Bytes()
		if err != nil {
			t.Fatal(err)
		}
		if got := p256Thumbprint(point); got != tp {
			t.Fatalf("p256Thumbprint = %s, want %s", got, tp)
		}

		epub, _, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		if got := ed25519Thumbprint(epub); got != sameThumbprint(t, "Ed25519", epub) {
			t.Fatalf("ed25519Thumbprint = %s", got)
		}

		// The verify path's thumbprint, from the jwk's bytes, every tenth key.
		if i%10 != 0 {
			continue
		}
		_, epriv, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		for _, priv := range []crypto.Signer{ek, epriv} {
			k, err := NewKey(priv)
			if err != nil {
				t.Fatal(err)
			}
			proof, err := SignClaims(k, Claims{JTI: "j", HTM: "GET", HTU: "https://api.example.com/r", IAT: now.Unix()})
			if err != nil {
				t.Fatal(err)
			}
			got, _, err := ownCheck(proof)
			if err != nil {
				t.Fatal(err)
			}
			want, _, err := oracleCheck(proof)
			if err != nil {
				t.Fatal(err)
			}
			if got != want || got != k.Thumbprint() {
				t.Fatalf("proof thumbprint %s, go-jose %s, key %s", got, want, k.Thumbprint())
			}
		}
	}
}

// Published vectors: RFC 7638 §3.1 (RSA, so go-jose's path), the P-256 key
// of RFC 9449 §6.1 and the Ed25519 key of RFC 8037 Appendix A.3.
func TestThumbprint_KnownVectors(t *testing.T) {
	rsaKey := &rsa.PublicKey{N: new(big.Int).SetBytes(mustB64(t, "0vx7agoebGcQSuuPiLJXZptN9nndrQmbXEps2aiAFbWhM78LhWx4cbbfAAt"+
		"VT86zwu1RK7aPFFxuhDR1L6tSoc_BJECPebWKRXjBZCiFV4n3oknjhMstn6"+
		"4tZ_2W-5JsGY4Hc5n9yBXArwl93lqt7_RN5w6Cf0h4QyQ5v-65YGjQR0_FD"+
		"W2QvzqY368QQMicAtaSqzs8KJZgnYb9c7d0zgdAZHzu6qMQvRL5hajrn1n9"+
		"1CbOpbISD08qNLyrdkt-bFTWhAI4vMQFh6WeZu0fM4lFd2NcRwr3XPksINH"+
		"aQ-G_xBniIqbw0Ls1jF44-csFCur-kEgU8awapJzKnqDKgw")), E: 65537}
	point := append([]byte{4}, mustB64(t, "l8tFrhx-34tV3hRICRDY9zCkDlpBhF42UQUfWVAWBFs")...)
	point = append(point, mustB64(t, "9VE4jf_Ok_o64zbTTlcuNJajHmt6v9TDVrU0CdvGRDA")...)
	p256, err := ecdsa.ParseUncompressedPublicKey(elliptic.P256(), point)
	if err != nil {
		t.Fatal(err)
	}
	ed := ed25519.PublicKey(mustB64(t, "11qYAYKxCrfVS_7TyWQHOg7hcvPapiMlrwIaaPcHURo"))
	for _, tc := range []struct {
		name string
		pub  crypto.PublicKey
		want string
	}{
		{"RFC 7638 RSA", rsaKey, "NzbLsXh8uDCcd-6MNwXF4W_7noWXFZAfHkxZsRGC9Xs"},
		{"RFC 9449 P-256", p256, "0ZcOCORZNYy-DWpqq30jZyJGHTN0d2HglBV3uiguA4I"},
		{"RFC 8037 Ed25519", ed, "kPrK_qmxVWaYVA9wwBF6Iuo3vVzz7TxHCTwXBygrS4k"},
	} {
		if got := sameThumbprint(t, tc.name, tc.pub); got != tc.want {
			t.Errorf("%s: thumbprint %s, want %s", tc.name, got, tc.want)
		}
	}
	if got := p256Thumbprint(point); got != "0ZcOCORZNYy-DWpqq30jZyJGHTN0d2HglBV3uiguA4I" {
		t.Errorf("p256Thumbprint: %s", got)
	}
	if got := ed25519Thumbprint(ed); got != "kPrK_qmxVWaYVA9wwBF6Iuo3vVzz7TxHCTwXBygrS4k" {
		t.Errorf("ed25519Thumbprint: %s", got)
	}
}

// The keys the direct path leaves to go-jose get go-jose's answer: a P-256
// point off the curve (go-jose hashes its coordinates anyway), coordinates
// out of range, a low-order or short Ed25519 key, other curves, a missing
// coordinate.
func TestThumbprint_FallbackUnchanged(t *testing.T) {
	p384, err := ecdsa.GenerateKey(elliptic.P384(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	big1, big2 := big.NewInt(1), big.NewInt(2)
	tooBig := new(big.Int).Lsh(big1, 300)
	weak := make(ed25519.PublicKey, ed25519.PublicKeySize)
	weak[0] = 1
	for _, tc := range []struct {
		name string
		pub  crypto.PublicKey
	}{
		{"P-256 off the curve", rawECKey(elliptic.P256(), big1, big2)},
		{"P-256 at zero", rawECKey(elliptic.P256(), new(big.Int), new(big.Int))},
		{"P-256 too large", rawECKey(elliptic.P256(), tooBig, big2)},
		{"P-256 negative", rawECKey(elliptic.P256(), big.NewInt(-1), big2)},
		{"P-256 no y", rawECKey(elliptic.P256(), big1, nil)},
		{"no curve", rawECKey(nil, big1, big2)},
		{"P-384", &p384.PublicKey},
		{"Ed25519 low-order", weak},
		{"Ed25519 short", weak[:31]},
		{"Ed25519 private", ed25519.PrivateKey(make([]byte, ed25519.PrivateKeySize))},
		{"nil", nil},
	} {
		sameThumbprint(t, tc.name, tc.pub)
	}
}

// rawECKey is a key with the coordinates given, valid or not.
func rawECKey(curve elliptic.Curve, x, y *big.Int) *ecdsa.PublicKey {
	return &ecdsa.PublicKey{Curve: curve, X: x, Y: y} //nolint:staticcheck // SA1019: the raw coordinates are what is under test
}

// FuzzThumbprint: on any P-256 point given by its coordinates (on the curve
// when derived from a scalar, mostly off it when taken raw) and any Ed25519
// key bytes, Thumbprint agrees with go-jose.
func FuzzThumbprint(f *testing.F) {
	f.Add(make([]byte, 32), make([]byte, 32), make([]byte, 32))
	f.Add(mustB64(f, "l8tFrhx-34tV3hRICRDY9zCkDlpBhF42UQUfWVAWBFs"), mustB64(f, "9VE4jf_Ok_o64zbTTlcuNJajHmt6v9TDVrU0CdvGRDA"), mustB64(f, "11qYAYKxCrfVS_7TyWQHOg7hcvPapiMlrwIaaPcHURo"))
	f.Add([]byte{1}, []byte{2}, []byte{1})
	f.Fuzz(func(t *testing.T, x, y, ed []byte) {
		sameThumbprint(t, "raw P-256", rawECKey(elliptic.P256(), new(big.Int).SetBytes(x), new(big.Int).SetBytes(y)))
		if priv, err := ecdsa.ParseRawPrivateKey(elliptic.P256(), x); err == nil {
			sameThumbprint(t, "P-256", &priv.PublicKey)
		}
		sameThumbprint(t, "Ed25519 bytes", ed25519.PublicKey(ed))
		if len(ed) == ed25519.SeedSize {
			sameThumbprint(t, "Ed25519", ed25519.NewKeyFromSeed(ed).Public())
		}
	})
}
