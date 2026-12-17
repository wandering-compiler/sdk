package dpop

import (
	"crypto"
	"crypto/ed25519"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	jose "github.com/go-jose/go-jose/v4"
)

// jwkVariants writes one key's jwk in many texts: every member order,
// spacing, escaped names and values, and optional members a client adds.
func jwkVariants(members [][2]string) []string {
	var out []string
	perm := func(f func([][2]string)) {
		var rec func(int)
		ms := append([][2]string(nil), members...)
		rec = func(i int) {
			if i == len(ms) {
				f(ms)
				return
			}
			for j := i; j < len(ms); j++ {
				ms[i], ms[j] = ms[j], ms[i]
				rec(i + 1)
				ms[i], ms[j] = ms[j], ms[i]
			}
		}
		rec(0)
	}
	join := func(ms [][2]string, sep, colon string) string {
		parts := make([]string, len(ms))
		for i, m := range ms {
			parts[i] = `"` + m[0] + `"` + colon + `"` + m[1] + `"`
		}
		return "{" + strings.Join(parts, sep) + "}"
	}
	perm(func(ms [][2]string) {
		out = append(out, join(ms, ",", ":"), join(ms, " , ", " : "))
	})
	// Escapes: a member name, kty, crv and the first character of each
	// coordinate written as \u escapes decode to the same key.
	esc := func(s string) string { return fmt.Sprintf(`\u%04x`, s[0]) + s[1:] }
	escaped := make([][2]string, len(members))
	for i, m := range members {
		escaped[i] = [2]string{esc(m[0]), esc(m[1])}
	}
	out = append(out, join(escaped, ",", ":"))
	// Optional members.
	out = append(out, strings.TrimSuffix(join(members, ",", ":"), "}")+`,"kid":"device-1","use":"sig","ext":true,"key_ops":["verify"]}`)
	return out
}

// For every text of a jwk the verifier accepts, the header's own
// thumbprint (headerThumbprint, the binding of Request.BindingFromProof)
// is the thumbprint of the key the signature is checked with
// (thumbprintOf of the canonical jwk, via the device key) and the RFC 7638
// thumbprint go-jose computes: the device key's one thumbprint serves both
// without changing any token's binding. Checked on the cache's miss and hit
// alike, through checkProof.
func TestDeviceKey_HeaderThumbprintIsTheKeyThumbprint(t *testing.T) {
	k := newTestKeys(t)
	x, y := ecCoords(&k.p256.PublicKey)
	edPub := k.ed.Public().(ed25519.PublicKey)
	for _, tc := range []struct {
		alg     string
		ed      bool
		members [][2]string
		want    string
	}{
		{"ES256", false, [][2]string{{"kty", "EC"}, {"crv", "P-256"}, {"x", b64s(x)}, {"y", b64s(y)}}, mustThumb(t, &k.p256.PublicKey)},
		{"EdDSA", true, [][2]string{{"kty", "OKP"}, {"crv", "Ed25519"}, {"x", b64s(edPub)}}, mustThumb(t, edPub)},
	} {
		withKeyCache(deviceKeyCacheEntries, func() {
			variants := jwkVariants(tc.members)
			for _, jwk := range variants {
				header := hdr(tc.alg, jwk, "")
				raw := []byte(header)
				h, err := strictObject(raw, nil)
				if err != nil {
					t.Fatalf("%s: %v", header, err)
				}
				rawJWK, _ := h.get("jwk")
				jo, err := strictObject([]byte(rawJWK), nil)
				if err != nil {
					t.Fatalf("%s: %v", header, err)
				}
				pk, err := jwkKey(jo)
				if err != nil {
					t.Fatalf("%s: %v", header, err)
				}
				dk := newDeviceKey(pk)
				if ht := headerThumbprint(h, jo, raw); ht != dk.thumb || dk.thumb != tc.want {
					t.Fatalf("%s: headerThumbprint %q, device key %q, go-jose %q", header, ht, dk.thumb, tc.want)
				}
				proof := k.compact(header, testPayload, tc.ed)
				for pass, cached := range []bool{false, true} {
					if got := deviceKeys.get([]byte(rawJWK)) != nil; got != cached {
						t.Fatalf("%s pass %d: cached %v, want %v", header, pass, got, cached)
					}
					e := verifyFromProof(t, proof)
					if e.thumb != tc.want || e.claims.headerThumb != tc.want {
						t.Fatalf("%s pass %d: thumb %q, header thumb %q, want %q", header, pass, e.thumb, e.claims.headerThumb, tc.want)
					}
					if _, tp, err := checkHeaderThumb(proof, true); err != nil || tp != tc.want {
						t.Fatalf("%s pass %d: checkHeaderThumb %q %v", header, pass, tp, err)
					}
				}
			}
			// The same key in different texts: one entry per text.
			if n := deviceKeys.len(); n != len(variants) {
				t.Fatalf("%d entries for %d texts of one key", n, len(variants))
			}
		})
	}
}

func mustThumb(t *testing.T, pub any) string {
	t.Helper()
	tp, err := (&jose.JSONWebKey{Key: pub}).Thumbprint(crypto.SHA256)
	if err != nil {
		t.Fatal(err)
	}
	return b64s(tp)
}

// verifyFromProof runs checkProof on proof as an edge without a binding of
// its own would (Request.BindingFromProof).
func verifyFromProof(t *testing.T, proof string) *onceEntry {
	t.Helper()
	now := time.Unix(1_800_000_000, 0)
	v, err := NewVerifier(Config{Origin: "https://api.example.com", Now: func() time.Time { return now }})
	if err != nil {
		t.Fatal(err)
	}
	e, _, err := v.checkProof(Request{Method: "GET", Path: "/r", Proofs: []string{proof}, BindingFromProof: true}, now)
	if err != nil {
		t.Fatalf("%v\nproof %q", err, proof)
	}
	return e
}

// A header that also names a jwk in another letter case keeps its legacy
// thumbprint (what generated code computed with encoding/json) when its key
// comes from the cache, as when it is built.
func TestDeviceKey_LegacyHeaderOnAHit(t *testing.T) {
	k := newTestKeys(t)
	header := hdr("ES256", k.p256JWK(), `,"JWK":{"kty":"OKP","crv":"Ed25519","x":"`+b64s(k.ed.Public().(ed25519.PublicKey))+`"}`)
	proof := k.compact(header, testPayload, false)
	want := legacyHeaderThumbprint([]byte(header))
	withKeyCache(deviceKeyCacheEntries, func() {
		for pass := range 2 {
			e := verifyFromProof(t, proof)
			if e.claims.headerThumb != want {
				t.Fatalf("pass %d: header thumb %q, want the legacy %q", pass, e.claims.headerThumb, want)
			}
		}
		if deviceKeys.len() != 1 {
			t.Fatalf("%d entries", deviceKeys.len())
		}
	})
}

// Only a key whose jwk passed every check, and whose proof's signature
// verified, is cached: a refused jwk, a key that does not fit alg, a proof
// whose signature fails, and a jwk text past deviceKeyMaxJWK never are.
func TestKeyCache_OnlyVerifiedKeys(t *testing.T) {
	k := newTestKeys(t)
	x, y := ecCoords(&k.p256.PublicKey)
	now := time.Unix(1_800_000_000, 0)
	check := func(proof string) error {
		v, err := NewVerifier(Config{Origin: "https://api.example.com", Now: func() time.Time { return now }})
		if err != nil {
			t.Fatal(err)
		}
		_, _, err = v.checkProof(Request{Method: "GET", Path: "/r", Proofs: []string{proof}}, now)
		return err
	}
	good := k.compact(hdr("ES256", k.p256JWK(), ""), testPayload, false)
	badSig := good[:strings.LastIndexByte(good, '.')+1] + b64s(make([]byte, 64))
	offCurve := `{"kty":"EC","crv":"P-256","x":"` + b64s(x) + `","y":"` + b64s(x) + `"}`
	nonCanonical := `{"kty":"EC","crv":"P-256","x":"` + b64s(x)[:42] + `B","y":"` + b64s(y) + `"}`
	withKeyCache(deviceKeyCacheEntries, func() {
		for _, tc := range []struct {
			name  string
			proof string
			want  error
		}{
			{"bad signature", badSig, ErrBadSignature},
			{"private member", k.compact(hdr("ES256", strings.TrimSuffix(k.p256JWK(), "}")+`,"d":"AAAA"}`, ""), testPayload, false), ErrBadKey},
			{"off the curve", k.compact(hdr("ES256", offCurve, ""), testPayload, false), ErrMalformed},
			{"non-canonical coordinate", k.compact(hdr("ES256", nonCanonical, ""), testPayload, false), ErrMalformed},
			{"key does not fit alg", k.compact(hdr("EdDSA", k.p256JWK(), ""), testPayload, true), ErrBadKey},
			{"wrong curve", k.compact(hdr("ES256", strings.Replace(k.p256JWK(), "P-256", "P-384", 1), ""), testPayload, false), ErrMalformed},
		} {
			if err := check(tc.proof); !errors.Is(err, tc.want) {
				t.Fatalf("%s: %v, want %v", tc.name, err, tc.want)
			}
			if n := deviceKeys.len(); n != 0 {
				t.Fatalf("%s: %d keys cached", tc.name, n)
			}
		}
		long := strings.TrimSuffix(k.p256JWK(), "}") + `,"kid":"` + strings.Repeat("k", deviceKeyMaxJWK) + `"}`
		if err := check(k.compact(hdr("ES256", long, ""), testPayload, false)); err != nil {
			t.Fatal(err)
		}
		if n := deviceKeys.len(); n != 0 {
			t.Fatalf("a jwk of %d bytes was cached", len(long))
		}
		if err := check(good); err != nil {
			t.Fatal(err)
		}
		if n := deviceKeys.len(); n != 1 {
			t.Fatalf("the verified key: %d keys cached", n)
		}
		// A cached key's proof with a bad signature is still refused: the
		// key is cached, never a verdict.
		if err := check(badSig); !errors.Is(err, ErrBadSignature) {
			t.Fatalf("bad signature under a cached key: %v", err)
		}
	})
}

// A flood of distinct keys never grows the cache past its entries, and a
// key in use survives it: a new entry starts unmarked, so the flood evicts
// its own kind first.
func TestKeyCache_BoundedAndKeepsTheKeysInUse(t *testing.T) {
	c := newKeyCache(64)
	hot := []byte(`{"hot":1}`)
	hk := &deviceKey{kind: keyEd25519, thumb: "hot"}
	c.put(hot, hk)
	for i := range 10_000 {
		c.put(fmt.Appendf(nil, `{"n":%d}`, i), &deviceKey{kind: keyEd25519, thumb: fmt.Sprint(i)})
		if c.len() > 64 || len(c.slots) != 64 {
			t.Fatalf("after %d keys: %d entries, %d slots", i+1, c.len(), len(c.slots))
		}
		if c.get(hot) != hk {
			t.Fatalf("after %d keys the key in use was evicted", i+1)
		}
	}
	// A text already cached keeps its entry; nil and long texts are not
	// cached.
	c.put(hot, &deviceKey{kind: keyEd25519, thumb: "other"})
	c.put([]byte(`{"nil":1}`), nil)
	c.put([]byte(strings.Repeat("x", deviceKeyMaxJWK+1)), hk)
	if c.get(hot) != hk || c.get([]byte(`{"nil":1}`)) != nil || c.get([]byte(strings.Repeat("x", deviceKeyMaxJWK+1))) != nil {
		t.Fatal("put replaced an entry or cached what it must not")
	}
	// Index and slots agree.
	for text, i := range c.index {
		if c.slots[i].text != text {
			t.Fatalf("index %q → slot %d holding %q", text, i, c.slots[i].text)
		}
	}
	// A zero-entry cache keeps nothing.
	z := newKeyCache(0)
	z.put(hot, hk)
	if z.get(hot) != nil || z.len() != 0 {
		t.Fatal("a zero-entry cache kept a key")
	}
}

// Concurrent lookups and inserts (run with -race).
func TestKeyCache_Concurrent(t *testing.T) {
	c := newKeyCache(16)
	var wg sync.WaitGroup
	for g := range 8 {
		wg.Go(func() {
			for i := range 2000 {
				text := fmt.Appendf(nil, `{"g":%d,"i":%d}`, g, i%40)
				if k := c.get(text); k != nil && k.thumb != string(text) {
					t.Errorf("text %s → key of %s", text, k.thumb)
					return
				}
				c.put(text, &deviceKey{kind: keyEd25519, thumb: string(text)})
			}
		})
	}
	wg.Wait()
	if c.len() > 16 {
		t.Fatalf("%d entries", c.len())
	}
}
