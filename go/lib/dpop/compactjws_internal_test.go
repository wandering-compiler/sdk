package dpop

import (
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/hmac"
	"crypto/mldsa"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/asn1"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	mrand "math/rand/v2"
	"strings"
	"testing"

	jose "github.com/go-jose/go-jose/v4"
)

// The differential tests: the verifier's own compact-JWS reading
// (readHeader, parseCompact, verify) against go-jose, the code it replaced,
// kept here as the oracle. For every input both must agree on accept versus
// refuse and on the refusal's class, except for the inputs this verifier
// refuses on purpose (stricterInput): those go-jose may accept, and this
// verifier must refuse. It must never accept what go-jose refuses.

// oracleCheck is checkProof's steps 1 and 2 as they were before (sdk
// 5ad5fd7e): the header check, then go-jose's ParseSignedCompact and Verify.
func oracleCheck(proof string) (thumb string, payload []byte, err error) {
	alg, _, err := checkHeaderThumb(proof, false)
	if err != nil {
		return "", nil, err
	}
	jws, err := jose.ParseSignedCompact(proof, AllowedAlgs)
	if err != nil {
		var unexpected *jose.ErrUnexpectedSignatureAlgorithm
		if errors.As(err, &unexpected) {
			return "", nil, fmt.Errorf("%w: %w", ErrBadAlg, err)
		}
		return "", nil, fmt.Errorf("%w: %w", ErrMalformed, err)
	}
	if len(jws.Signatures) != 1 {
		return "", nil, fmt.Errorf("%w: want one signature", ErrMalformed)
	}
	jwk := jws.Signatures[0].Header.JSONWebKey
	if jwk == nil {
		return "", nil, fmt.Errorf("%w: no jwk", ErrBadKey)
	}
	if !oracleKeyFitsAlg(jwk.Key, alg) {
		return "", nil, fmt.Errorf("%w: %T does not fit %s", ErrBadKey, jwk.Key, alg)
	}
	thumb, err = joseThumbprint(jwk.Key)
	if err != nil {
		return "", nil, fmt.Errorf("%w: %w", ErrBadKey, err)
	}
	payload, err = jws.Verify(jwk)
	if err != nil {
		return "", nil, fmt.Errorf("%w: %w", ErrBadSignature, err)
	}
	return thumb, payload, nil
}

func oracleKeyFitsAlg(key any, alg jose.SignatureAlgorithm) bool {
	switch k := key.(type) {
	case *ecdsa.PublicKey:
		return alg == jose.ES256 && k.Curve == elliptic.P256()
	case ed25519.PublicKey:
		return alg == jose.EdDSA && len(k) == ed25519.PublicKeySize
	}
	return false
}

// ownCheck is the same two steps as checkProof now runs them, the device
// key cache included: a key built by a proof whose signature verified is
// cached for its jwk's text, so the later proofs of a corpus that present
// the same text read the cached key — and are compared with go-jose too.
func ownCheck(proof string) (thumb string, payload []byte, err error) {
	var hb, jb [strictObjectMembers]jsonMember
	h, jwk, rawJWK, key, alg, _, err := readHeader(proof, false, &hb, &jb)
	if err != nil {
		return "", nil, err
	}
	// Into a buffer of the call's own, as checkProof decodes into the
	// request's entry; a payload that does not fit goes to the heap.
	var buf [claimsPayloadBytes]byte
	p, payload, err := parseCompact(proof, h, jwk, key, alg, &buf)
	if err != nil {
		return "", nil, err
	}
	thumb = p.thumbprint()
	if err := p.verify(); err != nil {
		return "", nil, fmt.Errorf("%w: %w", ErrBadSignature, err)
	}
	if p.built {
		deviceKeys.put(rawJWK, p.key)
	}
	return thumb, payload, nil
}

var refusalClasses = []error{ErrMalformed, ErrBadAlg, ErrBadType, ErrBadKey, ErrBadSignature}

func refusalClass(err error) string {
	if err == nil {
		return "accept"
	}
	for _, c := range refusalClasses {
		if errors.Is(err, c) {
			return c.Error()
		}
	}
	return "unclassified: " + err.Error()
}

// stricterInput reports why this verifier refuses proof on purpose where
// go-jose may accept it, "" when it does not. It is computed independently
// of the code under test, with encoding/json and the standard decoder.
func stricterInput(proof string) string {
	segs := strings.Split(proof, ".")
	if len(segs) != 3 {
		return ""
	}
	for i, s := range segs {
		if b, err := base64.RawURLEncoding.DecodeString(s); err == nil && base64.RawURLEncoding.EncodeToString(b) != s {
			return fmt.Sprintf("segment %d is not canonical base64url", i)
		}
	}
	raw, _ := base64.RawURLEncoding.DecodeString(segs[0])
	var h map[string]json.RawMessage
	if json.Unmarshal(raw, &h) != nil {
		return ""
	}
	if v, ok := h["x5c"]; ok && string(v) != "null" {
		return "header x5c"
	}
	if v, ok := h["b64"]; ok && string(v) == "false" {
		return "b64 false"
	}
	var jwk map[string]json.RawMessage
	if json.Unmarshal(h["jwk"], &jwk) != nil {
		return ""
	}
	if v, ok := jwk["x5c"]; ok && string(v) != "null" {
		return "jwk x5c"
	}
	var kty, crv string
	_ = json.Unmarshal(jwk["kty"], &kty)
	_ = json.Unmarshal(jwk["crv"], &crv)
	if (kty == "EC" && crv == "P-256") || (kty == "OKP" && crv == "Ed25519") {
		for _, m := range []string{"x", "y"} {
			var s string
			if json.Unmarshal(jwk[m], &s) != nil {
				continue
			}
			if b, err := base64.RawURLEncoding.DecodeString(s); err == nil && base64.RawURLEncoding.EncodeToString(b) != s {
				return "jwk " + m + " is not canonical base64url"
			}
		}
	}
	return ""
}

// diffStats counts what the differential comparison saw.
type diffStats struct {
	total, accepted, stricter int
	// stricterAccepted are the stricter inputs go-jose accepted (the rest
	// it refused too, in another class).
	stricterAccepted int
	stricterWhy      map[string]int
	classes          map[string]int
}

func (s *diffStats) String() string {
	return fmt.Sprintf("%d inputs, %d accepted by both; %d refused on purpose (%d of them accepted by go-jose, the rest refused by it in another class) %v; classes here %v",
		s.total, s.accepted, s.stricter, s.stricterAccepted, s.stricterWhy, s.classes)
}

// compareOne fails t when the two readings disagree beyond what
// stricterInput allows.
func compareOne(t testing.TB, proof string, st *diffStats) {
	t.Helper()
	ot, op, oerr := oracleCheck(proof)
	nt, np, nerr := ownCheck(proof)
	oc, nc := refusalClass(oerr), refusalClass(nerr)
	if st != nil {
		st.total++
		if st.classes == nil {
			st.classes, st.stricterWhy = map[string]int{}, map[string]int{}
		}
		st.classes[nc]++
	}
	if strings.HasPrefix(nc, "unclassified") {
		t.Fatalf("unclassified refusal %v\nproof %q", nerr, proof)
	}
	if oc == nc {
		if nerr == nil {
			if ot != nt || string(op) != string(np) {
				t.Fatalf("both accept, but thumbprint %q/%q payload %q/%q\nproof %q", ot, nt, op, np, proof)
			}
			if st != nil {
				st.accepted++
			}
		}
		return
	}
	why := stricterInput(proof)
	if nerr == nil {
		t.Fatalf("ACCEPTED what go-jose refuses (%v)\nproof %q", oerr, proof)
	}
	if why == "" {
		t.Fatalf("go-jose: %s (%v); this verifier: %s (%v)\nproof %q", oc, oerr, nc, nerr, proof)
	}
	if st != nil {
		st.stricter++
		st.stricterWhy[why]++
		if oerr == nil {
			st.stricterAccepted++
		}
	}
}

// --- the corpus ---

type testKeys struct {
	p256  *ecdsa.PrivateKey
	p384  *ecdsa.PrivateKey
	ed    ed25519.PrivateKey
	rsa   *rsa.PrivateKey
	mldsa *mldsa.PrivateKey
}

func newTestKeys(t testing.TB) *testKeys {
	t.Helper()
	p256, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	p384, _ := ecdsa.GenerateKey(elliptic.P384(), rand.Reader)
	_, ed, _ := ed25519.GenerateKey(rand.Reader)
	rk, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	mk, err := mldsa.GenerateKey(mldsa.MLDSA44())
	if err != nil {
		t.Fatal(err)
	}
	return &testKeys{p256: p256, p384: p384, ed: ed, rsa: rk, mldsa: mk}
}

func b64s(b []byte) string { return base64.RawURLEncoding.EncodeToString(b) }

func ecCoords(k *ecdsa.PublicKey) (x, y []byte) {
	b, _ := k.Bytes()
	n := (len(b) - 1) / 2
	return b[1 : 1+n], b[1+n:]
}

func (k *testKeys) p256JWK() string {
	x, y := ecCoords(&k.p256.PublicKey)
	return `{"kty":"EC","crv":"P-256","x":"` + b64s(x) + `","y":"` + b64s(y) + `"}`
}

func (k *testKeys) edJWK() string {
	return `{"kty":"OKP","crv":"Ed25519","x":"` + b64s(k.ed.Public().(ed25519.PublicKey)) + `"}`
}

// signP256 signs input as ES256: r||s, 32 bytes each.
func (k *testKeys) signP256(input string) []byte {
	sum := sha256.Sum256([]byte(input))
	r, s, err := ecdsa.Sign(rand.Reader, k.p256, sum[:])
	if err != nil {
		panic(err)
	}
	out := make([]byte, 64)
	r.FillBytes(out[:32])
	s.FillBytes(out[32:])
	return out
}

func (k *testKeys) signEd(input string) []byte { return ed25519.Sign(k.ed, []byte(input)) }

// compact assembles a proof from a header and a payload JSON, signed with
// the P-256 key (ed false) or the Ed25519 key.
func (k *testKeys) compact(header, payload string, ed bool) string {
	in := b64s([]byte(header)) + "." + b64s([]byte(payload))
	var sig []byte
	if ed {
		sig = k.signEd(in)
	} else {
		sig = k.signP256(in)
	}
	return in + "." + b64s(sig)
}

const testPayload = `{"jti":"j","htm":"GET","htu":"https://api.example.com/r","iat":1800000000}`

func hdr(alg, jwk, extra string) string {
	return `{"alg":"` + alg + `","typ":"dpop+jwt","jwk":` + jwk + extra + `}`
}

// jwkVariants are jwk members to try in place of the key's own, by name.
func (k *testKeys) headerVariants() []struct {
	header string
	ed     bool
} {
	x, y := ecCoords(&k.p256.PublicKey)
	ex, ey := b64s(x), b64s(y)
	p256 := func(extra string) string {
		return `{"kty":"EC","crv":"P-256","x":"` + ex + `","y":"` + ey + `"` + extra + `}`
	}
	edx := b64s(k.ed.Public().(ed25519.PublicKey))
	okp := func(extra string) string { return `{"kty":"OKP","crv":"Ed25519","x":"` + edx + `"` + extra + `}` }
	x384, y384 := ecCoords(&k.p384.PublicKey)
	rsaN, rsaE := b64s(k.rsa.N.Bytes()), b64s(big.NewInt(int64(k.rsa.E)).Bytes())
	big5000 := make([]byte, 625)
	big5000[0] = 0xff
	mpub := k.mldsa.PublicKey().Bytes()
	zero := b64s(make([]byte, 32))
	ff := b64s([]byte(strings.Repeat("\xff", 32)))
	offCurveY := append([]byte(nil), y...)
	offCurveY[31] ^= 1
	thumb20, thumb32 := make([]byte, 20), make([]byte, 32)
	nonCanon := func(s string) string { // the same bytes, a trailing bit set
		last := strings.IndexByte("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_", s[len(s)-1])
		return s[:len(s)-1] + string("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"[last|1])
	}
	var out []struct {
		header string
		ed     bool
	}
	add := func(h string, ed bool) {
		out = append(out, struct {
			header string
			ed     bool
		}{h, ed})
	}
	for _, extra := range []string{
		``, `,"kid":"k1"`, `,"kid":5`, `,"kid":null`, `,"nonce":5`, `,"nonce":"n"`,
		`,"x5c":[]`, `,"x5c":null`, `,"x5c":"x"`, `,"x5c":["AAAA"]`,
		`,"crit":["b64"]`, `,"crit":["x"]`, `,"crit":5`, `,"crit":null`, `,"crit":[]`, `,"crit":[null]`, `,"crit":["b64","exp"]`,
		`,"b64":true`, `,"b64":false`, `,"b64":"x"`, `,"b64":null`, `,"crit":["b64"],"b64":false`,
		`,"x":1e400`, `,"x":[1,{"y":-1e999}]`, `,"x":1e-400`, `,"x":1.5`, `,"x":{"a":"1e400"}`, `,"x":true`, `,"x":null`,
		`,"jku":"https://x"`, `,"cty":5`, `,"exp":99999999999999999999999`,
	} {
		add(hdr("ES256", p256(""), extra), false)
		add(hdr("EdDSA", okp(""), extra), true)
	}
	for _, jwkExtra := range []string{
		`,"ext":true,"key_ops":["verify"]`, `,"use":"sig"`, `,"use":5`, `,"alg":"ES256"`, `,"alg":5`, `,"kid":5`, `,"kid":"a"`,
		`,"x5u":"https://x/y"`, `,"x5u":"%zz"`, `,"x5u":5`, `,"x5u":""`,
		`,"x5t":"` + b64s(thumb20) + `"`, `,"x5t":"` + b64s([]byte(hex.EncodeToString(thumb20))) + `"`, `,"x5t":"` + b64s([]byte(strings.Repeat("z", 40))) + `"`,
		`,"x5t":"AAAA"`, `,"x5t":"!!"`, `,"x5t#S256":"` + b64s(thumb32) + `"`, `,"x5t#S256":"AAA"`, `,"x5t":""`,
		`,"priv":"AAAA"`, `,"priv":null`, `,"priv":""`, `,"pub":"AAAA"`, `,"pub":"!"`, `,"n":"%%%"`, `,"n":5`, `,"e":null`,
		`,"x5c":[]`, `,"x5c":null`, `,"x5c":5`, `,"oth":null`, `,"K":"x"`,
	} {
		add(hdr("ES256", p256(jwkExtra), ""), false)
		add(hdr("EdDSA", okp(jwkExtra), ""), true)
	}
	for _, jwk := range []string{
		// EC P-256 coordinates.
		`{"kty":"EC","crv":"P-256","x":"` + ex + `","y":"` + b64s(offCurveY) + `"}`,
		`{"kty":"EC","crv":"P-256","x":"` + zero + `","y":"` + zero + `"}`,
		`{"kty":"EC","crv":"P-256","x":"` + ff + `","y":"` + ff + `"}`,
		`{"kty":"EC","crv":"P-256","x":"` + b64s(x[1:]) + `","y":"` + ey + `"}`,
		`{"kty":"EC","crv":"P-256","x":"` + b64s(append([]byte{0}, x...)) + `","y":"` + ey + `"}`,
		`{"kty":"EC","crv":"P-256","x":"` + nonCanon(ex) + `","y":"` + ey + `"}`,
		`{"kty":"EC","crv":"P-256","x":"` + ex[:10] + `\n` + ex[10:] + `","y":"` + ey + `"}`,
		`{"kty":"EC","crv":"P-256","x":"` + ex + `=","y":"` + ey + `"}`,
		`{"kty":"EC","crv":"P-256","x":"\u00` + hex.EncodeToString([]byte{ex[0]}) + ex[1:] + `","y":"` + ey + `"}`,
		`{"kty":"EC","crv":"P-256","x":"` + ex + `"}`,
		`{"kty":"EC","crv":"P-256","x":"` + ex + `","y":null}`,
		`{"kty":"EC","crv":"P-256","x":"` + ex + `","y":""}`,
		`{"kty":"EC","crv":"P-256","x":5,"y":"` + ey + `"}`,
		`{"kty":"EC","x":"` + ex + `","y":"` + ey + `"}`,
		`{"kty":"EC","crv":"P-256K","x":"` + ex + `","y":"` + ey + `"}`,
		`{"kty":"EC","crv":5,"x":"` + ex + `","y":"` + ey + `"}`,
		// Other curves and key types.
		`{"kty":"EC","crv":"P-384","x":"` + b64s(x384) + `","y":"` + b64s(y384) + `"}`,
		`{"kty":"EC","crv":"P-384","x":"` + ex + `","y":"` + ey + `"}`,
		`{"kty":"EC","crv":"P-521","x":"` + ex + `","y":"` + ey + `"}`,
		`{"kty":"RSA","n":"` + rsaN + `","e":"` + rsaE + `"}`,
		`{"kty":"RSA","n":"","e":"` + rsaE + `"}`,
		`{"kty":"RSA","n":"` + rsaN + `","e":""}`,
		`{"kty":"RSA","n":"` + rsaN + `","e":"AQ"}`,
		`{"kty":"RSA","n":"` + rsaN + `","e":"` + b64s([]byte{0x80, 0, 0, 0, 0, 0, 0, 1}) + `"}`,
		`{"kty":"RSA","n":"` + rsaN + `","e":"` + b64s([]byte{0, 0x7f, 0, 0, 0, 0, 0, 0, 1}) + `"}`,
		`{"kty":"RSA","n":"` + b64s(big5000) + `","e":"` + rsaE + `"}`,
		`{"kty":"RSA","e":"` + rsaE + `"}`,
		`{"kty":"oct"}`, `{"kty":""}`, `{"kty":null,"crv":"P-256"}`, `{"kty":5}`, `{}`, `{"kty":"ec","crv":"P-256","x":"` + ex + `","y":"` + ey + `"}`,
		`{"kty":"OKP","crv":"X25519","x":"` + edx + `"}`,
		`{"kty":"OKP","crv":"Ed448","x":"` + edx + `"}`,
		`{"kty":"OKP","crv":"Ed25519"}`,
		`{"kty":"OKP","crv":"Ed25519","x":"` + b64s(make([]byte, 31)) + `"}`,
		`{"kty":"OKP","crv":"Ed25519","x":"` + zero + `"}`,
		`{"kty":"OKP","crv":"Ed25519","x":"` + b64s(append([]byte{1}, make([]byte, 31)...)) + `"}`,
		`{"kty":"OKP","crv":"Ed25519","x":"` + nonCanon(edx) + `"}`,
		`{"kty":"OKP","x":"` + edx + `"}`,
		`{"kty":"AKP","alg":"ML-DSA-44","pub":"` + b64s(mpub) + `"}`,
		`{"kty":"AKP","alg":"ML-DSA-65","pub":"` + b64s(mpub) + `"}`,
		`{"kty":"AKP","alg":"ML-DSA-44"}`,
		`{"kty":"AKP","pub":"` + b64s(mpub) + `"}`,
		`{"kty":"AKP","alg":"ML-DSA-44","pub":""}`,
	} {
		add(hdr("ES256", jwk, ""), false)
		add(hdr("EdDSA", jwk, ""), true)
	}
	// Header shapes.
	for _, h := range []string{
		`{"alg":"ES256","typ":"dpop+jwt","jwk":` + p256("") + `} `,
		` {"typ":"DPOP+JWT","jwk":` + p256("") + `,"alg":"ES256"}`,
		`{"alg":"ES256","typ":"dpop+jwt","jwk":` + p256("") + `,"JWK":` + okp("") + `}`,
		`{"alg":"ES256","typ":"dpop+jwt","jwk":` + p256("") + `,"Alg":"none"}`,
	} {
		add(h, false)
	}
	return out
}

// mutations are the edits applied to every proof of the corpus.
func mutations(k *testKeys, proof string, ed bool) []string {
	segs := strings.Split(proof, ".")
	if len(segs) != 3 {
		return nil
	}
	h, p, s := segs[0], segs[1], segs[2]
	sig, _ := base64.RawURLEncoding.DecodeString(s)
	resign := func(header, payload string) string {
		in := header + "." + payload
		if ed {
			return in + "." + b64s(k.signEd(in))
		}
		return in + "." + b64s(k.signP256(in))
	}
	flipDecoded := func(seg string, i int) string {
		b, err := base64.RawURLEncoding.DecodeString(seg)
		if err != nil || len(b) == 0 {
			return seg
		}
		b[i%len(b)] ^= 1 << (i % 8)
		return b64s(b)
	}
	flipChar := func(seg string, i int) string {
		if seg == "" {
			return seg
		}
		c := []byte(seg)
		c[i%len(c)] ^= 1 << (i % 7)
		return string(c)
	}
	nonCanon := func(seg string) string {
		const a = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"
		if len(seg)%4 == 0 || seg == "" {
			return seg
		}
		return seg[:len(seg)-1] + string(a[strings.IndexByte(a, seg[len(seg)-1])|1])
	}
	cut := func(seg string, i int) (string, string) { i = min(max(i, 0), len(seg)); return seg[:i], seg[i:] }
	ins := func(seg string, i int, x string) string { a, b := cut(seg, i); return a + x + b }
	drop := func(seg string, n int) string { a, _ := cut(seg, len(seg)-n); return a }
	out := []string{
		proof,
		h + "." + p + "." + s + "=",
		h + "=." + p + "." + s,
		h + "." + p + "=." + s,
		h + "." + p + "." + s + ".",
		h + "." + p + "." + s + ".x",
		h + "." + p,
		h + "." + p + ".",
		h + ".." + s,
		"." + p + "." + s,
		p + "." + h + "." + s,
		s + "." + p + "." + h,
		h + "." + s + "." + p,
		h + "\n." + p + "." + s,
		ins(h, 5, "\r\n") + "." + p + "." + s,
		h + "." + ins(p, 3, "\n") + "." + s,
		h + "." + p + "." + ins(s, 7, "\n"),
		nonCanon(h) + "." + p + "." + s,
		h + "." + nonCanon(p) + "." + s,
		h + "." + p + "." + nonCanon(s),
		h + "." + p + "." + drop(s, 1),
		h + "." + p + "." + drop(s, 2),
		h + "." + p + "." + drop(s, 3),
		h + "." + p + "." + b64s(sig[:min(63, len(sig))]),
		h + "." + p + "." + b64s(append(sig, 0)),
		h + "." + p + "." + b64s(make([]byte, 64)),
		h + "." + p + "." + b64s(append(sig, sig...)),
		h + "." + p + "." + strings.ReplaceAll(s, "-", "+"),
		resign(h, ""),
		resign(h, b64s([]byte(`{}`))),
		resign(h, b64s([]byte(testPayload+strings.Repeat(" ", max(0, MaxProofBytes-len(proof)-400))))),
		resign(h, b64s([]byte(testPayload+strings.Repeat(" ", MaxProofBytes)))),
		resign(nonCanon(h), p),
		resign(h, nonCanon(p)),
	}
	for i := 0; i < 24; i += 3 {
		out = append(out,
			flipDecoded(h, i*7)+"."+p+"."+s,
			h+"."+flipDecoded(p, i*5)+"."+s,
			h+"."+p+"."+flipDecoded(s, i*11),
			flipChar(h, i*13)+"."+p+"."+s,
			h+"."+flipChar(p, i*3)+"."+s,
			h+"."+p+"."+flipChar(s, i*17),
		)
	}
	if !ed && len(sig) == 64 {
		// High s: (r, n - s) verifies too; Go and go-jose accept it.
		n := elliptic.P256().Params().N
		sv := new(big.Int).SetBytes(sig[32:])
		hs := append([]byte(nil), sig...)
		new(big.Int).Sub(n, sv).FillBytes(hs[32:])
		out = append(out, h+"."+p+"."+b64s(hs))
		// r or s zero, r or s = n.
		z := append([]byte(nil), sig...)
		clear(z[:32])
		out = append(out, h+"."+p+"."+b64s(z))
		z = append([]byte(nil), sig...)
		clear(z[32:])
		out = append(out, h+"."+p+"."+b64s(z))
		z = append([]byte(nil), sig...)
		n.FillBytes(z[:32])
		out = append(out, h+"."+p+"."+b64s(z))
	}
	return out
}

// algConfusion is the proof with its header's alg rewritten and the proof
// signed as that alg would be by an attacker holding only the public key.
func algConfusion(k *testKeys) []string {
	x, y := ecCoords(&k.p256.PublicKey)
	jwk := k.p256JWK()
	var out []string
	for _, alg := range []string{"none", "HS256", "HS384", "RS256", "PS256", "ES384", "ES512", "ES256K", "EdDSA", "Ed25519", "es256", "ML-DSA-44", ""} {
		h := b64s([]byte(hdr(alg, jwk, ""))) + "." + b64s([]byte(testPayload))
		mac := hmac.New(sha256.New, append(append([]byte{4}, x...), y...))
		mac.Write([]byte(h))
		macJWK := hmac.New(sha256.New, []byte(jwk))
		macJWK.Write([]byte(h))
		out = append(out, h+".", h+"."+b64s(mac.Sum(nil)), h+"."+b64s(macJWK.Sum(nil)), h+"."+b64s(k.signP256(h)))
	}
	return out
}

// withKeyCache runs f with an empty device key cache of n entries (0: a
// cache that keeps nothing, so every jwk is checked in full), restoring the
// process's cache after.
func withKeyCache(n int, f func()) {
	saved := deviceKeys
	deviceKeys = newKeyCache(n)
	defer func() { deviceKeys = saved }()
	f()
}

// The corpus, with every jwk checked in full and with the device key cache
// on: a proof whose jwk text a verified proof put in the cache gets the
// verdict go-jose gives it, as with the cache off.
func TestCompactJWS_DifferentialCorpus(t *testing.T) {
	for _, n := range []int{0, deviceKeyCacheEntries} {
		withKeyCache(n, func() {
			differentialCorpus(t)
			if n > 0 && deviceKeys.len() == 0 {
				t.Error("no key was cached: the corpus did not reach the cache")
			}
		})
	}
}

func differentialCorpus(t *testing.T) {
	k := newTestKeys(t)
	var st diffStats
	for _, v := range k.headerVariants() {
		base := k.compact(v.header, testPayload, v.ed)
		for _, p := range mutations(k, base, v.ed) {
			compareOne(t, p, &st)
		}
		// The same header under the other alg's signature.
		compareOne(t, k.compact(v.header, testPayload, !v.ed), &st)
	}
	for _, p := range algConfusion(k) {
		compareOne(t, p, &st)
	}
	for _, p := range []string{"", ".", "..", "...", "a.b.c", "e30.e30.e30", strings.Repeat("A", MaxProofBytes)} {
		compareOne(t, p, &st)
	}
	if st.accepted < 100 {
		t.Errorf("only %d inputs accepted: the corpus does not reach the signature", st.accepted)
	}
	t.Log(st.String())
}

// TestCompactJWS_RandomMutations flips random bytes of valid proofs, both
// algorithms, for a fixed number of rounds.
func TestCompactJWS_RandomMutations(t *testing.T) {
	k := newTestKeys(t)
	r := mrand.New(mrand.NewPCG(1, 2))
	var st diffStats
	for round := 0; round < 3000; round++ {
		ed := round%2 == 1
		jwk := k.p256JWK()
		alg := "ES256"
		if ed {
			jwk, alg = k.edJWK(), "EdDSA"
		}
		b := []byte(k.compact(hdr(alg, jwk, ""), testPayload, ed))
		for n := 1 + r.IntN(3); n > 0; n-- {
			switch r.IntN(4) {
			case 0:
				b[r.IntN(len(b))] ^= byte(1 << r.IntN(8))
			case 1:
				b[r.IntN(len(b))] = "ABCxyz019-_.=+/\n"[r.IntN(16)]
			case 2:
				i := r.IntN(len(b))
				b = append(b[:i], b[i+1:]...)
			case 3:
				i := r.IntN(len(b))
				b = append(b[:i], append([]byte{"A.=\n"[r.IntN(4)]}, b[i:]...)...)
			}
		}
		compareOne(t, string(b), &st)
	}
	t.Log(st.String())
}

// FuzzCompactJWS_Differential signs fuzzed header and payload JSON with a
// test key, edits the result, and compares the two readings.
func FuzzCompactJWS_Differential(f *testing.F) {
	k := newTestKeys(f)
	for _, v := range k.headerVariants() {
		f.Add(v.header, testPayload, v.ed, uint16(0))
	}
	f.Add(hdr("ES256", k.p256JWK(), ""), testPayload, false, uint16(7))
	f.Add(hdr("EdDSA", k.edJWK(), ""), testPayload, true, uint16(31))
	f.Fuzz(func(t *testing.T, header, payload string, ed bool, mut uint16) {
		proof := k.compact(header, payload, ed)
		if mut != 0 {
			if ms := mutations(k, proof, ed); len(ms) > 0 {
				proof = ms[int(mut)%len(ms)]
			}
		}
		if len(proof) > MaxProofBytes {
			return // checkProof refuses it before any of this
		}
		compareOne(t, proof, nil)
	})
}

// FuzzCompactJWS_DifferentialRaw compares the two readings on arbitrary
// strings.
func FuzzCompactJWS_DifferentialRaw(f *testing.F) {
	k := newTestKeys(f)
	for _, v := range k.headerVariants()[:20] {
		f.Add(k.compact(v.header, testPayload, v.ed))
	}
	for _, p := range algConfusion(k) {
		f.Add(p)
	}
	f.Fuzz(func(t *testing.T, proof string) {
		if len(proof) > MaxProofBytes {
			return
		}
		compareOne(t, proof, nil)
	})
}

// The attacks the verifier must refuse, each with the class it always had.
func TestCompactJWS_Attacks(t *testing.T) {
	k := newTestKeys(t)
	x, y := ecCoords(&k.p256.PublicKey)
	in := func(header string) string { return b64s([]byte(header)) + "." + b64s([]byte(testPayload)) }
	hs256 := func(secret []byte, header string) string {
		m := hmac.New(sha256.New, secret)
		m.Write([]byte(in(header)))
		return in(header) + "." + b64s(m.Sum(nil))
	}
	offY := append([]byte(nil), y...)
	offY[0] ^= 0x40
	zero := b64s(make([]byte, 32))
	edIdentity := b64s(append([]byte{1}, make([]byte, 31)...))
	good := k.compact(hdr("ES256", k.p256JWK(), ""), testPayload, false)
	for _, tc := range []struct {
		name  string
		proof string
		want  error
	}{
		{"alg none, no signature", in(hdr("none", k.p256JWK(), "")) + ".", ErrBadAlg},
		{"alg none, a signature", in(hdr("none", k.p256JWK(), "")) + "." + b64s(k.signP256(in(hdr("none", k.p256JWK(), "")))), ErrBadAlg},
		{"HS256 keyed with the public point", hs256(append(append([]byte{4}, x...), y...), hdr("HS256", k.p256JWK(), "")), ErrBadAlg},
		{"HS256 keyed with the jwk", hs256([]byte(k.p256JWK()), hdr("HS256", k.p256JWK(), "")), ErrBadAlg},
		{"ES256 header, Ed25519 key", k.compact(hdr("ES256", k.edJWK(), ""), testPayload, true), ErrBadKey},
		{"ES256 header, Ed25519 key, ES256-signed", k.compact(hdr("ES256", k.edJWK(), ""), testPayload, false), ErrBadKey},
		{"EdDSA header, P-256 key", k.compact(hdr("EdDSA", k.p256JWK(), ""), testPayload, false), ErrBadKey},
		{"EdDSA header, P-256 key, Ed-signed", k.compact(hdr("EdDSA", k.p256JWK(), ""), testPayload, true), ErrBadKey},
		{"EC key named Ed25519", k.compact(hdr("ES256", `{"kty":"EC","crv":"Ed25519","x":"`+b64s(x)+`","y":"`+b64s(y)+`"}`, ""), testPayload, false), ErrMalformed},
		{"OKP key named P-256", k.compact(hdr("EdDSA", `{"kty":"OKP","crv":"P-256","x":"`+b64s(k.ed.Public().(ed25519.PublicKey))+`"}`, ""), testPayload, true), ErrMalformed},
		{"off-curve point", k.compact(hdr("ES256", `{"kty":"EC","crv":"P-256","x":"`+b64s(x)+`","y":"`+b64s(offY)+`"}`, ""), testPayload, false), ErrMalformed},
		{"zero point", k.compact(hdr("ES256", `{"kty":"EC","crv":"P-256","x":"`+zero+`","y":"`+zero+`"}`, ""), testPayload, false), ErrMalformed},
		{"Ed25519 identity point", k.compact(hdr("EdDSA", `{"kty":"OKP","crv":"Ed25519","x":"`+edIdentity+`"}`, ""), testPayload, true), ErrMalformed},
		{"truncated signature (decodes)", good[:strings.LastIndexByte(good, '.')+1] + b64s(mustDecode(t, good[strings.LastIndexByte(good, '.')+1:])[:63]), ErrBadSignature},
		{"truncated signature (does not decode)", good[:len(good)-1], ErrMalformed},
		{"no signature", good[:strings.LastIndexByte(good, '.')+1], ErrBadSignature},
	} {
		_, _, err := ownCheck(tc.proof)
		if !errors.Is(err, tc.want) {
			t.Errorf("%s: %v, want %v", tc.name, err, tc.want)
		}
		_, _, oerr := oracleCheck(tc.proof)
		if refusalClass(oerr) != refusalClass(err) {
			t.Errorf("%s: go-jose %v, this verifier %v", tc.name, oerr, err)
		}
	}
	if _, _, err := ownCheck(good); err != nil {
		t.Fatalf("the unedited proof: %v", err)
	}
}

// The inputs refused on purpose: go-jose accepts each of them.
func TestCompactJWS_StricterThanGoJOSE(t *testing.T) {
	k := newTestKeys(t)
	x, y := ecCoords(&k.p256.PublicKey)
	const a = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"
	setBit := func(s string) string { return s[:len(s)-1] + string(a[strings.IndexByte(a, s[len(s)-1])|1]) }
	good := k.compact(hdr("ES256", k.p256JWK(), ""), testPayload, false)
	segs := strings.Split(good, ".")
	ex := b64s(x)
	for _, tc := range []struct{ name, proof string }{
		{"a newline in the signature", segs[0] + "." + segs[1] + "." + segs[2][:9] + "\n" + segs[2][9:]},
		{"a CR LF in the header", segs[0][:4] + "\r\n" + segs[0][4:] + "." + segs[1] + "." + segs[2]},
		{"trailing bits in the signature", segs[0] + "." + segs[1] + "." + setBit(segs[2])},
		{"jwk x5c empty", k.compact(hdr("ES256", strings.TrimSuffix(k.p256JWK(), "}")+`,"x5c":[]}`, ""), testPayload, false)},
		{"header x5c empty", k.compact(hdr("ES256", k.p256JWK(), `,"x5c":[]`), testPayload, false)},
		{"jwk x with trailing bits", k.compact(hdr("ES256", `{"kty":"EC","crv":"P-256","x":"`+setBit(ex)+`","y":"`+b64s(y)+`"}`, ""), testPayload, false)},
		{"jwk x with a newline", k.compact(hdr("ES256", `{"kty":"EC","crv":"P-256","x":"`+ex[:5]+`\n`+ex[5:]+`","y":"`+b64s(y)+`"}`, ""), testPayload, false)},
	} {
		if _, _, err := oracleCheck(tc.proof); err != nil {
			t.Errorf("%s: go-jose refuses it too (%v): not a stricter case", tc.name, err)
		}
		if _, _, err := ownCheck(tc.proof); !errors.Is(err, ErrMalformed) {
			t.Errorf("%s: %v, want ErrMalformed", tc.name, err)
		}
		if stricterInput(tc.proof) == "" {
			t.Errorf("%s: stricterInput does not name it", tc.name)
		}
	}
	// b64 false: go-jose checks the signature over the unencoded payload.
	h := b64s([]byte(hdr("ES256", k.p256JWK(), `,"b64":false`)))
	in := h + "." + testPayload
	unencoded := h + "." + b64s([]byte(testPayload)) + "." + b64s(k.signP256(in))
	if _, _, err := oracleCheck(unencoded); err != nil {
		t.Errorf("b64 false: go-jose refuses it (%v)", err)
	}
	if _, _, err := ownCheck(unencoded); !errors.Is(err, ErrBadSignature) {
		t.Errorf("b64 false: %v, want ErrBadSignature", err)
	}
}

func TestCanonicalB64(t *testing.T) {
	for n := 0; n < 70; n++ {
		b := make([]byte, n)
		_, _ = rand.Read(b)
		s := b64s(b)
		if !canonicalB64(s) {
			t.Fatalf("%q refused", s)
		}
		if n%3 != 0 {
			const a = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"
			for v := 1; v < 64; v++ {
				i := strings.IndexByte(a, s[len(s)-1]) ^ v
				nc := s[:len(s)-1] + string(a[i&63])
				_, strictErr := base64.RawURLEncoding.Strict().DecodeString(nc)
				if canonicalB64(nc) != (strictErr == nil) {
					t.Fatalf("%q: canonical %v, strict decode %v", nc, canonicalB64(nc), strictErr)
				}
			}
		}
	}
	for _, s := range []string{"A", "AAAAA", "AA=", "AA==", "A\nA", "A A", "AB+/", "AB-_"} {
		_, err := base64.RawURLEncoding.Strict().DecodeString(s)
		if canonicalB64(s) != (err == nil && !strings.ContainsAny(s, "\r\n")) {
			t.Errorf("%q: canonical %v, strict decode %v", s, canonicalB64(s), err)
		}
		_, err = base64.RawURLEncoding.DecodeString(s)
		if looseB64(s) != (err == nil) {
			t.Errorf("%q: loose %v, decode %v", s, looseB64(s), err)
		}
	}
}

func TestNumbersFit(t *testing.T) {
	for _, s := range []string{`1`, `-1.5e300`, `[1,2,{"a":"1e999"}]`, `"1e999"`, `1e-400`, `true`, `{"a":[0,-0.0]}`, `179769313486231570000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000`} {
		var v any
		if numbersFit(s) != (json.Unmarshal([]byte(s), &v) == nil) {
			t.Errorf("%s: numbersFit %v", s, numbersFit(s))
		}
	}
	for _, s := range []string{`1e309`, `[-1e400]`, `{"a":{"b":2e308}}`} {
		var v any
		if numbersFit(s) || json.Unmarshal([]byte(s), &v) == nil {
			t.Errorf("%s: numbersFit %v", s, numbersFit(s))
		}
	}
}

func TestDERSignature(t *testing.T) {
	k, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	for i := 0; i < 200; i++ {
		sum := sha256.Sum256([]byte{byte(i)})
		r, s, _ := ecdsa.Sign(rand.Reader, k, sum[:])
		var raw [64]byte
		if i%7 == 0 {
			r.Rsh(r, 16) // short r: leading zero bytes
		}
		r.FillBytes(raw[:32])
		s.FillBytes(raw[32:])
		var der [2 + 2*(2+1+32)]byte
		n, ok := derSignature(&der, raw[:32], raw[32:])
		if !ok {
			t.Fatal("refused")
		}
		var want struct{ R, S *big.Int }
		want.R, want.S = new(big.Int).SetBytes(raw[:32]), new(big.Int).SetBytes(raw[32:])
		got := der[:n]
		if ok := ecdsa.VerifyASN1(&k.PublicKey, sum[:], got); ok != (i%7 != 0) {
			t.Fatalf("round %d: VerifyASN1 = %v", i, ok)
		}
		ref, err := asn1Marshal(want.R, want.S)
		if err != nil || string(ref) != string(got) {
			t.Fatalf("round %d: DER %x, want %x", i, got, ref)
		}
	}
	var der [2 + 2*(2+1+32)]byte
	if _, ok := derSignature(&der, make([]byte, 32), make([]byte, 32)); ok {
		t.Fatal("zero r and s encoded")
	}
}

func asn1Marshal(r, s *big.Int) ([]byte, error) {
	return asn1.Marshal(struct{ R, S *big.Int }{r, s})
}

func mustDecode(t testing.TB, s string) []byte {
	t.Helper()
	b, err := base64.RawURLEncoding.DecodeString(s)
	if err != nil {
		t.Fatal(err)
	}
	return b
}
