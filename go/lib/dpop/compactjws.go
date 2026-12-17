package dpop

import (
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/mldsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"strconv"
	"strings"

	jose "github.com/go-jose/go-jose/v4"
)

// The verifier's own reading of a compact JWS. It replaces go-jose's
// ParseSignedCompact and JSONWebSignature.Verify on the verify path (go-jose
// still mints proofs and computes the thumbprints of key types other than
// P-256 and Ed25519, and is the oracle the tests compare this code against).
//
// What it accepts is a subset of what go-jose accepted, input for input:
//
//   - exactly three segments, each canonical base64url without padding: no
//     '=', no CR or LF (which Go's decoder skips), no non-zero trailing bits.
//     go-jose decodes the non-canonical forms and checks the signature over
//     a re-encoding; they are refused here as malformed, so the bytes signed
//     are always the bytes received ([compactProof.input]);
//   - alg ES256 with an EC P-256 jwk, or EdDSA with an OKP Ed25519 jwk; the
//     header check ([readHeader]) already refused every other alg;
//   - the jwk's coordinates canonical too, and no certificate chain (`x5c`
//     in the header or the jwk), which a proof's self-asserted key has no use
//     for and go-jose would parse as X.509 from an unauthenticated header;
//   - no `b64: false` (RFC 7797's unencoded payload).
//
// Everything else go-jose refused is refused here with the error class the
// verifier gave it before ([ErrMalformed] for what go-jose's parse refused,
// [ErrBadKey] for a valid key that does not fit alg, [ErrBadSignature] for
// what its Verify refused), in the same order, so a caller sees the same
// errors.Is verdict.

// compactProof is a proof split, decoded and its key built, ready for the
// signature check.
type compactProof struct {
	alg jose.SignatureAlgorithm
	// input is the JWS signing input, header.payload: a substring of the
	// proof as received, never rebuilt.
	input string
	sig   [ed25519.SignatureSize]byte
	// sigLen is the signature's decoded length; anything but 64 fails the
	// signature check (both algorithms sign 64 bytes).
	sigLen int
	// key is the key the proof is signed with: from the device key cache,
	// or built from the jwk by this parse (built).
	key   *deviceKey
	built bool
	// crit and b64 are the raw header members the signature check reads, as
	// go-jose's Verify did ("" when absent).
	crit, b64 string
}

// thumbprint is [Thumbprint] of the key the proof is signed with, computed
// once per key from the bytes the jwk decoded to ([newDeviceKey]):
// parseCompact admitted only a P-256 point on the curve or an Ed25519 key
// that is not low-order, both of which Thumbprint hashes the same way.
func (p *compactProof) thumbprint() string {
	return p.key.thumb
}

// parseCompact is step 1 past the header check: the proof's three segments,
// decoded, and its jwk turned into a key that fits alg. h, jwk, key and alg
// are the header as [readHeader] read it: key is the device key cache's key
// for the jwk's text, or nil, and then the key is built here from the
// decoded jwk by the whole validation ([jwkKey]) and returned as built —
// not cached: the caller caches it once the proof's signature verified.
//
// payload is this function's own decode output ([decodePayload] into buf,
// the request's own claims buffer, or onto the heap), written by nobody
// after it: [parseClaims] may alias it (strictObject's ownership rule). buf
// may be nil.
func parseCompact(proof string, h, jwk jsonObject, key *deviceKey, alg jose.SignatureAlgorithm, buf *[claimsPayloadBytes]byte) (p compactProof, payload []byte, err error) {
	header, rest, _ := strings.Cut(proof, ".") // readHeader found the first dot
	payloadSeg, sigSeg, ok := strings.Cut(rest, ".")
	if !ok || strings.IndexByte(sigSeg, '.') >= 0 {
		return compactProof{}, nil, fmt.Errorf("%w: not a compact JWS: want three segments", ErrMalformed)
	}
	for _, seg := range [...]struct{ name, s string }{{"header", header}, {"payload", payloadSeg}, {"signature", sigSeg}} {
		if !canonicalB64(seg.s) {
			return compactProof{}, nil, fmt.Errorf("%w: %s is not canonical base64url without padding", ErrMalformed, seg.name)
		}
	}
	p.alg = alg
	p.input = proof[:len(header)+1+len(payloadSeg)]
	payload = decodePayload(payloadSeg, buf)
	if p.sigLen = base64.RawURLEncoding.DecodedLen(len(sigSeg)); p.sigLen == len(p.sig) {
		_, _ = base64.RawURLEncoding.Decode(p.sig[:], stringBytes(sigSeg)) // canonical: cannot fail
	}

	// What go-jose's parse of the protected header refused.
	for _, m := range h {
		if m.raw == "null" {
			continue // go-jose skips a null member entirely
		}
		switch m.name {
		case "jwk": // below
		case "alg", "kid", "nonce":
			if m.raw[0] != '"' {
				return compactProof{}, nil, fmt.Errorf("%w: header %s is not a string", ErrMalformed, m.name)
			}
		case "x5c":
			return compactProof{}, nil, fmt.Errorf("%w: header carries a certificate chain (x5c)", ErrMalformed)
		default:
			// go-jose decodes any other member into an interface{}, which
			// fails on a number a float64 cannot hold.
			if !numbersFit(m.raw) {
				return compactProof{}, nil, fmt.Errorf("%w: header %s holds a number out of range", ErrMalformed, m.name)
			}
			switch m.name {
			case "crit":
				p.crit = m.raw
			case "b64":
				p.b64 = m.raw
			}
		}
	}
	// The key: the cached one passed every check below when it was built
	// from this very jwk text, and they depend on nothing else; alg, which
	// does, is checked against it on every proof.
	var kind keyKind
	if p.key = key; p.key != nil {
		kind = p.key.kind
	} else {
		k, err := jwkKey(jwk)
		if err != nil {
			return compactProof{}, nil, err
		}
		kind = k.kind
		p.key, p.built = newDeviceKey(k), true
	}
	switch {
	case alg == jose.ES256 && kind == keyP256:
	case alg == jose.EdDSA && kind == keyEd25519:
	default:
		return compactProof{}, nil, fmt.Errorf("%w: %s key does not fit %s", ErrBadKey, kind, alg)
	}
	return p, payload, nil
}

// decodePayload decodes seg, canonical base64url (parseCompact checked it,
// so the decode cannot fail), into buf when it fits — the request's own
// array, which nothing else writes — and onto the heap otherwise: a large
// payload is decoded whole, never cut. The result is capped at its length,
// so an append to it can never write into the rest of buf.
func decodePayload(seg string, buf *[claimsPayloadBytes]byte) []byte {
	if n := base64.RawURLEncoding.DecodedLen(len(seg)); buf != nil && n <= len(buf) {
		n, _ = base64.RawURLEncoding.Decode(buf[:n], stringBytes(seg))
		return buf[:n:n]
	}
	out, _ := base64.RawURLEncoding.DecodeString(seg)
	return out
}

// verify is step 2: the signature over input, with what go-jose's Verify
// checked before it (crit, b64). An error is the reason, wrapped in
// [ErrBadSignature] by the caller.
func (p *compactProof) verify() error {
	if p.crit != "" {
		// go-jose supports no critical header but b64.
		var crit []string
		if err := json.Unmarshal([]byte(p.crit), &crit); err != nil {
			return errors.New("crit is not a list of names")
		}
		for _, c := range crit {
			if c != "b64" {
				return fmt.Errorf("unsupported critical header %q", c)
			}
		}
	}
	if p.b64 == "false" {
		return errors.New("unencoded payload (b64 false) not allowed")
	}
	if p.sigLen != len(p.sig) {
		return fmt.Errorf("signature is %d bytes, want %d", p.sigLen, len(p.sig))
	}
	switch p.alg {
	case jose.ES256:
		var der [2 + 2*(2+1+32)]byte
		n, ok := derSignature(&der, p.sig[:32], p.sig[32:])
		if !ok {
			return errors.New("ecdsa signature with a zero scalar")
		}
		sum := sha256.Sum256(stringBytes(p.input))
		if !ecdsa.VerifyASN1(p.key.ec, sum[:], der[:n]) {
			return errors.New("ecdsa signature failed to verify")
		}
	case jose.EdDSA:
		if !ed25519.Verify(p.key.ed, stringBytes(p.input), p.sig[:]) {
			return errors.New("ed25519 signature failed to verify")
		}
	default:
		return fmt.Errorf("alg %s", p.alg) // unreachable: parseCompact admits two
	}
	return nil
}

// derSignature writes the ASN.1 DER ECDSA-Sig-Value of the big-endian r and
// s into der, as crypto/ecdsa encodes it: each INTEGER minimal, with a zero
// byte before a set high bit. ok is false when r or s is zero, which
// ecdsa.Verify refuses before encoding.
func derSignature(der *[2 + 2*(2+1+32)]byte, r, s []byte) (int, bool) {
	r, s = trimZeros(r), trimZeros(s)
	if len(r) == 0 || len(s) == 0 {
		return 0, false
	}
	n := 2
	for _, x := range [2][]byte{r, s} {
		der[n] = 0x02 // INTEGER
		if x[0]&0x80 != 0 {
			der[n+1] = byte(len(x) + 1)
			der[n+2] = 0
			n += 3
		} else {
			der[n+1] = byte(len(x))
			n += 2
		}
		n += copy(der[n:], x)
	}
	der[0], der[1] = 0x30, byte(n-2) // SEQUENCE; at most 70 bytes, short form
	return n, true
}

func trimZeros(b []byte) []byte {
	for len(b) > 0 && b[0] == 0 {
		b = b[1:]
	}
	return b
}

// keyKind is what [jwkKey] built.
type keyKind int

const (
	keyOther   keyKind = iota // a valid key go-jose accepts that no alg here fits
	keyP256                   // EC P-256: ES256
	keyEd25519                // OKP Ed25519: EdDSA
)

func (k keyKind) String() string {
	switch k {
	case keyP256:
		return "EC P-256"
	case keyEd25519:
		return "OKP Ed25519"
	}
	return "another"
}

type parsedKey struct {
	kind    keyKind
	ec      *ecdsa.PublicKey
	ecPoint []byte // ec's uncompressed point
	ed      ed25519.PublicKey
}

// jwkStringMembers and jwkBufferMembers are the members go-jose's JWK
// decodes into a string and into base64url bytes; every other member is
// ignored, as go-jose ignores it.
var (
	jwkStringMembers = []string{"use", "kty", "kid", "crv", "alg", "x5u", "x5t", "x5t#S256"}
	jwkBufferMembers = []string{"k", "x", "y", "n", "e", "pub", "priv", "d", "p", "q", "dp", "dq", "qi"}
)

// jwkKey builds the key the header's jwk describes, refusing as malformed
// what go-jose's JWK parse refused (in its order of checks; all of them are
// one class). A valid key of another type or curve is keyOther, which no alg
// fits. The private members were refused before ([readHeader]).
func jwkKey(jwk jsonObject) (parsedKey, error) {
	malformed := func(why string) (parsedKey, error) {
		return parsedKey{}, fmt.Errorf("%w: jwk: %s", ErrMalformed, why)
	}
	for _, m := range jwk {
		if m.raw == "null" {
			continue // go-jose leaves the field unset
		}
		switch {
		case m.name == "x5c":
			return malformed("certificate chain (x5c) not accepted")
		case contains(jwkStringMembers, m.name):
			if m.raw[0] != '"' {
				return malformed(m.name + " is not a string")
			}
		case contains(jwkBufferMembers, m.name):
			s, ok, err := optStringOK(jwk, m.name)
			if err != nil || !ok {
				return malformed(m.name + " is not a string")
			}
			if !looseB64(s) {
				return malformed(m.name + " is not base64url")
			}
		}
	}
	if raw, ok := jwk.get("priv"); ok && raw != "null" {
		return malformed("private parameters")
	}
	kty, err := jwkString(jwk, "kty")
	if err != nil {
		return malformed(err.Error())
	}
	var k parsedKey
	switch kty {
	case "EC":
		k, err = ecKey(jwk)
	case "RSA":
		err = rsaKey(jwk)
	case "OKP":
		k, err = okpKey(jwk)
	case "AKP":
		err = akpKey(jwk)
	case "":
		err = errors.New("missing kty")
	default: // "oct" without k included: go-jose finds no key
		err = fmt.Errorf("unsupported kty %q", kty)
	}
	if err != nil {
		return malformed(err.Error())
	}
	if x5u, err := jwkString(jwk, "x5u"); err != nil {
		return malformed(err.Error())
	} else if x5u != "" {
		if _, err := url.Parse(x5u); err != nil {
			return malformed("x5u is not a URL")
		}
	}
	for _, t := range [...]struct {
		name string
		size int
	}{{"x5t", 20}, {"x5t#S256", sha256.Size}} {
		s, err := jwkString(jwk, t.name)
		if err != nil {
			return malformed(err.Error())
		}
		b, err := base64.RawURLEncoding.DecodeString(s)
		if err != nil {
			return malformed(t.name + " is not base64url")
		}
		if len(b) == 2*t.size {
			if b, err = hex.DecodeString(string(b)); err != nil {
				return malformed(t.name + " is not hex")
			}
		}
		if len(b) > 0 && len(b) != t.size {
			return malformed(t.name + " has the wrong size")
		}
	}
	return k, nil
}

// jwkString is a string member of the jwk, "" when absent or null.
func jwkString(jwk jsonObject, name string) (string, error) {
	if raw, ok := jwk.get(name); !ok || raw == "null" {
		return "", nil
	}
	s, _, err := optStringOK(jwk, name)
	return s, err
}

// jwkBytes is a base64url member of the jwk, decoded as go-jose decodes it.
// present is false when it is absent or null.
func jwkBytes(jwk jsonObject, name string) (b []byte, present bool) {
	s, err := jwkString(jwk, name)
	if raw, ok := jwk.get(name); !ok || raw == "null" || err != nil {
		return nil, false
	}
	b, _ = base64.RawURLEncoding.DecodeString(s) // looseB64 checked it
	return b, true
}

func ecKey(jwk jsonObject) (parsedKey, error) {
	crv, err := jwkString(jwk, "crv")
	if err != nil {
		return parsedKey{}, err
	}
	var curve elliptic.Curve
	switch crv {
	case "P-256":
		return p256Key(jwk)
	case "P-384":
		curve = elliptic.P384()
	case "P-521":
		curve = elliptic.P521()
	default:
		return parsedKey{}, fmt.Errorf("unsupported crv %q", crv)
	}
	x, okX := jwkBytes(jwk, "x")
	y, okY := jwkBytes(jwk, "y")
	if !okX || !okY {
		return parsedKey{}, errors.New("missing x or y")
	}
	size := (curve.Params().BitSize + 7) / 8
	if len(x) != size || len(y) != size {
		return parsedKey{}, errors.New("x or y has the wrong length")
	}
	point := append(append([]byte{4}, x...), y...)
	if _, err := ecdsa.ParseUncompressedPublicKey(curve, point); err != nil {
		return parsedKey{}, errors.New("x, y not on the curve")
	}
	return parsedKey{kind: keyOther}, nil
}

// p256Key builds a P-256 key from coordinates that are canonical base64url
// of exactly 32 bytes each; ecdsa.ParseUncompressedPublicKey refuses a
// point off the curve or a coordinate outside the field.
func p256Key(jwk jsonObject) (parsedKey, error) {
	xs, errX := jwkString(jwk, "x")
	ys, errY := jwkString(jwk, "y")
	if errX != nil || errY != nil {
		return parsedKey{}, errors.New("x or y is not a string")
	}
	if !present(jwk, "x") || !present(jwk, "y") {
		return parsedKey{}, errors.New("missing x or y")
	}
	const coord = 32
	if !canonicalB64(xs) || !canonicalB64(ys) {
		return parsedKey{}, errors.New("x or y is not canonical base64url")
	}
	if base64.RawURLEncoding.DecodedLen(len(xs)) != coord || base64.RawURLEncoding.DecodedLen(len(ys)) != coord {
		return parsedKey{}, errors.New("x or y has the wrong length")
	}
	point := make([]byte, 1+2*coord) // the key keeps it
	point[0] = 4
	_, _ = base64.RawURLEncoding.Decode(point[1:1+coord], stringBytes(xs))
	_, _ = base64.RawURLEncoding.Decode(point[1+coord:], stringBytes(ys))
	pub, err := ecdsa.ParseUncompressedPublicKey(elliptic.P256(), point)
	if err != nil {
		return parsedKey{}, errors.New("x, y not on the curve")
	}
	return parsedKey{kind: keyP256, ec: pub, ecPoint: point}, nil
}

func present(jwk jsonObject, name string) bool {
	raw, ok := jwk.get(name)
	return ok && raw != "null"
}

func okpKey(jwk jsonObject) (parsedKey, error) {
	crv, err := jwkString(jwk, "crv")
	if err != nil {
		return parsedKey{}, err
	}
	if crv != "Ed25519" {
		return parsedKey{}, fmt.Errorf("unsupported crv %q", crv)
	}
	xs, err := jwkString(jwk, "x")
	if err != nil || !present(jwk, "x") {
		return parsedKey{}, errors.New("missing x")
	}
	if !canonicalB64(xs) {
		return parsedKey{}, errors.New("x is not canonical base64url")
	}
	if base64.RawURLEncoding.DecodedLen(len(xs)) != ed25519.PublicKeySize {
		return parsedKey{}, errors.New("x has the wrong length")
	}
	pub := make(ed25519.PublicKey, ed25519.PublicKeySize)
	_, _ = base64.RawURLEncoding.Decode(pub, stringBytes(xs))
	if weakEd25519Key(pub) {
		return parsedKey{}, errors.New("low-order Ed25519 point")
	}
	return parsedKey{kind: keyEd25519, ed: pub}, nil
}

func rsaKey(jwk jsonObject) error {
	n, okN := jwkBytes(jwk, "n")
	e, okE := jwkBytes(jwk, "e")
	if !okN || !okE {
		return errors.New("missing n or e")
	}
	n = trimZeros(n)
	if bits := 8*len(n) - leadingZeroBits(n); bits > jose.MaxRSAModulusBits {
		return errors.New("modulus too large")
	}
	e = trimZeros(e)
	if len(e) > 8 || (len(e) == 8 && e[0]&0x80 != 0) {
		return errors.New("bad e")
	}
	var ev uint64
	for _, b := range e {
		ev = ev<<8 | uint64(b)
	}
	if ev < 2 {
		return errors.New("bad e")
	}
	return nil
}

func leadingZeroBits(n []byte) int {
	if len(n) == 0 {
		return 0
	}
	z := 0
	for b := n[0]; b&0x80 == 0; b <<= 1 {
		z++
	}
	return z
}

func akpKey(jwk jsonObject) error {
	alg, err := jwkString(jwk, "alg")
	if err != nil {
		return err
	}
	var params mldsa.Parameters
	switch alg {
	case "ML-DSA-44":
		params = mldsa.MLDSA44()
	case "ML-DSA-65":
		params = mldsa.MLDSA65()
	case "ML-DSA-87":
		params = mldsa.MLDSA87()
	default:
		return fmt.Errorf("unsupported AKP alg %q", alg)
	}
	pub, ok := jwkBytes(jwk, "pub")
	if !ok {
		return errors.New("missing pub")
	}
	if _, err := mldsa.NewPublicKey(params, pub); err != nil {
		return errors.New("invalid ML-DSA public key")
	}
	return nil
}

func contains(list []string, s string) bool {
	for _, x := range list {
		if x == s {
			return true
		}
	}
	return false
}

// b64url is the base64url alphabet's value of each byte, -1 outside it.
var b64url = func() (t [256]int8) {
	for i := range t {
		t[i] = -1
	}
	const alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"
	for i := 0; i < len(alphabet); i++ {
		t[alphabet[i]] = int8(i)
	}
	return t
}()

// canonicalB64 reports whether s is the one base64url encoding without
// padding of some byte string: alphabet characters only (no '=', no CR or
// LF), a length that is not 1 mod 4, and zero bits past the last byte.
func canonicalB64(s string) bool {
	for i := 0; i < len(s); i++ {
		if b64url[s[i]] < 0 {
			return false
		}
	}
	switch len(s) % 4 {
	case 1:
		return false
	case 2:
		return b64url[s[len(s)-1]]&0x0f == 0
	case 3:
		return b64url[s[len(s)-1]]&0x03 == 0
	}
	return true
}

// looseB64 reports whether Go's base64.RawURLEncoding (not Strict) decodes
// s, as go-jose decoded the jwk's members: CR and LF are skipped, the rest
// must be alphabet characters of a length not 1 mod 4.
func looseB64(s string) bool {
	n := 0
	for i := 0; i < len(s); i++ {
		switch c := s[i]; {
		case c == '\r' || c == '\n':
		case b64url[c] < 0:
			return false
		default:
			n++
		}
	}
	return n%4 != 1
}

// numbersFit reports whether every number in the valid JSON value s fits a
// float64, which decoding it into an interface{} requires.
func numbersFit(s string) bool {
	for i := 0; i < len(s); {
		switch c := s[i]; {
		case c == '"':
			i = stringEnd(s, i)
		case c == '-' || (c >= '0' && c <= '9'):
			j := i + 1
			for j < len(s) && strings.IndexByte("+-.eE0123456789", s[j]) >= 0 {
				j++
			}
			if _, err := strconv.ParseFloat(s[i:j], 64); err != nil {
				return false
			}
			i = j
		default:
			i++
		}
	}
	return true
}

// weakEd25519Key reports whether pub is one of the low-order Ed25519
// encodings Go's verifier accepts, which go-jose refuses as a key.
func weakEd25519Key(pub []byte) bool {
	var k [ed25519.PublicKeySize]byte
	copy(k[:], pub)
	_, weak := weakEd25519Keys[k]
	return weak
}

// weakEd25519Keys are go-jose's weakEd25519PublicKeys (v4.1.9, jwk.go).
var weakEd25519Keys = map[[ed25519.PublicKeySize]byte]struct{}{}

func init() {
	for _, h := range []string{
		"0000000000000000000000000000000000000000000000000000000000000000",
		"0000000000000000000000000000000000000000000000000000000000000080",
		"0100000000000000000000000000000000000000000000000000000000000000",
		"0100000000000000000000000000000000000000000000000000000000000080",
		"26e8958fc2b227b045c3f489f2ef98f0d5dfac05d3c63339b13802886d53fc05",
		"26e8958fc2b227b045c3f489f2ef98f0d5dfac05d3c63339b13802886d53fc85",
		"c7176a703d4dd84fba3c0b760d10670f2a2053fa2c39ccc64ec7fd7792ac037a",
		"c7176a703d4dd84fba3c0b760d10670f2a2053fa2c39ccc64ec7fd7792ac03fa",
		"ecffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff7f",
		"ecffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff",
		"edffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff7f",
		"edffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff",
		"eeffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff7f",
		"eeffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff",
	} {
		var k [ed25519.PublicKeySize]byte
		if _, err := hex.Decode(k[:], []byte(h)); err != nil {
			panic(err)
		}
		weakEd25519Keys[k] = struct{}{}
	}
}
