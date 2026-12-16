package dpop

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"unsafe"
)

// jsonObject is one JSON object decoded by [strictObject]: its members in
// document order, each name decoded and each value the raw JSON text of
// the value. A proof's objects hold a handful of members, so lookups scan.
type jsonObject []jsonMember

type jsonMember struct {
	name string // decoded
	raw  string // the value's JSON text, without surrounding whitespace
}

// get is the raw value of the member named exactly name.
func (o jsonObject) get(name string) (string, bool) {
	for _, m := range o {
		if m.name == name {
			return m.raw, true
		}
	}
	return "", false
}

// strictObjectMembers is the members a caller's backing array holds before
// [strictObject] grows the slice onto the heap: a proof's header, jwk and
// claims hold eight members or fewer.
const strictObjectMembers = 8

// strictObject decodes one JSON object with exact, case-sensitive keys. It
// refuses duplicate keys (which encoding/json would resolve silently, last
// one winning) and anything after the object.
//
// The input is checked by json.Valid first, which accepts exactly one JSON
// value and whitespace around it. A valid object is then walked once in
// place: the member names and values are substrings of a read-only string
// view of raw itself (no copy), and a name is decoded by encoding/json only
// when it carries an escape or a non-ASCII byte. Anything else — invalid
// JSON, a value that is not an object — takes [strictObjectTokens], the
// token-by-token decoder this replaced, so every refusal and its message
// stay what they were.
//
// The members go into backing while they fit ([strictObjectMembers]); a
// larger object grows the slice onto the heap exactly as append does, so it
// is decoded, checked and refused as any other. backing may be nil.
//
// Ownership: the returned names and values alias raw. raw MUST be a buffer
// the caller has just created — a base64 decode's output — that is never
// written again, never pooled and never handed out for writing, for as long
// as the result or any string taken from it lives. Then the bytes json.Valid
// and the scan checked are the bytes every later use reads: nothing can
// change them in between. No exported API passes a caller's buffer here: the
// verifier's inputs are strings, and every call site decodes them into a
// fresh buffer first.
func strictObject(raw []byte, backing *[strictObjectMembers]jsonMember) (jsonObject, error) {
	if !json.Valid(raw) {
		return strictObjectTokens(raw)
	}
	// A read-only view of raw: sound under the ownership rule above (raw is
	// never written while the view or a substring of it lives). json.Valid
	// accepted raw, so it is not empty.
	s := unsafe.String(unsafe.SliceData(raw), len(raw)) //nolint:gosec // G103: read-only view of a buffer its caller owns and never writes (see above)
	i := skipSpace(s, 0)
	if s[i] != '{' {
		return strictObjectTokens(raw)
	}
	i = skipSpace(s, i+1)
	var out jsonObject
	if backing != nil {
		out = backing[:0]
	}
	if s[i] == '}' {
		return out, nil
	}
	// A proof's objects are small and a scan finds a duplicate; a large
	// object (MaxProofBytes allows a thousand members) gets a set, so the
	// check never grows with the square of the members.
	var seen map[string]struct{}
	for {
		end := stringEnd(s, i)
		name, err := decodeName(s[i:end])
		if err != nil {
			return nil, err
		}
		if seen == nil && len(out) == 16 {
			seen = make(map[string]struct{}, 64)
			for _, m := range out {
				seen[m.name] = struct{}{}
			}
		}
		if seen != nil {
			if _, dup := seen[name]; dup {
				return nil, fmt.Errorf("duplicate key %q", name)
			}
			seen[name] = struct{}{}
		} else {
			for _, m := range out {
				if m.name == name {
					return nil, fmt.Errorf("duplicate key %q", name)
				}
			}
		}
		i = skipSpace(s, end)
		i = skipSpace(s, i+1) // the colon
		vend := valueEnd(s, i)
		out = append(out, jsonMember{name: name, raw: s[i:vend]})
		i = skipSpace(s, vend)
		if s[i] == '}' {
			return out, nil
		}
		i = skipSpace(s, i+1) // the comma
	}
}

// subBytes is s as the sub-slice of buf it is a substring of — the bytes a
// member's raw value read from buf by [strictObject] — capped so that an
// append to it can never write into buf. It is nil when s does not lie
// within buf (a value [strictObjectTokens] decoded into a copy); the caller
// then copies s.
func subBytes(buf []byte, s string) []byte {
	if len(s) == 0 || len(buf) == 0 {
		return nil
	}
	base := uintptr(unsafe.Pointer(unsafe.SliceData(buf))) //nolint:gosec // G103: an address compared, never turned back into a pointer
	p := uintptr(unsafe.Pointer(unsafe.StringData(s)))     //nolint:gosec // G103: an address compared, never turned back into a pointer
	if p < base || p-base > uintptr(len(buf)) || uintptr(len(s)) > uintptr(len(buf))-(p-base) {
		return nil
	}
	off := int(p - base)
	return buf[off : off+len(s) : off+len(s)]
}

// memberBytes is the raw value of the member named key as bytes of buf, the
// buffer o was decoded from: a sub-slice of buf, never a copy, when the
// value lies within it.
func (o jsonObject) memberBytes(buf []byte, key string) ([]byte, bool) {
	raw, ok := o.get(key)
	if !ok {
		return nil, false
	}
	if b := subBytes(buf, raw); b != nil {
		return b, true
	}
	return []byte(raw), true
}

// strictObjectTokens is strictObject for the inputs json.Valid refuses or
// that are not an object: the decoder, token by token, that names the
// refusal.
func strictObjectTokens(raw []byte) (jsonObject, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	tok, err := dec.Token()
	if err != nil {
		return nil, err
	}
	if d, ok := tok.(json.Delim); !ok || d != '{' {
		return nil, errors.New("not a JSON object")
	}
	var out jsonObject
	seen := map[string]struct{}{}
	for dec.More() {
		tok, err := dec.Token()
		if err != nil {
			return nil, err
		}
		key, ok := tok.(string)
		if !ok {
			return nil, errors.New("object key is not a string")
		}
		if _, dup := seen[key]; dup {
			return nil, fmt.Errorf("duplicate key %q", key)
		}
		seen[key] = struct{}{}
		var val json.RawMessage
		if err := dec.Decode(&val); err != nil {
			return nil, err
		}
		out = append(out, jsonMember{name: key, raw: string(val)})
	}
	if _, err := dec.Token(); err != nil { // the closing brace
		return nil, err
	}
	if _, err := dec.Token(); err != io.EOF {
		return nil, errors.New("data after the JSON object")
	}
	return out, nil
}

// skipSpace is the index of the first byte at or after i that is not JSON
// whitespace.
func skipSpace(s string, i int) int {
	for i < len(s) {
		switch s[i] {
		case ' ', '\t', '\n', '\r':
			i++
		default:
			return i
		}
	}
	return i
}

// stringEnd is the index just past the JSON string starting at s[i] (its
// opening quote). s is valid JSON.
func stringEnd(s string, i int) int {
	for i++; i < len(s); i++ {
		switch s[i] {
		case '\\':
			i++ // the escaped byte; \uXXXX's hex digits are plain bytes
		case '"':
			return i + 1
		}
	}
	return len(s)
}

// valueEnd is the index just past the JSON value starting at s[i]. s is
// valid JSON.
func valueEnd(s string, i int) int {
	switch s[i] {
	case '"':
		return stringEnd(s, i)
	case '{', '[':
		depth := 0
		for i < len(s) {
			switch s[i] {
			case '"':
				i = stringEnd(s, i)
				continue
			case '{', '[':
				depth++
			case '}', ']':
				depth--
				if depth == 0 {
					return i + 1
				}
			}
			i++
		}
		return len(s)
	default: // a number or a literal
		for i < len(s) {
			switch s[i] {
			case ',', '}', ']', ' ', '\t', '\n', '\r':
				return i
			}
			i++
		}
		return len(s)
	}
}

// plainString reports whether the JSON string q (quotes included) holds no
// escape and only printable ASCII: its value is then q without the quotes.
func plainString(q string) bool {
	if len(q) < 2 || q[0] != '"' || q[len(q)-1] != '"' {
		return false
	}
	for i := 1; i < len(q)-1; i++ {
		if c := q[i]; c == '\\' || c == '"' || c < 0x20 || c > 0x7e {
			return false
		}
	}
	return true
}

// decodeName decodes an object member's name (q, quotes included) as
// encoding/json's decoder does.
func decodeName(q string) (string, error) {
	if plainString(q) {
		return q[1 : len(q)-1], nil
	}
	var name string
	if err := json.Unmarshal([]byte(q), &name); err != nil {
		return "", err
	}
	return name, nil
}

// optString reads an optional string member; absent gives "", any other JSON
// type an error.
func optString(o jsonObject, key string) (string, error) {
	v, ok, err := optStringOK(o, key)
	if err != nil || !ok {
		return "", err
	}
	return v, nil
}

// optStringOK reads an optional string member: ok is false when it is
// absent; a member that is not a string (null included) is an error.
func optStringOK(o jsonObject, key string) (string, bool, error) {
	raw, ok := o.get(key)
	if !ok {
		return "", false, nil
	}
	if plainString(raw) {
		return raw[1 : len(raw)-1], true, nil
	}
	var s string
	if raw == "null" || raw == "" || raw[0] != '"' || json.Unmarshal([]byte(raw), &s) != nil {
		return "", false, fmt.Errorf("%s is not a string", key)
	}
	return s, true, nil
}

// int64Member decodes an integer member's raw value as json.Unmarshal into
// an int64 does (null leaves it 0).
func int64Member(raw string) (int64, error) {
	if digits := strings.TrimPrefix(raw, "-"); digits != "" && strings.Trim(digits, "0123456789") == "" && (digits == "0" || digits[0] != '0') {
		if n, err := strconv.ParseInt(raw, 10, 64); err == nil {
			return n, nil
		}
	}
	var n int64
	err := json.Unmarshal([]byte(raw), &n)
	return n, err
}

// headerThumbprint is the RFC 7638 thumbprint of the `jwk` in a proof's
// header as the header writes it: the required members of an EC or OKP key,
// in lexicographic order, each value re-encoded by encoding/json. ""
// when the key has no usable kty or a required member is not a string.
//
// It is the binding of a caller that has none of its own yet and asks only
// whether the proof is good ([Request.BindingFromProof]): the verifier then
// compares it with the thumbprint of the key it checks the signature with,
// so a proof whose header names one key and is signed by another is
// refused. h is the strictly decoded header, jwk its decoded `jwk`.
//
// The result is byte for byte what code generated before codegen 0.3.1
// computed itself from the header with encoding/json (dpopProofKey); a
// header that also has a member named jwk in another letter case is
// computed exactly that way ([legacyHeaderThumbprint]), since encoding/json
// matched the name case-insensitively.
func headerThumbprint(h, jwk jsonObject, header []byte) string {
	if legacyJWKMember(h) {
		return legacyHeaderThumbprint(header)
	}
	var members []string
	kty, _ := jwk.get("kty")
	switch kty {
	case `"EC"`:
		members = []string{"crv", "kty", "x", "y"}
	case `"OKP"`:
		members = []string{"crv", "kty", "x"}
	default:
		// "EC" or "OKP" written with an escape decodes to the same name.
		if s, ok, err := optStringOK(jwk, "kty"); err == nil && ok {
			switch s {
			case "EC":
				members = []string{"crv", "kty", "x", "y"}
			case "OKP":
				members = []string{"crv", "kty", "x"}
			}
		}
		if members == nil {
			return ""
		}
	}
	var buf [256]byte
	b := append(buf[:0], '{')
	for i, m := range members {
		raw, ok := jwk.get(m)
		if !ok {
			return ""
		}
		if i > 0 {
			b = append(b, ',')
		}
		b = append(b, '"')
		b = append(b, m...)
		b = append(b, '"', ':')
		if plainString(raw) && !strings.ContainsAny(raw, "<>&") {
			// encoding/json writes such a string back exactly as it is.
			b = append(b, raw...)
			continue
		}
		var s string
		if raw == "" || raw[0] != '"' || json.Unmarshal([]byte(raw), &s) != nil {
			return ""
		}
		enc, _ := json.Marshal(s)
		b = append(b, enc...)
	}
	b = append(b, '}')
	sum := sha256.Sum256(b)
	var enc [thumbprintLen]byte
	base64.RawURLEncoding.Encode(enc[:], sum[:])
	return string(enc[:])
}

// legacyJWKMember reports whether the header h has a member named jwk in
// another letter case, which encoding/json matched case-insensitively: its
// thumbprint is [legacyHeaderThumbprint]'s.
func legacyJWKMember(h jsonObject) bool {
	for _, m := range h {
		if m.name != "jwk" && strings.EqualFold(m.name, "jwk") {
			return true
		}
	}
	return false
}

// thumbprintLen is the length of an RFC 7638 SHA-256 thumbprint, base64url
// without padding.
const thumbprintLen = 43

// legacyHeaderThumbprint is how generated code computed the header's
// thumbprint before codegen 0.3.1, kept for the one header shape
// [headerThumbprint] cannot reproduce from the strict decode.
func legacyHeaderThumbprint(raw []byte) string {
	var h struct {
		JWK map[string]any `json:"jwk"`
	}
	if json.Unmarshal(raw, &h) != nil || h.JWK == nil {
		return ""
	}
	var members []string
	switch h.JWK["kty"] {
	case "EC":
		members = []string{"crv", "kty", "x", "y"}
	case "OKP":
		members = []string{"crv", "kty", "x"}
	default:
		return ""
	}
	var b strings.Builder
	b.WriteByte('{')
	for i, m := range members {
		s, ok := h.JWK[m].(string)
		if !ok {
			return ""
		}
		k, _ := json.Marshal(m)
		val, _ := json.Marshal(s)
		if i > 0 {
			b.WriteByte(',')
		}
		b.Write(k)
		b.WriteByte(':')
		b.Write(val)
	}
	b.WriteByte('}')
	sum := sha256.Sum256([]byte(b.String()))
	return base64.RawURLEncoding.EncodeToString(sum[:])
}

// proofHeaderThumbprint is [headerThumbprint] of a compact proof's header,
// decoded here: "" when the header does not decode.
func proofHeaderThumbprint(proof string) string {
	seg, _, ok := strings.Cut(proof, ".")
	if !ok {
		return ""
	}
	// raw is this function's own decode output, written by nobody after
	// it: strictObject may alias it (its ownership rule), and the jwk
	// decoded from a sub-slice of it too.
	raw, err := base64.RawURLEncoding.DecodeString(seg)
	if err != nil {
		return ""
	}
	var hb, jb [strictObjectMembers]jsonMember
	h, err := strictObject(raw, &hb)
	if err != nil {
		return ""
	}
	rawJWK, ok := h.memberBytes(raw, "jwk")
	if !ok {
		return legacyHeaderThumbprint(raw)
	}
	jwk, err := strictObject(rawJWK, &jb)
	if err != nil {
		return ""
	}
	return headerThumbprint(h, jwk, raw)
}
