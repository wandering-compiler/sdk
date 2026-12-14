package dpop

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
)

// oldStrictObject is strictObject as it was before the single-pass scan
// (sdk 0d16588): the reference the new decoder must agree with.
func oldStrictObject(raw []byte) (map[string]json.RawMessage, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	tok, err := dec.Token()
	if err != nil {
		return nil, err
	}
	if d, ok := tok.(json.Delim); !ok || d != '{' {
		return nil, errors.New("not a JSON object")
	}
	out := make(map[string]json.RawMessage)
	for dec.More() {
		tok, err := dec.Token()
		if err != nil {
			return nil, err
		}
		key, ok := tok.(string)
		if !ok {
			return nil, errors.New("object key is not a string")
		}
		if _, dup := out[key]; dup {
			return nil, fmt.Errorf("duplicate key %q", key)
		}
		var val json.RawMessage
		if err := dec.Decode(&val); err != nil {
			return nil, err
		}
		out[key] = val
	}
	if _, err := dec.Token(); err != nil {
		return nil, err
	}
	if _, err := dec.Token(); err != io.EOF {
		return nil, errors.New("data after the JSON object")
	}
	return out, nil
}

// oldOptString is the old optStringPtr's verdict on one member.
func oldOptString(m map[string]json.RawMessage, key string) (string, bool, error) {
	raw, ok := m[key]
	if !ok {
		return "", false, nil
	}
	var s string
	if bytes.Equal(bytes.TrimSpace(raw), []byte("null")) || json.Unmarshal(raw, &s) != nil {
		return "", false, fmt.Errorf("%s is not a string", key)
	}
	return s, true, nil
}

var strictCorpus = []string{
	`{}`, ` { } `, `{"a":1}`, "{\n\t\"a\" : \"b\" ,\r\n \"c\":[1,{\"d\":\"}\"}]}\n",
	`{"alg":"ES256","typ":"dpop+jwt","jwk":{"kty":"EC","crv":"P-256","x":"AA","y":"BB"}}`,
	// refusals
	`{"a":1,"a":2}`, `{"a":1,"a":2}`, `{"a":1,"A":2}`, `{"a":1}{}`, `{"a":1} x`, `{"a":1`, `[1]`, `"s"`,
	`null`, ``, ` `, `{"a"}`, `{a:1}`, `{"a":1,}`, `{"a":tru}`, "\ufeff{}", `{"a":"\x01"}`,
	// names and values that need decoding
	`{"é":"x","é":"y"}`, `{"k\"ey":"v"}`, `{"a":"<>"}`, `{"a":"<&>"}`, "{\"a\":\"\xff\"}", "{\"\xff\":1,\"\xfe\":2}",
	`{"a":null,"b":true,"c":false,"d":-1.5e3,"e":"","f":{},"g":[]}`,
	`{"iat":0}`, `{"iat":-0}`, `{"iat":null}`, `{"iat":"1"}`, `{"iat":1e3}`, `{"iat":99999999999999999999}`, `{"iat":-12}`,
	`{"crit":["b64"],"b64":false}`,
}

// TestStrictObject_AgreesWithTheTokenDecoder: on every input the new decoder
// accepts what the old one accepted, with the same members and values, and
// refuses what it refused, with the same message.
func TestStrictObject_AgreesWithTheTokenDecoder(t *testing.T) {
	big := `{` + strings.Repeat(`"k":0,`, 0)
	for i := 0; i < 40; i++ {
		big += fmt.Sprintf(`"k%d":%d,`, i, i)
	}
	corpus := append([]string{big + `"k3":1}`, big + `"z":1}`}, strictCorpus...)
	for _, in := range corpus {
		checkStrictAgrees(t, []byte(in))
	}
}

func checkStrictAgrees(t *testing.T, in []byte) {
	t.Helper()
	want, werr := oldStrictObject(in)
	got, gerr := strictObject(in, nil)
	if (werr == nil) != (gerr == nil) || (werr != nil && werr.Error() != gerr.Error()) {
		t.Fatalf("%q: error %v, want %v", in, gerr, werr)
	}
	if werr != nil {
		return
	}
	if len(got) != len(want) {
		t.Fatalf("%q: %d members, want %d", in, len(got), len(want))
	}
	for _, m := range got {
		w, ok := want[m.name]
		if !ok || string(w) != m.raw {
			t.Fatalf("%q: member %q = %q, want %q", in, m.name, m.raw, w)
		}
		ws, wok, werr := oldOptString(want, m.name)
		gs, gok, gerr := optStringOK(got, m.name)
		if ws != gs || wok != gok || (werr == nil) != (gerr == nil) {
			t.Fatalf("%q: string %q = %q %v %v, want %q %v %v", in, m.name, gs, gok, gerr, ws, wok, werr)
		}
		var wi int64
		wierr := json.Unmarshal(w, &wi)
		gi, gierr := int64Member(m.raw)
		if (wierr == nil) != (gierr == nil) || (wierr == nil && wi != gi) {
			t.Fatalf("%q: int %q = %d %v, want %d %v", in, m.name, gi, gierr, wi, wierr)
		}
	}
}

func FuzzStrictObject(f *testing.F) {
	for _, s := range strictCorpus {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, in []byte) { checkStrictAgrees(t, in) })
}

// The refusals the strict decoding exists for, one by one.
func TestStrictObject_Refusals(t *testing.T) {
	for _, tc := range []struct{ in, want string }{
		{`{"alg":"a","alg":"b"}`, `duplicate key "alg"`},
		{`{"alg":"a","alg":"b"}`, `duplicate key "alg"`},
		{`{"a":1}{}`, "data after the JSON object"},
		{`[]`, "not a JSON object"},
	} {
		if _, err := strictObject([]byte(tc.in), nil); err == nil || err.Error() != tc.want {
			t.Errorf("%s: %v, want %q", tc.in, err, tc.want)
		}
	}
	// Names are exact: ALG is not alg.
	o, err := strictObject([]byte(`{"ALG":"ES256"}`), nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := o.get("alg"); ok {
		t.Error("ALG answered for alg")
	}
	// A duplicate past the scan's reach is still found.
	var b strings.Builder
	b.WriteString("{")
	for i := 0; i < 100; i++ {
		fmt.Fprintf(&b, `"m%d":0,`, i)
	}
	b.WriteString(`"m7":1}`)
	if _, err := strictObject([]byte(b.String()), nil); err == nil || err.Error() != `duplicate key "m7"` {
		t.Errorf("late duplicate: %v", err)
	}
}

// The checks on the header's own key: a private member in any case, and
// alg/typ by their exact names.
func TestCheckHeader_PrivateAndCriticalMembers(t *testing.T) {
	enc := func(h string) string { return base64.RawURLEncoding.EncodeToString([]byte(h)) + ".e30.sig" }
	jwk := `{"kty":"EC","crv":"P-256","x":"AA","y":"BB"`
	for _, tc := range []struct {
		h    string
		want error
	}{
		{`{"alg":"ES256","typ":"dpop+jwt","jwk":` + jwk + `,"d":"x"}}`, ErrBadKey},
		{`{"alg":"ES256","typ":"dpop+jwt","jwk":` + jwk + `,"Qi":"x"}}`, ErrBadKey},
		{`{"alg":"ES256","typ":"dpop+jwt","jwk":` + jwk + `,"kty":"EC"}}`, ErrBadKey},
		{`{"alg":"ES256","typ":"dpop+jwt","Jwk":` + jwk + `}}`, ErrBadKey},
		{`{"Alg":"ES256","typ":"dpop+jwt","jwk":` + jwk + `}}`, ErrBadAlg},
		{`{"alg":"ES256","typ":"dpop+jwt","typ":"dpop+jwt","jwk":` + jwk + `}}`, ErrMalformed},
	} {
		if _, err := checkHeader(enc(tc.h)); !errors.Is(err, tc.want) {
			t.Errorf("%s: %v, want %v", tc.h, err, tc.want)
		}
	}
	if _, err := checkHeader(enc(`{"alg":"ES256","typ":"dpop+jwt","jwk":` + jwk + `},"crit":["x"]}`)); err != nil {
		t.Errorf("crit is go-jose's to refuse, not the header check's: %v", err)
	}
}

// oldDPoPProofKey is dpopProofKey as code generated before codegen 0.3.1
// had it (examples/matrix-admin dpop_edge.go): the reference the header
// thumbprint must reproduce byte for byte.
func oldDPoPProofKey(proofs []string) string {
	if len(proofs) != 1 {
		return ""
	}
	seg, _, ok := strings.Cut(proofs[0], ".")
	if !ok {
		return ""
	}
	raw, err := base64.RawURLEncoding.DecodeString(seg)
	if err != nil {
		return ""
	}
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

var thumbHeaders = []string{
	`{"alg":"ES256","typ":"dpop+jwt","jwk":{"kty":"EC","crv":"P-256","x":"l8tFrhx-34tV3hRICRDY9zCkDlpBhF42UQUfWVAWBFs","y":"9VE4jf_Ok_o64zbTTlcuNJajHmt6v9TDVrU0CdvGRDA"}}`,
	`{"typ":"dpop+jwt","alg":"EdDSA","jwk":{"x":"11qYAYKxCrfVS_7TyWQHOg7hcvPapiMlrwIaaPcHURo","crv":"Ed25519","kty":"OKP"}}`,
	` { "jwk" : { "y" : "B" , "x" : "A" , "crv" : "P-256" , "kty" : "EC" } } `,
	`{"jwk":{"kty":"EC","crv":"P-256","x":"A\/B","y":"<&>"}}`,
	`{"jwk":{"kty":"EC","crv":"P-256","x":"é ","y":"\"q\""}}`,
	"{\"jwk\":{\"kty\":\"OKP\",\"crv\":\"Ed25519\",\"x\":\"\xff\"}}",
	`{"jwk":{"kty":"EC","crv":"P-256","x":"A"}}`,
	`{"jwk":{"kty":"EC","crv":"P-256","x":"A","y":null}}`,
	`{"jwk":{"kty":"EC","crv":1,"x":"A","y":"B"}}`,
	`{"jwk":{"kty":"RSA","n":"A","e":"AQAB"}}`,
	`{"jwk":{"kty":"ec","crv":"P-256","x":"A","y":"B"}}`,
	`{"jwk":{"crv":"P-256","x":"A","y":"B"}}`,
	`{"Jwk":{"kty":"OKP","crv":"Ed25519","x":"Z"},"jwk":{"kty":"EC","crv":"P-256","x":"A","y":"B"}}`,
	`{"jwk":{"kty":"EC","crv":"P-256","x":"A","y":"B"},"JWK":{"kty":"OKP","crv":"Ed25519","x":"Z"}}`,
	`{"JWK":{"kty":"OKP","crv":"Ed25519","x":"Z"}}`,
	`{"jwk":{"kty":"EC","crv":"P-256","x":"A","y":"B","extra":{"nested":[1,2]}}}`,
}

// TestHeaderThumbprint_MatchesTheGeneratedProofKey: for every header the
// strict decoder accepts, the thumbprint the verifier now derives from it
// is byte for byte the one generated code computed itself.
func TestHeaderThumbprint_MatchesTheGeneratedProofKey(t *testing.T) {
	for _, h := range thumbHeaders {
		checkThumbAgrees(t, h)
	}
}

func checkThumbAgrees(t *testing.T, h string) {
	t.Helper()
	proof := base64.RawURLEncoding.EncodeToString([]byte(h)) + ".e30.sig"
	want := oldDPoPProofKey([]string{proof})
	raw := []byte(h)
	ho, err := strictObject(raw, nil)
	if err != nil {
		return // refused before any binding is compared, then as now
	}
	var got string
	if rawJWK, ok := ho.get("jwk"); ok {
		jwk, err := strictObject([]byte(rawJWK), nil)
		if err != nil {
			return
		}
		got = headerThumbprint(ho, jwk, raw)
	} else {
		got = legacyHeaderThumbprint(raw)
	}
	if got != want {
		t.Fatalf("%s: thumbprint %q, want %q", h, got, want)
	}
	if p := proofHeaderThumbprint(proof); p != want {
		t.Fatalf("%s: proofHeaderThumbprint %q, want %q", h, p, want)
	}
}

func FuzzHeaderThumbprint(f *testing.F) {
	for _, h := range thumbHeaders {
		f.Add(h)
	}
	f.Fuzz(func(t *testing.T, h string) { checkThumbAgrees(t, h) })
}
