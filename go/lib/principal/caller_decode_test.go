package principal

import (
	"bytes"
	"context"
	"encoding/base64"
	"strings"
	"testing"

	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/encoding/protowire"

	"github.com/wandering-compiler/sdk/go/internal/callmeta"
)

// callerUserIDFromEnvelopeV0 is CallerUserID's decode step as it was before
// the stack buffer: the reference the differential test and fuzz target
// hold CallerUserID to.
func callerUserIDFromEnvelopeV0(s string) string {
	raw, err := base64.StdEncoding.DecodeString(s)
	if err != nil {
		return ""
	}
	b := raw
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return ""
		}
		b = b[n:]
		if num == 2 && typ == protowire.BytesType {
			v, m := protowire.ConsumeBytes(b)
			if m < 0 {
				return ""
			}
			return string(v)
		}
		m := protowire.ConsumeFieldValue(num, typ, b)
		if m < 0 {
			return ""
		}
		b = b[m:]
	}
	return ""
}

// userIDFromEnvelope is CallerUserID over a context carrying the envelope
// s as its x-w17-user.
func userIDFromEnvelope(s string) string {
	return CallerUserID(callmeta.WithIncoming(context.Background(), callmeta.Parse(metadata.Pairs(userMetadataKey, s))))
}

// envelopeStackBuf is the size the decoder once kept on the stack: the
// corpus straddles it.
const envelopeStackBuf = 512

// typicalEnvelope is a stamped AuthResp of realistic size: packed
// permission ids, the user id, scopes, the session id, a label, a device id.
func typicalEnvelope(userID string) []byte {
	var perms []byte
	for i := 1; i <= 40; i++ {
		perms = protowire.AppendVarint(perms, uint64(i*7))
	}
	env := protowire.AppendTag(nil, 1, protowire.BytesType)
	env = protowire.AppendBytes(env, perms)
	env = protowire.AppendTag(env, 2, protowire.BytesType)
	env = protowire.AppendString(env, userID)
	for _, kv := range [][2]string{{"user_id", userID}, {"org_id", "7f1c2a9e-0b7d-4c33-9a51-2d6e8f40b1aa"}} {
		var entry []byte
		entry = protowire.AppendTag(entry, 1, protowire.BytesType)
		entry = protowire.AppendString(entry, kv[0])
		entry = protowire.AppendTag(entry, 2, protowire.BytesType)
		entry = protowire.AppendString(entry, kv[1])
		env = protowire.AppendTag(env, 3, protowire.BytesType)
		env = protowire.AppendBytes(env, entry)
	}
	env = protowire.AppendTag(env, 4, protowire.BytesType)
	env = protowire.AppendString(env, "0e3b8c55-1f2d-4e6a-8b7c-9d0e1f2a3b4c")
	env = protowire.AppendTag(env, 6, protowire.BytesType)
	env = protowire.AppendString(env, "5a6b7c8d-9e0f-4a1b-8c2d-3e4f5a6b7c8d")
	return env
}

func envelopeCorpus() []string {
	const uid = "3d2a1b0c-4e5f-4a6b-9c7d-8e9f0a1b2c3d"
	typ := typicalEnvelope(uid)
	big := append(protowire.AppendBytes(protowire.AppendTag(nil, 1, protowire.BytesType), bytes.Repeat([]byte{5}, 4*envelopeStackBuf)), typ...)
	field2 := func(b []byte) []byte {
		return protowire.AppendString(protowire.AppendTag(b, 2, protowire.BytesType), uid)
	}
	enc := base64.StdEncoding.EncodeToString
	out := []string{
		"", "=", "==", "A", "AA", "AA=", "AA==", "AAA=", "AAAA", "%%%", "QQ==QQ==", "QQ=", "QQ", "QR==", // padding / non-canonical
		"QUJD\nREVG", "QUJD\rREVG", " QUJD", "QUJD ", // newlines are skipped by Decode, spaces are not
		enc(typ), enc(typ[:len(typ)-1]), enc(typ[:len(typ)/2]), enc(typ[:1]),
		enc(big), enc(big[:len(big)-3]),
		enc(field2(nil)), enc(field2(bytes.Repeat([]byte{0}, 0))),
		enc([]byte{0xff, 0xff}), enc(protowire.AppendTag(nil, 2, protowire.VarintType)),
		base64.RawStdEncoding.EncodeToString(typ), base64.URLEncoding.EncodeToString(typ),
	}
	// Every length around the stack buffer's edge, valid and truncated.
	for size := envelopeStackBuf - 8; size <= envelopeStackBuf+8; size++ {
		pad := size - len(field2(nil)) - 3
		if pad < 0 {
			continue
		}
		b := protowire.AppendBytes(protowire.AppendTag(nil, 1, protowire.BytesType), bytes.Repeat([]byte{1}, pad))
		b = field2(b)
		out = append(out, enc(b), enc(b)[:len(enc(b))-1], strings.TrimRight(enc(b), "="))
	}
	return out
}

func TestUserIDFromEnvelopeMatchesV0(t *testing.T) {
	for _, s := range envelopeCorpus() {
		if got, want := userIDFromEnvelope(s), callerUserIDFromEnvelopeV0(s); got != want {
			t.Errorf("userIDFromEnvelope(%.40q…) = %q, v0 = %q", s, got, want)
		}
	}
	if got := userIDFromEnvelope(base64.StdEncoding.EncodeToString(typicalEnvelope("u-9"))); got != "u-9" {
		t.Fatalf("typical envelope: %q", got)
	}
}

func FuzzUserIDFromEnvelope(f *testing.F) {
	for _, s := range envelopeCorpus() {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		if got, want := userIDFromEnvelope(s), callerUserIDFromEnvelopeV0(s); got != want {
			t.Fatalf("userIDFromEnvelope(%q) = %q, v0 = %q", s, got, want)
		}
		// A valid encoding of the same bytes must agree too.
		e := base64.StdEncoding.EncodeToString([]byte(s))
		if got, want := userIDFromEnvelope(e), callerUserIDFromEnvelopeV0(e); got != want {
			t.Fatalf("encoded %q: %q, v0 = %q", s, got, want)
		}
	})
}

// CallerUserID reads the principal the call's typed metadata parsed once:
// no allocation at all (it was 4 — grpc-go's copy of the metadata and the
// returned id).
func TestCallerUserIDAllocCeiling(t *testing.T) {
	s := base64.StdEncoding.EncodeToString(typicalEnvelope("3d2a1b0c-4e5f-4a6b-9c7d-8e9f0a1b2c3d"))
	ctx := callmeta.WithIncoming(context.Background(), callmeta.Parse(metadata.Pairs(userMetadataKey, s)))
	if got := CallerUserID(ctx); got != "3d2a1b0c-4e5f-4a6b-9c7d-8e9f0a1b2c3d" {
		t.Fatalf("CallerUserID = %q", got)
	}
	if got := testing.AllocsPerRun(200, func() { _ = CallerUserID(ctx) }); got > 0 {
		t.Errorf("CallerUserID allocs = %v, ceiling 0", got)
	}
}
