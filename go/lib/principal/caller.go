package principal

import (
	"context"
	"encoding/base64"
	"strings"
	"unsafe"

	"google.golang.org/protobuf/encoding/protowire"

	"github.com/wandering-compiler/sdk/go/internal/callmeta"
	"github.com/wandering-compiler/sdk/go/internal/mdview"
)

// authRespUserIDField is AuthResp.user_id's field number. Every auth
// response carries the caller's user id as field 2 by contract — the
// gateway's per-principal rate limit (restgw.PrincipalOf) and the request
// records (eventlog) read it the same way — so a tier that does not know
// the project's generated AuthResp type can still name the caller.
const authRespUserIDField = 2

// CallerUserID is the user id of the verified caller — field 2 of the
// gateway-stamped `x-w17-user` envelope — read without the project's
// AuthResp type. "" when the call carries no envelope (an `exclude_auth`
// method, a direct call that bypassed the gateway) or it does not parse.
//
// Prefer [UserID] in a handler that has the generated type: it also takes
// the `x-w17-scope-user_id` fast path. This one is for runtime code that is
// generic over projects, such as the batched writer naming the caller an
// accepted row's outcome is published to.
func CallerUserID(ctx context.Context) string {
	// The call's typed metadata holds the principal parsed once.
	if m := callmeta.Bound(ctx); m != nil {
		return m.Principal().UserID()
	}
	env, _ := mdview.Get(ctx, userMetadataKey)
	if env == "" {
		return ""
	}
	return userIDFromEnvelope(env)
}

// envelopeStackBuf is how many decoded envelope bytes [userIDFromEnvelope]
// scans on the stack. A stamped AuthResp — packed permission ids, two
// UUIDs, a device id, a few scope and label entries — is a few hundred
// bytes; a larger one is decoded on the heap exactly as before.
const envelopeStackBuf = 512

// userIDFromEnvelope is field 2 of the base64 (StdEncoding) envelope s, ""
// when s does not decode or the field is absent. It is
// base64.StdEncoding.DecodeString followed by [userIDField], without the
// decoded buffer's heap allocation: the bytes are only scanned, never
// retained (the returned id is a copy), so they live on the stack.
func userIDFromEnvelope(s string) string {
	var stack [envelopeStackBuf]byte
	var dst []byte
	if n := base64.StdEncoding.DecodedLen(len(s)); n <= len(stack) {
		dst = stack[:n]
	} else {
		dst = make([]byte, n)
	}
	// src is a read-only view of s's bytes instead of the []byte(s) copy
	// DecodeString makes: Decode only reads src and keeps no reference to
	// it, and nothing else holds this slice, so s is never written.
	src := unsafe.Slice(unsafe.StringData(s), len(s)) //nolint:gosec // G103: a read-only view of an immutable string (see above)
	n, err := base64.StdEncoding.Decode(dst, src)
	if err != nil {
		return ""
	}
	return userIDField(dst[:n])
}

// userIDField is field 2 of a marshalled auth response, "" when absent or
// unparsable.
func userIDField(b []byte) string {
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return ""
		}
		b = b[n:]
		if num == authRespUserIDField && typ == protowire.BytesType {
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

// CallerLabels are the verified caller's broadcast labels — the gateway's
// `w17-label-<name>` stamps on the incoming call, by name. nil when there
// are none. Each key keeps its first value, as [Label] reads it.
func CallerLabels(ctx context.Context) map[string]string {
	var out map[string]string
	mdview.Range(ctx, func(k, first string) bool {
		if !strings.HasPrefix(k, LabelKeyPrefix) {
			return true
		}
		name := k[len(LabelKeyPrefix):]
		if name == "" {
			return true
		}
		if out == nil {
			out = map[string]string{}
		}
		out[name] = first
		return true
	})
	return out
}
