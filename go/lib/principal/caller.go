package principal

import (
	"context"
	"encoding/base64"
	"strings"

	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/encoding/protowire"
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
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return ""
	}
	vals := md.Get(userMetadataKey)
	if len(vals) == 0 || vals[0] == "" {
		return ""
	}
	raw, err := base64.StdEncoding.DecodeString(vals[0])
	if err != nil {
		return ""
	}
	return userIDField(raw)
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
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return nil
	}
	var out map[string]string
	for k, vs := range md {
		if len(vs) == 0 || !strings.HasPrefix(strings.ToLower(k), LabelKeyPrefix) {
			continue
		}
		name := k[len(LabelKeyPrefix):]
		if name == "" {
			continue
		}
		if out == nil {
			out = map[string]string{}
		}
		out[name] = vs[0]
	}
	return out
}
