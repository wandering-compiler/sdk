package principal

import (
	"context"
	"strings"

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
	return callmeta.Incoming(ctx).Principal().UserID()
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
