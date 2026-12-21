package principal

import (
	"context"
	"strings"

	"github.com/wandering-compiler/sdk/go/internal/callmeta"
	"github.com/wandering-compiler/sdk/go/internal/mdview"
)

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

// CallerHasPermission reports whether the verified caller holds the
// permission with that id — field 1 of the gateway-stamped `x-w17-user`
// envelope (`repeated int32 permission_ids = 1`, fixed by contract like
// user_id = 2: every auth plugin's AuthResp keeps both field numbers).
// Read without the project's AuthResp type, for generated code that checks
// a security-contract transition's `permission` in the storage tier and the
// business wrapper.
//
// The value comes from the envelope the gateway stamped after it verified
// the credential; the gateway strips every `x-w17-*` key a client sends
// ([SanitizeGatewayMD]), so a client cannot supply it. Fails closed: no
// envelope (an `exclude_auth` method, a direct call around the gateway) or
// one that does not parse holds no permission. The id is domain-local, like
// every ACL id (the domain's acl lock).
func CallerHasPermission(ctx context.Context, id int32) bool {
	return callmeta.Incoming(ctx).Principal().HasPermission(id)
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
