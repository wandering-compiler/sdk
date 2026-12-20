package principal

import (
	"context"

	"github.com/wandering-compiler/sdk/go/internal/mdview"
)

// KindKey carries the principal kind: HOW the caller presented its
// credential, as the gateway decided it (`(w17.rest_api).principal_kinds`).
// The gateway writes it into the auth method's AuthReq.headers and onto every
// backend call it makes for an authenticated REST request; the relay
// ([ForwardToOutgoing]) carries it to the tiers behind the first. Like every
// `x-w17-` key it is gateway-owned: a client's copy is stripped at the edge.
const KindKey = "x-w17-principal-kind"

// The KindKey values.
const (
	// KindWeb is a browser web session: the token came from the gateway's
	// HttpOnly session cookie, presented beside the `W17-Client: web` header
	// and a DPoP proof signed by the browser's device key.
	KindWeb = "web"
	// KindBearer is an `Authorization: Bearer` or `Authorization: DPoP` token
	// a program presented itself. A session token and an API token are both
	// bearer: the gateway cannot tell them apart.
	KindBearer = "bearer"
	// KindBasic is `Authorization: Basic`.
	KindBasic = "basic"
	// KindAPIKey is a credential in a custom header (an auth method that
	// reads any header, TOKEN_TYPE_ANY).
	KindAPIKey = "api_key"
	// KindURLToken is a credential carried in the URL (an endpoint's
	// `credential` slot).
	KindURLToken = "url_token"
	// KindSchedule is a scheduled run of a CLI command ((w17.cli).schedule):
	// the deployment's scheduler started it, nobody presented a credential.
	// It carries no user (`x-w17-user` is absent, so [UserID] fails closed)
	// and the range the run holds: with organizations, one organization's
	// whole range (`x-w17-data-scope: org` and its id under every
	// organization scope); with schedule.once, no range at all. Only the
	// generated CLI's scheduled modes stamp it, on the private connection
	// of the bundle they run in — a gateway strips a client's copy like
	// every `x-w17-` key — and it grants nothing by itself: no scope guard,
	// ACL or bypass reads it. It is there so a handler, a subscriber and
	// the system events can tell a scheduled run from a person's request.
	// Never a declarable `principal_kinds` entry: [Kinds] leaves it out.
	KindSchedule = "schedule"
)

// Kinds returns every principal kind, in a fixed order. Codegen validates a
// declared `principal_kinds` list against it.
func Kinds() []string {
	return []string{KindWeb, KindBearer, KindBasic, KindAPIKey, KindURLToken}
}

// IsKind reports whether k is one of [Kinds].
func IsKind(k string) bool {
	switch k {
	case KindWeb, KindBearer, KindBasic, KindAPIKey, KindURLToken:
		return true
	}
	return false
}

// KindFrom returns the principal kind of the incoming request, "" when it
// carries none — an unauthenticated call, a surface that does not stamp one
// (gRPC, MCP, the admin), a project on an older codegen line, or a call that
// bypassed the gateway. A scheduled run reads as [KindSchedule]. An unknown
// value, or several, reads as "": a caller that decides by kind must fail
// closed on "".
//
//	if principal.KindFrom(ctx) != principal.KindWeb {
//	    return nil, status.Error(codes.PermissionDenied, "a browser session is required")
//	}
func KindFrom(ctx context.Context) string {
	v, n := mdview.Get(ctx, KindKey)
	if n != 1 || (!IsKind(v) && v != KindSchedule) {
		return ""
	}
	return v
}

// Scheduled reports whether the incoming call is (made on behalf of) a
// scheduled run of a CLI command ([KindSchedule]): the run itself, a tier it
// reached, or a subscriber of an event it emitted.
//
//	if principal.Scheduled(ctx) {
//	    // a sweep: no user to notify, the organization's range only
//	}
func Scheduled(ctx context.Context) bool { return KindFrom(ctx) == KindSchedule }
