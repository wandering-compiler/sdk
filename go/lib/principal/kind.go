package principal

import (
	"context"

	"google.golang.org/grpc/metadata"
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
// bypassed the gateway. An unknown value, or several, reads as "": a caller
// that decides by kind must fail closed on "".
//
//	if principal.KindFrom(ctx) != principal.KindWeb {
//	    return nil, status.Error(codes.PermissionDenied, "a browser session is required")
//	}
func KindFrom(ctx context.Context) string {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return ""
	}
	v := md.Get(KindKey)
	if len(v) != 1 || !IsKind(v[0]) {
		return ""
	}
	return v[0]
}
