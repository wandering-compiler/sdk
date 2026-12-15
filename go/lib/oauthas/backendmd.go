package oauthas

import (
	"context"

	"github.com/wandering-compiler/sdk/go/lib/reqmd"
)

// The metadata keys a [Backend] call carries about the caller: its address
// and user agent as the REST edge forwards them, and the key a DPoP proof
// was verified with.
const (
	ForwardedForKey       = "x-forwarded-for"
	ForwardedUserAgentKey = "x-forwarded-user-agent"
	DPoPThumbprintKey     = "x-w17-dpop-jkt"
)

// BackendContext is ctx carrying what the auth plugin records of the caller
// of one [Backend] call — clientAddr, userAgent and the DPoP thumbprint, each
// only when set — as the call's outgoing gRPC metadata, built once through
// lib/reqmd and sized for the three keys. Every value is the server's own
// reading (the address behind the trusted proxies, the User-Agent header, a
// verified proof's key): no key is ever taken from the request, so a client
// cannot reach the backend with a reserved one (x-w17-*, w17-label-*).
//
// The wire is the one the generated adapter wrote by hand: the endpoints run
// outside the API chain, so ctx carries no request metadata and no outgoing
// metadata of its own, and the call carries exactly these keys. A context
// that does carry a pending request (a future mount inside the chain) gets
// the request's metadata and call-scoped keys in front of them, as every
// other backend call of the gateway does.
func BackendContext(ctx context.Context, clientAddr, userAgent, thumbprint string) context.Context {
	b := reqmd.NewBuilder(ctx, 3)
	if clientAddr != "" {
		b.Set(ForwardedForKey, clientAddr)
	}
	if userAgent != "" {
		b.Set(ForwardedUserAgentKey, userAgent)
	}
	if thumbprint != "" {
		b.Set(DPoPThumbprintKey, thumbprint)
	}
	return b.Attach(ctx)
}
