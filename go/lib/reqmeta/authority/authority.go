// Package authority replaces the verified principal of a call's incoming
// request metadata. ONLY auth surfaces may use it — an auth plugin's
// handler that resolves the caller (resolve_user), the gateway's own auth
// layers — because what it writes, every later reader of the call believes:
// the user, the scopes, the data scope, the device. A business handler that
// needs to call on behalf of a user uses principal.ActAs (outgoing side)
// instead.
//
// It also holds the one other trust decision about request metadata: a
// server that believes its callers' system values (UnaryServerInterceptor).
//
// Nothing is mutated: each function returns a derived context carrying a
// new Meta built from the old one (copy-on-write); the parent context still
// reads what it read.
package authority

import (
	"context"
	"errors"

	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"

	"github.com/wandering-compiler/sdk/go/internal/callmeta"
)

// ErrNoUser refuses a principal without a user id.
var ErrNoUser = errors.New("authority: the principal names no user")

// ReplacePrincipal is ctx whose incoming metadata names authResp (a
// marshalled auth response) as the verified caller, with exactly scopes as
// its scopes: every relayed value (data scope, device, audience, host, …),
// scope and label the call carried is dropped first — principal.ActAs's
// rule, on the incoming side. Every other value (locale, trace, custom
// values, the transaction) is kept.
func ReplacePrincipal(ctx context.Context, authResp []byte, scopes map[string]string) (context.Context, error) {
	p := callmeta.PrincipalFromBytes(authResp)
	if p.UserID() == "" {
		return ctx, ErrNoUser
	}
	for n, v := range scopes {
		if !scopeName(n) || v == "" {
			return ctx, errors.New("authority: scope " + n + " is not a scope")
		}
		if n == "user_id" && v != p.UserID() {
			return ctx, errors.New("authority: scope user_id disagrees with the principal's user")
		}
	}
	return install(ctx, callmeta.Incoming(ctx).ReplacePrincipalIncoming(p, scopes)), nil
}

// DropPrincipal is ctx whose incoming metadata carries no principal:
// principal.Without's rule on the incoming side.
func DropPrincipal(ctx context.Context) context.Context {
	return install(ctx, callmeta.Incoming(ctx).WithoutPrincipal())
}

// install puts m on as the incoming metadata.
func install(ctx context.Context, m *callmeta.Meta) context.Context {
	return callmeta.WithIncoming(ctx, m)
}

func scopeName(n string) bool {
	if n == "" {
		return false
	}
	for _, r := range n {
		if (r < 'a' || r > 'z') && (r < '0' || r > '9') && r != '_' {
			return false
		}
	}
	return true
}

// WithoutOrgSelector is ctx whose incoming metadata carries no
// organization selector (w17-org): for an auth surface that resolves the
// caller for no particular organization (resolve_user).
func WithoutOrgSelector(ctx context.Context) context.Context {
	in := callmeta.Incoming(ctx)
	if in == nil || len(in.Values(callmeta.Org)) == 0 {
		return ctx
	}
	return install(ctx, in.Edit().Set(callmeta.Org).Meta())
}

// UnaryServerInterceptor is what every server the SDK builds does first
// with a call's metadata (service/runtime), for a gRPC server built without
// it — a plugin's own management server, a tunnel relay: the metadata the
// transport received parsed into the typed request metadata lib/reqmeta
// reads, and grpc-go's raw incoming side emptied. Install it first in the
// chain. It is a trust decision: the server believes its callers' system
// values as a tier believes its gateway's, so install it only on a server
// that trusted peers alone reach. A public surface installs nothing of the
// kind — it reads its client's metadata as untrusted input.
func UnaryServerInterceptor(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	return handler(callmeta.AdoptWire(ctx), req)
}

// StreamServerInterceptor is [UnaryServerInterceptor] for a stream.
func StreamServerInterceptor(srv any, ss grpc.ServerStream, _ *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
	if ctx := callmeta.AdoptWire(ss.Context()); ctx != ss.Context() {
		ss = adoptedStream{ServerStream: ss, ctx: ctx}
	}
	return handler(srv, ss)
}

type adoptedStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (s adoptedStream) Context() context.Context { return s.ctx }

// FromWire is the context a trusted server ([UnaryServerInterceptor])
// serves a call carrying md under: md parsed as a trusted tier's metadata
// into the incoming side. The same trust decision, for a server that
// receives metadata by other means than grpc-go's transport (and for a
// test standing in for one).
func FromWire(ctx context.Context, md metadata.MD) context.Context {
	return callmeta.WithIncoming(ctx, callmeta.Parse(md))
}
