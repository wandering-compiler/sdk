// Package callmetatest builds and reads a context's typed request metadata
// (internal/callmeta) in the shape of grpc-go's metadata API, for the SDK's
// tests: inside a w17 process a context carries no raw metadata, so a test
// that used to put raw metadata on a context, or read it back, does the
// same through the typed sides here.
package callmetatest

import (
	"context"

	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"

	"github.com/wandering-compiler/sdk/go/internal/callmeta"
)

// NewIncomingContext is ctx whose incoming side is md parsed as a trusted
// wire delivers it (what a tier's server or the in-process hop installs).
func NewIncomingContext(ctx context.Context, md metadata.MD) context.Context {
	return callmeta.WithIncoming(ctx, callmeta.Parse(md))
}

// NewOutgoingContext is ctx whose outgoing side is md.
func NewOutgoingContext(ctx context.Context, md metadata.MD) context.Context {
	return callmeta.WithOutgoing(ctx, callmeta.Parse(md))
}

// AppendToOutgoingContext is ctx with kv (key, value, …) appended to its
// outgoing side, as a trusted SDK writer appends.
func AppendToOutgoingContext(ctx context.Context, kv ...string) context.Context {
	ctx, _ = callmeta.EditOutgoing(ctx, func(b *callmeta.Builder) error {
		for i := 0; i+1 < len(kv); i += 2 {
			b.AppendWire(kv[i], kv[i+1])
		}
		return nil
	})
	return ctx
}

// FromIncomingContext is ctx's incoming side as raw metadata (a copy).
func FromIncomingContext(ctx context.Context) (metadata.MD, bool) {
	m := callmeta.Incoming(ctx)
	if m == nil {
		return nil, false
	}
	return m.MD().Copy(), true
}

// FromOutgoingContext is ctx's outgoing side as raw metadata (a copy).
func FromOutgoingContext(ctx context.Context) (metadata.MD, bool) {
	m := callmeta.Outgoing(ctx)
	if m == nil {
		return nil, false
	}
	return m.MD().Copy(), true
}

// Sent is what a call made with ctx sends (callmeta.ForHop: the outgoing
// side, the verified principal relayed, the call's trace context and
// chain) as raw metadata — what the wire's serializer writes and the
// in-process hop delivers. ok is false when it sends nothing.
func Sent(ctx context.Context) (metadata.MD, bool) {
	m := callmeta.ForHop(ctx)
	if m == nil {
		return nil, false
	}
	return m.MD().Copy(), true
}

// ValueFromIncomingContext is key's values on ctx's incoming side (a
// copy), nil when none.
func ValueFromIncomingContext(ctx context.Context, key string) []string {
	v := callmeta.Incoming(ctx).Lookup(key)
	if len(v) == 0 {
		return nil
	}
	return append([]string(nil), v...)
}

// ClientContext is the context a public edge's server (the rpc surface)
// serves a client's call under: md as grpc-go's raw incoming metadata,
// untrusted, read only through callmeta.ClientMD.
func ClientContext(ctx context.Context, md metadata.MD) context.Context {
	return metadata.NewIncomingContext(ctx, md)
}

// NewServer is grpc.NewServer with the SDK's server-side parse first in
// its chain (what service/runtime does outermost): a trusted tier's
// server, for a test standing one up by hand.
func NewServer(opts ...grpc.ServerOption) *grpc.Server {
	return grpc.NewServer(append([]grpc.ServerOption{
		grpc.ChainUnaryInterceptor(func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, h grpc.UnaryHandler) (any, error) {
			return h(callmeta.AdoptWire(ctx), req)
		}),
		grpc.ChainStreamInterceptor(func(srv any, ss grpc.ServerStream, _ *grpc.StreamServerInfo, h grpc.StreamHandler) error {
			return h(srv, adopted{ss, callmeta.AdoptWire(ss.Context())})
		}),
	}, opts...)...)
}

type adopted struct {
	grpc.ServerStream
	ctx context.Context
}

func (a adopted) Context() context.Context { return a.ctx }

// NewClient is grpc.NewClient with the SDK's client-side serializer (what
// every connection the SDK dials between tiers carries).
func NewClient(target string, opts ...grpc.DialOption) (*grpc.ClientConn, error) {
	return grpc.NewClient(target, append(callmeta.DialOptions(), opts...)...)
}
