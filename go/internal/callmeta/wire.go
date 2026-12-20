package callmeta

import (
	"context"

	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

// The wire codec: the only place request metadata exists as grpc-go's raw
// metadata.MD inside a w17 process.

// toWire is ctx as the client transport is to send it: grpc-go's outgoing
// metadata set to exactly [ForHop]'s serialization, REPLACING any raw
// outgoing metadata ctx carries — nothing but the typed Meta crosses an
// SDK-dialed hop, so a key nobody validated (a raw write the SDK did not
// make) never reaches the next tier, and the verified principal crosses as
// the incoming side carries it.
func toWire(ctx context.Context) context.Context {
	return metadata.NewOutgoingContext(ctx, ForHop(ctx).MD())
}

// UnaryClientInterceptor serializes the hop's typed metadata onto the
// call ([toWire]): the one client-side serializer of every connection the
// SDK dials between tiers (core/grpcx, lib/privatesurface,
// lib/grpcclient).
func UnaryClientInterceptor(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
	return invoker(toWire(ctx), method, req, reply, cc, opts...)
}

// StreamClientInterceptor is [UnaryClientInterceptor] for a stream.
func StreamClientInterceptor(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
	return streamer(toWire(ctx), desc, cc, method, opts...)
}

// DialOptions installs the serializer on a connection, as its first
// interceptors.
func DialOptions() []grpc.DialOption {
	return []grpc.DialOption{
		grpc.WithChainUnaryInterceptor(UnaryClientInterceptor),
		grpc.WithChainStreamInterceptor(StreamClientInterceptor),
	}
}

// toExternal is ctx as a call to ANOTHER deployment's public surface is
// to be sent (a program's client of a gateway, a service account calling
// another domain's gateway with its own credential): the caller's own
// outgoing Meta written over whatever raw outgoing metadata the program
// set itself, and nothing relayed — the verified principal of the call
// being served is this deployment's, never a remote gateway's to read (it
// would drop it anyway). The far side is a public edge, which parses all
// of it as untrusted input.
func toExternal(ctx context.Context) context.Context {
	out := hop(ctx, false)
	if out.Empty() {
		return ctx
	}
	md, _ := metadata.FromOutgoingContext(ctx)
	return metadata.NewOutgoingContext(ctx, out.AppendMD(md))
}

// External is what a call made with ctx sends to another deployment's
// public surface, as a new metadata map (nil when nothing): [toExternal]
// without the raw outgoing metadata.
func External(ctx context.Context) metadata.MD {
	out := hop(ctx, false)
	if out.Empty() {
		return nil
	}
	return out.MD().Copy()
}

// ExternalDialOptions installs [toExternal] on a connection to another
// deployment's public surface.
func ExternalDialOptions() []grpc.DialOption {
	return []grpc.DialOption{
		grpc.WithChainUnaryInterceptor(func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
			return invoker(toExternal(ctx), method, req, reply, cc, opts...)
		}),
		grpc.WithChainStreamInterceptor(func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
			return streamer(toExternal(ctx), desc, cc, method, opts...)
		}),
	}
}

// AdoptWire is a trusted tier's served context: the metadata grpc-go's
// server transport received parsed into the incoming Meta, and grpc-go's
// raw incoming side replaced by an empty one, so nothing reads the call's
// metadata other than through the Meta. ctx itself when grpc-go carries no
// incoming metadata, or an empty one (an in-process callee: its Meta is
// installed already; a context this already adopted). Called by the
// outermost server interceptor (service/runtime), before anything else
// reads the call.
func AdoptWire(ctx context.Context) context.Context {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok || len(md) == 0 {
		return ctx
	}
	// md is grpc-go's copy, this call's own: the Meta keeps its lists.
	return WithIncoming(metadata.NewIncomingContext(ctx, metadata.MD{}), parse(md, false))
}

// ClientMD is the metadata a public edge's client sent (grpc-go's incoming
// metadata of the rpc surface's call, a copy), UNTRUSTED: read only to
// parse it as untrusted input (ParseUntrusted) or to take the client's
// credentials for the gateway's own verification. ok is false when there
// is none.
func ClientMD(ctx context.Context) (metadata.MD, bool) {
	return metadata.FromIncomingContext(ctx)
}

// ClientValues is key's (lower-case) values as the call's client sent
// them, nil when none: grpc-go's raw incoming metadata where it is still
// there (a public edge's server, which parses nothing as trusted), else
// the incoming Meta (a tier's server, whose raw side was parsed and
// emptied; an in-process callee). For a transport fact read the same on
// either kind of server — the user agent, x-forwarded-for, which the
// caller weighs against its trusted proxies — never for a value the SDK
// trusts.
func ClientValues(ctx context.Context, key string) []string {
	if v := metadata.ValueFromIncomingContext(ctx, key); len(v) > 0 {
		return v
	}
	return Incoming(ctx).Lookup(key)
}

// TakeClientValues is ctx without the (lower-case) key in the metadata a
// public edge's client sent, and the values it carried (nil when none):
// for a credential the edge consumes itself before anything else reads
// the call (lib/envgate's w17-basic-auth), so no later reader — the
// edge's untrusted parse, its auth method's input, a handler, a backend —
// ever sees it. ctx itself when the key is absent. Only grpc-go's raw
// incoming side holds a client's metadata: a tier's server parsed and
// emptied it ([AdoptWire]), and its callers' values are never taken here.
func TakeClientValues(ctx context.Context, key string) (context.Context, []string) {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return ctx, nil
	}
	vals := md.Get(key)
	if len(vals) == 0 {
		return ctx, nil
	}
	// md is grpc-go's copy, this call's own: deleting from it changes no
	// other reader's view.
	md.Delete(key)
	return metadata.NewIncomingContext(ctx, md), vals
}
