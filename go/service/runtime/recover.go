package runtime

import (
	"context"
	"fmt"
	"runtime/debug"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	grpcerrgen "github.com/wandering-compiler/sdk/go/core/grpcerr/gen"
	"github.com/wandering-compiler/sdk/go/core/observx/obscore"
	"github.com/wandering-compiler/sdk/go/internal/callmeta"
)

// recoveryUnaryInterceptor is the process-wide gRPC panic net. It is
// installed first (outermost) in every [GRPCComponent]'s unary chain
// so it catches a panic in ANY downstream interceptor or handler —
// including a gRPC server not produced by grpcgen (a hand-written edge),
// which carries no per-handler `defer grpcerrgen.RecoverPanic`. For
// grpcgen handlers it is a harmless second line of defence.
//
// It is also where health calls leave the chain: see health.go.
//
// On panic it captures the value + stack, routes both through observx
// (Sentry + OTel active span, stderr fallback) tagged with the failing
// method, and returns a generic codes.Internal — the panic value never
// escapes to the client (no internal-state leakage). A panic is always
// "not noise" per quality.md §Sentry.
//
// Being outermost, it is also where the request gets its own error-tracker
// scope ([obscore.WithRequestScope]), so breadcrumbs recorded while serving
// it stay with it, and where the request is recorded for an error report to
// carry ([obscore.WithRequest]).
func recoveryUnaryInterceptor(
	ctx context.Context,
	req any,
	info *grpc.UnaryServerInfo,
	handler grpc.UnaryHandler,
) (resp any, err error) {
	// The call's incoming metadata parsed into the typed Meta the SDK reads
	// (internal/callmeta), and grpc-go's raw incoming side emptied: here,
	// outermost, before anything below reads the call.
	return recoveredUnary(callmeta.AdoptWire(ctx), req, info, handler)
}

// edgeRecoveryUnaryInterceptor is [recoveryUnaryInterceptor] for a public
// edge ([Config.PublicEdge]): its client's metadata is NOT adopted as a
// tier's trusted Meta. grpc-go's raw incoming side stays for the edge's own
// auth interceptor to read as untrusted input (principal.GatewayAuthMD,
// principal.SanitizeGatewayMD), and the incoming Meta is the one that
// interceptor installs after verifying the caller (principal.WithGatewayMD)
// — none before it, so a client's x-w17-user is never an envelope.
func edgeRecoveryUnaryInterceptor(
	ctx context.Context,
	req any,
	info *grpc.UnaryServerInfo,
	handler grpc.UnaryHandler,
) (resp any, err error) {
	return recoveredUnary(ctx, req, info, handler)
}

func recoveredUnary(
	ctx context.Context,
	req any,
	info *grpc.UnaryServerInfo,
	handler grpc.UnaryHandler,
) (resp any, err error) {
	ctx = obscore.WithRequestScope(ctx)
	defer func() {
		if r := recover(); r != nil {
			obscore.ReportError(ctx, fmt.Errorf("PANIC %s: %v\n%s", info.FullMethod, r, debug.Stack()))
			err = status.Errorf(codes.Internal, "%s: internal error", info.FullMethod)
		}
	}()
	if resp, ok, err := serveHealthUnary(ctx, req, info); ok {
		return resp, err
	}
	// The request, for an error reported while serving it to carry
	// (redacted, and only then encoded).
	if m, ok := req.(proto.Message); ok {
		ctx = obscore.WithRequest(ctx, info.FullMethod, m)
	}
	resp, err = handler(ctx, req)
	// An UNAVAILABLE the handler (or an interceptor) returned is its
	// answer, not a transport failure: the response carries a header so
	// a w17 client does not run the call again.
	grpcerrgen.MarkAnswered(ctx, err)
	return resp, err
}

// recoveryStreamInterceptor is the streaming counterpart of
// [recoveryUnaryInterceptor]: it recovers a panic raised on the
// handler's own goroutine for a streaming RPC. (Panics on goroutines
// the handler itself spawns are NOT visible here — those need their
// own recover at the spawn site.)
func recoveryStreamInterceptor(
	srv any,
	ss grpc.ServerStream,
	info *grpc.StreamServerInfo,
	handler grpc.StreamHandler,
) (err error) {
	return recoveredStream(srv, ss, callmeta.AdoptWire(ss.Context()), info, handler)
}

// edgeRecoveryStreamInterceptor is [edgeRecoveryUnaryInterceptor] for a
// stream: the client's metadata is left raw for the edge's auth.
func edgeRecoveryStreamInterceptor(
	srv any,
	ss grpc.ServerStream,
	info *grpc.StreamServerInfo,
	handler grpc.StreamHandler,
) (err error) {
	return recoveredStream(srv, ss, ss.Context(), info, handler)
}

func recoveredStream(
	srv any,
	ss grpc.ServerStream,
	ctx context.Context,
	info *grpc.StreamServerInfo,
	handler grpc.StreamHandler,
) (err error) {
	if ctx := obscore.WithRequestScope(ctx); ctx != ss.Context() {
		ss = scopedStream{ServerStream: ss, ctx: ctx}
	}
	defer func() {
		if r := recover(); r != nil {
			obscore.ReportError(ss.Context(), fmt.Errorf("PANIC %s: %v\n%s", info.FullMethod, r, debug.Stack()))
			err = status.Errorf(codes.Internal, "%s: internal error", info.FullMethod)
		}
	}()
	if ok, err := serveHealthStream(srv, ss, info); ok {
		return err
	}
	err = handler(srv, ss)
	grpcerrgen.MarkAnsweredStream(ss, err)
	return err
}

// scopedStream is a grpc.ServerStream whose context carries the request's
// own error-tracker scope.
type scopedStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (s scopedStream) Context() context.Context { return s.ctx }
