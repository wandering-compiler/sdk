package gen

import (
	"context"

	"github.com/wandering-compiler/sdk/go/core/grpcerr/internal/errcore"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

var answeredMD = metadata.Pairs(errcore.AnsweredHeader, "1")

// answered reports whether a call that ended with err must tell the client
// it was answered: an `UNAVAILABLE` not marked replay-safe.
func answered(err error) bool { return errcore.Answered(err) }

// MarkAnswered sets grpcerr.AnsweredHeader on a unary call's response when
// err is an `UNAVAILABLE` its handler returned (not marked
// grpcerr.ReplaySafe), so w17 clients do not replay the call. ctx is the
// context the server handed the interceptor. Without a gRPC server transport
// (an in-process call), or once headers were sent, there is nothing to set
// and nothing to do: such a response is not replayed anyway.
func MarkAnswered(ctx context.Context, err error) {
	if answered(err) {
		_ = grpc.SetHeader(ctx, answeredMD)
	}
}

// MarkAnsweredStream is [MarkAnswered] for a streaming call.
func MarkAnsweredStream(ss grpc.ServerStream, err error) {
	if answered(err) {
		_ = ss.SetHeader(answeredMD)
	}
}
