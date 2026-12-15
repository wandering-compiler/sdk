package batchwrite

import (
	"context"
	"errors"
	"log"
	"strings"
	"sync/atomic"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/wandering-compiler/sdk/go/lib/principal"
	w17pb "github.com/wandering-compiler/sdk/go/pb/w17"
)

// Publish sends one accepted row's outcome: written true → the
// `w17.written` event, false → `w17.failed`. The generated handler passes
// eventbus.PublishWriteOutcome over the storage bundle's dispatcher and the
// domain's events hub channel.
type Publish func(ctx context.Context, written bool, out *w17pb.WriteOutcome) error

// OutcomePublishTimeout is one outcome's share of its batch's publish
// budget ([Config.Outcome]'s publishCtx).
const OutcomePublishTimeout = 10 * time.Second

// Caller is who an accepted row's outcome is for — the verified caller's
// user id and broadcast labels, as the gateway stamped them on the call.
// The generated handler puts them on the [Row] it accepts.
func Caller(ctx context.Context) (user string, labels map[string]string) {
	return principal.CallerUserID(ctx), principal.CallerLabels(ctx)
}

// Outcomes is the [Config.Outcome] of an `ack: ACK_ON_ACCEPT` method: it
// turns a row's result into a [w17pb.WriteOutcome] — the row's id, its
// caller (User, Labels), and for a failure the code, message and detail
// code its caller would have been answered after the commit (wrap is the
// same grpcerrgen.Wrap the single-row method maps database errors with,
// given the accepting call's context, so the message is in its caller's
// language) — and publishes it.
//
// A publish that fails is counted (`w17.batchwrite.outcomes`, published =
// false) and logged; the row is written either way. The caller recovers an
// outcome it never received by sending the same row again: an identical
// row is answered written.
//
// Each row's publish is its own: one that fails is counted and logged, and
// the next row is published regardless. They share publishCtx, the batch's
// deadline ([Config.Outcome]).
func Outcomes(method string, publish Publish, wrap func(ctx context.Context, err error) error) func(callCtx, publishCtx context.Context, r Row, err error) {
	inst := newOutcomeInstruments(method)
	var lost atomic.Int64
	return func(callCtx, publishCtx context.Context, r Row, err error) {
		out := &w17pb.WriteOutcome{Method: method, Id: r.Key, User: r.User, Labels: r.Labels}
		if err != nil {
			st := status.Convert(outcomeStatus(callCtx, method, err, wrap))
			out.Code = codeName(st.Code())
			out.Message = st.Message()
			for _, d := range st.Details() {
				if ed, ok := d.(*w17pb.ErrorDetail); ok && ed.GetCode() != "" {
					out.Reason = ed.GetCode()
					break
				}
			}
		}
		perr := publish(publishCtx, err == nil, out)
		inst.add(err == nil, perr == nil)
		if perr != nil {
			// One line for the first loss, then one per power of two: an
			// outage loses every outcome alike.
			if n := lost.Add(1); n&(n-1) == 0 {
				log.Printf("batchwrite %s: the outcome of row %s was not published (%d lost so far): %v", method, r.Key, n, perr)
			}
		}
	}
}

// outcomeStatus is the error an accepted row's caller would have been
// answered with `ack: ACK_AFTER_COMMIT`. There is no caller context left:
// a shutdown that gave up on the row, or a flush that ran out of time, is
// UNAVAILABLE — not stored, safe to send again.
func outcomeStatus(ctx context.Context, method string, err error, wrap func(context.Context, error) error) error {
	switch {
	case errors.Is(err, ErrClosed), errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return status.Error(codes.Unavailable, method+": the row was accepted but could not be written before the storage service stopped or the write timed out; send it again")
	}
	return Status(ctx, method, err, func(err error) error { return wrap(ctx, err) })
}

// codeName is a gRPC code's canonical name ("INVALID_ARGUMENT"), the
// spelling the REST error body (restgw.GRPCCodeName — this package does
// not import the gateway runtime; a test holds the two together) and the
// outcome's `code` use.
func codeName(c codes.Code) string {
	if n, ok := codeNames[c]; ok {
		return n
	}
	return strings.ToUpper(c.String())
}

var codeNames = map[codes.Code]string{
	codes.OK:                 "OK",
	codes.Canceled:           "CANCELLED",
	codes.Unknown:            "UNKNOWN",
	codes.InvalidArgument:    "INVALID_ARGUMENT",
	codes.DeadlineExceeded:   "DEADLINE_EXCEEDED",
	codes.NotFound:           "NOT_FOUND",
	codes.AlreadyExists:      "ALREADY_EXISTS",
	codes.PermissionDenied:   "PERMISSION_DENIED",
	codes.ResourceExhausted:  "RESOURCE_EXHAUSTED",
	codes.FailedPrecondition: "FAILED_PRECONDITION",
	codes.Aborted:            "ABORTED",
	codes.OutOfRange:         "OUT_OF_RANGE",
	codes.Unimplemented:      "UNIMPLEMENTED",
	codes.Internal:           "INTERNAL",
	codes.Unavailable:        "UNAVAILABLE",
	codes.DataLoss:           "DATA_LOSS",
	codes.Unauthenticated:    "UNAUTHENTICATED",
}
