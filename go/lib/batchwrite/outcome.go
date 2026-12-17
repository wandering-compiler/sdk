package batchwrite

import (
	"context"
	"errors"
	"log"
	"runtime/debug"
	"strings"
	"sync/atomic"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/wandering-compiler/sdk/go/lib/principal"
	w17pb "github.com/wandering-compiler/sdk/go/pb/w17"
)

// Publisher publishes one accepted row's outcome: written true → the
// `w17.written` event, false → `w17.failed`. The generated handler passes
// eventbus.PublishWriteOutcome over the storage bundle's dispatcher and the
// domain's events hub channel.
type Publisher interface {
	PublishOutcome(ctx context.Context, written bool, out *w17pb.WriteOutcome) error
}

// BatchPublisher is a Publisher that also publishes the outcomes of one
// written batch together (eventbus.WriteOutcomePublisher does):
// PublishOutcomes publishes len(errs) outcomes in order under ctx, asks
// fill(i, out) to write the i-th into out (reset; the publisher's, which it
// may refill for the next once it encoded this one) and to report whether
// the row was written, and sets errs[i] to that outcome's publish error.
//
// Optional: [Outcomes] asks for it with a type assertion and otherwise
// publishes one outcome at a time.
type BatchPublisher interface {
	Publisher
	PublishOutcomes(ctx context.Context, errs []error, fill func(i int, out *w17pb.WriteOutcome) (written bool))
}

// Publish is a Publisher that is a function.
type Publish func(ctx context.Context, written bool, out *w17pb.WriteOutcome) error

// PublishOutcome calls p.
func (p Publish) PublishOutcome(ctx context.Context, written bool, out *w17pb.WriteOutcome) error {
	return p(ctx, written, out)
}

// RowOutcome is one accepted row's result on its way to [Config.Outcome]:
// the row, nil when it is written or else its own error, and Ctx — the
// accepting call's context, detached from its cancellation: its metadata
// (the caller's language, trace) without its deadline.
type RowOutcome struct {
	Ctx context.Context
	Row Row
	Err error
}

// OutcomeSink receives the results of the rows handed in with
// [Buffer.Accept] ([Config.Outcome]).
type OutcomeSink interface {
	// Outcomes receives the results of one written batch's accepted rows,
	// in the batch's order. publishCtx bounds their delivery (see
	// [Config.Outcome]); rows is the sink's only until Outcomes returns.
	Outcomes(publishCtx context.Context, rows []RowOutcome)
}

// OutcomeFunc is an OutcomeSink that takes one row at a time: f is called
// for each row of the batch, in order. A panic in one call is logged, and
// the next row is delivered regardless.
type OutcomeFunc func(ctx, publishCtx context.Context, r Row, err error)

// Outcomes calls f for each row.
func (f OutcomeFunc) Outcomes(publishCtx context.Context, rows []RowOutcome) {
	for i := range rows {
		f.one(publishCtx, &rows[i])
	}
}

func (f OutcomeFunc) one(publishCtx context.Context, o *RowOutcome) {
	defer func() {
		if r := recover(); r != nil {
			log.Printf("batchwrite: the outcome of row %s panicked: %v\n%s", o.Row.Key, r, debug.Stack())
		}
	}()
	f(o.Ctx, publishCtx, o.Row, o.Err)
}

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
// Each row's outcome is its own event: one that fails is counted and
// logged, and the others are published regardless. The outcomes of one
// batch share publishCtx, the batch's deadline ([Config.Outcome]), and a
// [BatchPublisher] gets them in one batch — sent one after another, their
// acknowledgements awaited together — encoding each into one reused
// message.
func Outcomes(method string, publish Publisher, wrap func(ctx context.Context, err error) error) OutcomeSink {
	o := &outcomes{method: method, publish: publish, wrap: wrap, inst: newOutcomeInstruments(method)}
	o.batch, _ = publish.(BatchPublisher)
	return o
}

type outcomes struct {
	method  string
	publish Publisher
	batch   BatchPublisher // publish, when it publishes batches
	wrap    func(ctx context.Context, err error) error
	inst    *outcomeInstruments
	lost    atomic.Int64
}

func (o *outcomes) Outcomes(publishCtx context.Context, rows []RowOutcome) {
	errs := make([]error, len(rows))
	if o.batch != nil {
		o.batch.PublishOutcomes(publishCtx, errs, func(i int, out *w17pb.WriteOutcome) bool {
			o.fill(&rows[i], out)
			return rows[i].Err == nil
		})
	} else {
		for i := range rows {
			out := &w17pb.WriteOutcome{}
			o.fill(&rows[i], out)
			errs[i] = o.publish.PublishOutcome(publishCtx, rows[i].Err == nil, out)
		}
	}
	for i, perr := range errs {
		o.inst.add(rows[i].Err == nil, perr == nil)
		if perr != nil {
			// One line for the first loss, then one per power of two: an
			// outage loses every outcome alike.
			if n := o.lost.Add(1); n&(n-1) == 0 {
				log.Printf("batchwrite %s: the outcome of row %s was not published (%d lost so far): %v", o.method, rows[i].Row.Key, n, perr)
			}
		}
	}
}

// fill writes r's outcome into out.
func (o *outcomes) fill(r *RowOutcome, out *w17pb.WriteOutcome) {
	out.Method, out.Id, out.User, out.Labels = o.method, r.Row.Key, r.Row.User, r.Row.Labels
	if r.Err != nil {
		o.failure(r, out)
	}
}

// failure writes the error r's caller would have been answered into out. A
// panic while mapping it (in wrap) is logged and the row is reported
// INTERNAL: it was not written either way, and its caller still learns so.
func (o *outcomes) failure(r *RowOutcome, out *w17pb.WriteOutcome) {
	defer func() {
		if p := recover(); p != nil {
			log.Printf("batchwrite %s: mapping the error of row %s panicked: %v\n%s", o.method, r.Row.Key, p, debug.Stack())
			out.Code, out.Message, out.Reason = codeName(codes.Internal), o.method+": the row was not written, and its error could not be reported", ""
		}
	}()
	st := status.Convert(outcomeStatus(r.Ctx, o.method, r.Err, o.wrap))
	out.Code = codeName(st.Code())
	out.Message = st.Message()
	for _, d := range st.Details() {
		if ed, ok := d.(*w17pb.ErrorDetail); ok && ed.GetCode() != "" {
			out.Reason = ed.GetCode()
			break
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
