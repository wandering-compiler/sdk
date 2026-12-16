// Package queuedwrite is the runtime of a queued write —
// `(w17.db.method).queued` (w17/db.proto): a single-row INSERT accepted
// into a durable broker stream and stored later, in batches.
//
// Two halves, both called by generated storage code:
//
//   - Accept, from the method's handler: after the method's own validation
//     and scope guard, the request and the call's metadata go on the
//     channel's stream as a [queuedwritepb.Row], and the caller is answered
//     once the broker has it ("accepted", not "stored").
//   - Handler, the consumer of that stream inside the storage service: it
//     restores the accepted call's metadata, runs the method's validation
//     and scope guard again and hands the row to the method's batchwrite
//     buffer, which writes the rows of concurrent deliveries as one
//     multi-row INSERT. The stream's channel is consumed with a concurrency
//     of max_rows × writers (eventbus ChannelConcurrency), so batches form.
//
// A delivery's outcome is settled by the eventbus: nil acknowledges it; a
// retryable error (a foreign key that does not resolve yet, a lost
// connection, a shutdown) redelivers it with the channel's backoff until
// its retries are spent, then dead-letters it; any other error (a unique or
// CHECK violation, a request that no longer validates, a malformed row) is
// [eventbus.Permanent] and dead-letters it at once — trying it again cannot
// help, and the caller was answered long ago.
package queuedwrite

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/wandering-compiler/sdk/go/core/grpcerr/dialect"
	"github.com/wandering-compiler/sdk/go/internal/callmeta"
	"github.com/wandering-compiler/sdk/go/lib/batchwrite"
	"github.com/wandering-compiler/sdk/go/lib/eventbus"
	"github.com/wandering-compiler/sdk/go/lib/metrics"
	queuedwritepb "github.com/wandering-compiler/sdk/go/pb/w17/queuedwrite"
)

// ErrNoBroker is Accept's error when the storage service has no broker for
// the channel (its eventbus DSN is empty): the row cannot be accepted, and
// is not silently dropped.
var ErrNoBroker = errors.New("queuedwrite: no broker is configured for the channel")

// MaxConcurrency caps a consumer's in-flight rows (max_rows × writers).
const MaxConcurrency = 8192

// Topic is the stream topic a queued method's rows are published under.
func Topic(method string) string { return "queued." + method }

// Concurrency is how many rows of a queued method's stream the consumer
// keeps in flight: enough for every writer to fill a batch.
func Concurrency(maxRows, writers int) int {
	n := maxRows * writers
	switch {
	case n < 1:
		return 1
	case n > MaxConcurrency:
		return MaxConcurrency
	}
	return n
}

// Consumer is one queued method's consumer: the generated server lists one
// per method (QueuedConsumers), the storage bundle subscribes each.
type Consumer struct {
	// Method is `<Service>.<Method>`.
	Method string
	// Channel is the method's `queued.channel`.
	Channel string
	// Topic is [Topic](Method).
	Topic string
	// Concurrency is [Concurrency](max_rows, writers).
	Concurrency int
	// Handle is the delivery handler ([Handler]).
	Handle eventbus.HandlerFunc
}

// Accept puts one accepted call on the channel's stream: the request and
// the call's metadata (eventbus.MetadataFromContext — the verified
// principal and scopes, locale, trace context; no credentials). It returns
// once the broker acknowledged the row, or with its error.
func Accept(ctx context.Context, d eventbus.Dispatcher, channel, method string, req proto.Message) error {
	if d == nil {
		return ErrNoBroker
	}
	body, err := proto.Marshal(req)
	if err != nil {
		return fmt.Errorf("queuedwrite: encode %s request: %w", method, err)
	}
	row := &queuedwritepb.Row{Method: method, Request: body, Metadata: eventbus.MetadataFromContext(ctx)}
	if err := d.Dispatch(ctx, channel, Topic(method), row); err != nil {
		instrumentsFor(method).accept(false)
		return err
	}
	instrumentsFor(method).accept(true)
	return nil
}

// Status is the caller's answer for an Accept error: the caller's own
// cancellation or deadline as such, anything else UNAVAILABLE — the row was
// not accepted, and the same call (the same id) can be made again.
func Status(ctx context.Context, method string, err error) error {
	if err == nil {
		return nil
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return status.FromContextError(ctxErr).Err()
	}
	if errors.Is(err, ErrNoBroker) {
		return status.Errorf(codes.Unavailable, "%s: the write cannot be accepted — no event broker is configured for its channel", method)
	}
	return status.Errorf(codes.Unavailable, "%s: the write was not accepted (the broker did not take it) — retry with the same id", method)
}

// Handler is the consumer handler of one queued method. newReq returns an
// empty request message; write runs the method's validation, scope guard
// and batched write for one request under the accepted call's metadata,
// returning the batch's own error (not mapped to a gRPC status).
func Handler(method string, newReq func() proto.Message, write func(ctx context.Context, req proto.Message) error) eventbus.HandlerFunc {
	in := instrumentsFor(method)
	return func(ctx context.Context, _ string, envelope []byte) error {
		row := &queuedwritepb.Row{}
		if err := proto.Unmarshal(envelope, row); err != nil {
			in.settle(outcomeDeadLetter)
			return eventbus.Permanent(fmt.Errorf("queuedwrite: %s: undecodable row: %w", method, err))
		}
		if row.GetMethod() != method {
			in.settle(outcomeDeadLetter)
			return eventbus.Permanent(fmt.Errorf("queuedwrite: %s: the row belongs to %q", method, row.GetMethod()))
		}
		req := newReq()
		if err := proto.Unmarshal(row.GetRequest(), req); err != nil {
			in.settle(outcomeDeadLetter)
			return eventbus.Permanent(fmt.Errorf("queuedwrite: %s: undecodable request: %w", method, err))
		}
		err := write(WithMetadata(ctx, row.GetMetadata()), req)
		switch {
		case err == nil:
			in.settle(outcomeStored)
			return nil
		case Retryable(err):
			in.settle(outcomeRetry)
			return fmt.Errorf("queuedwrite: %s: %w", method, err)
		default:
			in.settle(outcomeDeadLetter)
			return eventbus.Permanent(fmt.Errorf("queuedwrite: %s: %w", method, err))
		}
	}
}

// WithMetadata restores an accepted call's metadata on a delivery's
// context, as the generated event subscriber restores an event's: incoming
// (what the storage handler's scope guard reads) and outgoing alike, minus
// the transport-internal keys (eventbus.ReservedMetadataKey — `w17-tx-id`
// above all: the accepted call's transaction, if any, is long over).
func WithMetadata(ctx context.Context, md map[string]string) context.Context {
	carried := callmeta.ParseEnvelope(md, eventbus.ReservedMetadataKey)
	if !carried.Empty() {
		out := callmeta.Outgoing(ctx).Edit()
		carried.RangeWire(func(k string, vals []string) bool {
			out.AppendWire(k, vals...)
			return true
		})
		ctx = callmeta.WithOutgoing(ctx, out.Meta())
	}
	return callmeta.ReplaceIncoming(ctx, carried)
}

// Retryable reports whether a stored row's error may pass on a later
// delivery: a foreign key that does not resolve yet (its parent may not be
// committed), the database or broker unreachable, the consumer shutting
// down, a deadline. A constraint the row itself breaks (unique, CHECK, NOT
// NULL), a request that no longer validates or is out of the caller's
// scope, and a same-id row with other values are not — they fail the same
// way every time.
func Retryable(err error) bool {
	if err == nil {
		return false
	}
	if ce, ok := constraintOf(err); ok {
		return ce.Kind == dialect.KindFK
	}
	if errors.Is(err, batchwrite.ErrConflict) {
		return false
	}
	if errors.Is(err, batchwrite.ErrClosed) || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	if st, ok := status.FromError(err); ok && st.Code() != codes.Unknown {
		switch st.Code() {
		case codes.Unavailable, codes.DeadlineExceeded, codes.Canceled, codes.Aborted, codes.ResourceExhausted, codes.Internal:
			return true
		}
		return false
	}
	// A database error that is no constraint violation: a lost connection,
	// a serialization failure, the server restarting. Retried until the
	// channel's retries are spent.
	return true
}

func constraintOf(err error) (*dialect.ConstraintError, bool) {
	if ce, ok := dialect.ParsePg(err); ok {
		return ce, true
	}
	return dialect.ParseSQLite(err)
}

// InCallerTx reports a call made inside a caller's distributed transaction
// (`w17-tx-id`): a queued row is stored after the call answered, outside
// that transaction, so the handler refuses it.
func InCallerTx(ctx context.Context) bool { return batchwrite.InCallerTx(ctx) }

// outcome is how one delivery settled.
type outcome string

const (
	outcomeStored     outcome = "stored"
	outcomeRetry      outcome = "retry"
	outcomeDeadLetter outcome = "dead_letter"
)

// The queued write's metrics, on the process registry (metrics.Default),
// each carrying `method`:
//
//	w17.queuedwrite.accepted    calls, by whether the broker accepted the row (ok)
//	w17.queuedwrite.deliveries  deliveries, by outcome (stored, retry, dead_letter)
const scope = "github.com/wandering-compiler/sdk/go/lib/queuedwrite"

var (
	acceptedC = metrics.Default.Counter("w17.queuedwrite.accepted", "{row}", "Calls of a queued write, by whether the broker accepted the row.", metrics.Scope(scope))
	settledC  = metrics.Default.Counter("w17.queuedwrite.deliveries", "{delivery}", "Deliveries of accepted rows to the storing consumer, by outcome: stored, retry (redelivered with backoff) or dead_letter.", metrics.Scope(scope))
)

type instruments struct {
	acceptedOK, acceptedFailed    *metrics.BoundCounter
	stored, retried, deadLettered *metrics.BoundCounter
}

// byMethod caches each method's instruments: Accept runs on every call.
var byMethod sync.Map // method → *instruments

func instrumentsFor(method string) *instruments {
	if in, ok := byMethod.Load(method); ok {
		return in.(*instruments)
	}
	m := metrics.A("method", method)
	in := &instruments{
		acceptedOK:     acceptedC.With(m, metrics.A("ok", "true")),
		acceptedFailed: acceptedC.With(m, metrics.A("ok", "false")),
		stored:         settledC.With(m, metrics.A("outcome", string(outcomeStored))),
		retried:        settledC.With(m, metrics.A("outcome", string(outcomeRetry))),
		deadLettered:   settledC.With(m, metrics.A("outcome", string(outcomeDeadLetter))),
	}
	actual, _ := byMethod.LoadOrStore(method, in)
	return actual.(*instruments)
}

func (in *instruments) accept(ok bool) {
	if ok {
		in.acceptedOK.Add(1)
	} else {
		in.acceptedFailed.Add(1)
	}
}

func (in *instruments) settle(o outcome) {
	switch o {
	case outcomeStored:
		in.stored.Add(1)
	case outcomeRetry:
		in.retried.Add(1)
	case outcomeDeadLetter:
		in.deadLettered.Add(1)
	}
}
