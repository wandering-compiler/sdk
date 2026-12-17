package eventbus

import (
	"context"
	"errors"

	"google.golang.org/protobuf/proto"

	w17pb "github.com/wandering-compiler/sdk/go/pb/w17"
)

// The reserved topics of a batched write's outcome (`(w17.db.method).batched`
// with `ack: ACK_ON_ACCEPT`): the storage service answers the caller when it
// accepts the row, and publishes the row's [w17pb.WriteOutcome] here once the
// batch holding it was written. The gateway's events hub forwards it to the
// caller's own connections (restgw), and the generated client pairs it with
// the call by method and id.
//
// Reserved like [W17InvalidateTopic]: a domain subscriber's wildcard never
// matches them ([MatchGlob]), so only the hub (which subscribes with
// [EveryTopic]) reads them.
const (
	// W17WrittenTopic carries the outcome of a row that is stored.
	W17WrittenTopic = "w17.written"
	// W17FailedTopic carries the outcome of a row that is not stored, with
	// the error its caller would have been answered after the commit.
	W17FailedTopic = "w17.failed"
)

// IsWriteOutcomeTopic reports whether topic is one of the two outcome
// topics.
func IsWriteOutcomeTopic(topic string) bool {
	return topic == W17WrittenTopic || topic == W17FailedTopic
}

// ErrNoBus answers an outcome published with no dispatcher.
var ErrNoBus = errors.New("eventbus: no dispatcher to publish on")

// PublishWriteOutcome returns the publisher a batched writer publishes its
// accepted rows' outcomes with: on channel (the domain's events hub
// channel), under [W17WrittenTopic] when written, else [W17FailedTopic].
// The outcome carries its own routing (user, labels), so nothing is read
// from ctx.
//
// A nil bus yields a publisher that answers [ErrNoBus]: the generated
// handler refuses ACK_ON_ACCEPT calls while it has no bus, so this is
// reached only by a hand-built writer.
func PublishWriteOutcome(bus Dispatcher, channel string) *WriteOutcomePublisher {
	return &WriteOutcomePublisher{bus: bus, channel: channel}
}

// WriteOutcomePublisher publishes batched writes' outcomes
// ([PublishWriteOutcome]).
type WriteOutcomePublisher struct {
	bus     Dispatcher
	channel string
}

func writeOutcomeTopic(written bool) string {
	if written {
		return W17WrittenTopic
	}
	return W17FailedTopic
}

// PublishOutcome publishes one outcome.
func (p *WriteOutcomePublisher) PublishOutcome(ctx context.Context, written bool, out *w17pb.WriteOutcome) error {
	if p.bus == nil {
		return ErrNoBus
	}
	return p.bus.Dispatch(ctx, p.channel, writeOutcomeTopic(written), out)
}

// PublishOutcomes publishes len(errs) outcomes — those of one written
// batch — in order, under ctx (the batch's publish context), and sets
// errs[i] to the i-th one's publish error. fill(i, out) writes the i-th
// outcome into out, which it finds reset, and reports whether the row was
// written.
//
// A bus that publishes batches ([BatchDispatcher]) gets them in one batch,
// and ONE message is refilled for every outcome: the bus encodes each
// before it asks for the next. Any other bus gets one Dispatch per
// outcome, each with a message of its own, as with PublishOutcome.
func (p *WriteOutcomePublisher) PublishOutcomes(ctx context.Context, errs []error, fill func(i int, out *w17pb.WriteOutcome) (written bool)) {
	if p.bus == nil {
		for i := range errs {
			errs[i] = ErrNoBus
		}
		return
	}
	if bd, ok := p.bus.(BatchDispatcher); ok {
		out := &w17pb.WriteOutcome{}
		env := &outcomeWire{out}
		bd.DispatchBatch(ctx, p.channel, errs, func(i int) (string, proto.Message) {
			out.Reset()
			return writeOutcomeTopic(fill(i, out)), env
		})
		return
	}
	for i := range errs {
		out := &w17pb.WriteOutcome{}
		errs[i] = p.bus.Dispatch(ctx, p.channel, writeOutcomeTopic(fill(i, out)), out)
	}
}
