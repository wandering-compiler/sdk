package eventbus

import (
	"context"
	"errors"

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

// PublishWriteOutcome returns the function a batched writer publishes each
// accepted row's outcome with: on channel (the domain's events hub channel),
// under [W17WrittenTopic] when written, else [W17FailedTopic]. The outcome
// carries its own routing (user, labels), so nothing is read from ctx.
//
// A nil bus yields a function that answers [ErrNoBus]: the generated
// handler refuses ACK_ON_ACCEPT calls while it has no bus, so this is
// reached only by a hand-built writer.
func PublishWriteOutcome(bus Dispatcher, channel string) func(ctx context.Context, written bool, out *w17pb.WriteOutcome) error {
	return func(ctx context.Context, written bool, out *w17pb.WriteOutcome) error {
		if bus == nil {
			return ErrNoBus
		}
		topic := W17FailedTopic
		if written {
			topic = W17WrittenTopic
		}
		return bus.Dispatch(ctx, channel, topic, out)
	}
}
