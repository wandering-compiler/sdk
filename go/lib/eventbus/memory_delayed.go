package eventbus

import (
	"context"
	"time"

	"google.golang.org/protobuf/proto"
)

// DispatchAt holds envelope in a timer until at, then dispatches it. The
// in-memory bus holds nothing past its process: a delayed event still
// waiting when the process ends is lost, as everything in it is. One that
// comes due while the bus drains is refused, reported as a failed emit.
func (m *MemoryBus) DispatchAt(ctx context.Context, channel, topic string, envelope proto.Message, at time.Time) error {
	d := time.Until(at)
	if d <= 0 {
		return m.Dispatch(ctx, channel, topic, envelope)
	}
	if err := validateEmit(channel, topic); err != nil {
		m.observer.OnEmitFailure(channel, topic, err)
		return err
	}
	// The envelope is the caller's: keep a copy, not a message it may reuse.
	held := proto.Clone(envelope)
	ctx = context.WithoutCancel(ctx)
	time.AfterFunc(d, func() { _ = m.Dispatch(ctx, channel, topic, held) })
	return nil
}

var _ DelayedDispatcher = (*MemoryBus)(nil)
