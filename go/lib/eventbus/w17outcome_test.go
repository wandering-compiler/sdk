package eventbus

import (
	"context"
	"errors"
	"testing"

	"google.golang.org/protobuf/proto"

	w17pb "github.com/wandering-compiler/sdk/go/pb/w17"
)

type captureBus struct {
	channel, topic string
	msg            proto.Message
}

func (c *captureBus) Dispatch(_ context.Context, channel, topic string, m proto.Message) error {
	c.channel, c.topic, c.msg = channel, topic, m
	return nil
}

func TestPublishWriteOutcomeTopics(t *testing.T) {
	bus := &captureBus{}
	pub := PublishWriteOutcome(bus, "hub")
	out := &w17pb.WriteOutcome{Method: "S.M", Id: "1"}
	if err := pub.PublishOutcome(context.Background(), true, out); err != nil || bus.channel != "hub" || bus.topic != W17WrittenTopic || bus.msg != out {
		t.Fatalf("written: %v %+v", err, bus)
	}
	if err := pub.PublishOutcome(context.Background(), false, out); err != nil || bus.topic != W17FailedTopic {
		t.Fatalf("failed: %v %+v", err, bus)
	}
	if err := PublishWriteOutcome(nil, "hub").PublishOutcome(context.Background(), true, out); !errors.Is(err, ErrNoBus) {
		t.Fatalf("nil bus: %v", err)
	}
	// Reserved: a domain subscriber's wildcard never decodes them as its
	// envelope.
	for _, topic := range []string{W17WrittenTopic, W17FailedTopic} {
		if !IsWriteOutcomeTopic(topic) || MatchGlob("**", topic) || !MatchGlob(EveryTopic, topic) {
			t.Fatalf("%s is not reserved", topic)
		}
	}
	if IsWriteOutcomeTopic(W17InvalidateTopic) {
		t.Fatal("invalidate is not an outcome")
	}
}
