package sysevents

import (
	"bytes"
	"context"
	"testing"

	"google.golang.org/protobuf/proto"

	syseventspb "github.com/wandering-compiler/sdk/go/pb/w17/sysevents"
)

type captureDispatcher struct {
	channel, topic string
	raw            []byte
}

func (c *captureDispatcher) Dispatch(_ context.Context, channel, topic string, m proto.Message) error {
	c.channel, c.topic = channel, topic
	var err error
	c.raw, err = proto.Marshal(m)
	return err
}

// The envelope assembled from the encoded events is the bytes marshalling
// the batch gives, and decodes to the same batch.
func TestEncodedBatch_SameBytesAsMarshal(t *testing.T) {
	events := []*syseventspb.SystemEvent{
		{TypeId: 7, Request: []byte{1, 2}, Origin: "rest", Chain: []string{"rest"}, Code: 5, Error: "x"},
		{TypeId: 9, Metadata: map[string]string{"x-w17-user": "u"}, Edge: &syseventspb.Edge{Route: "/r", HttpStatus: 200}},
		{},
	}
	for _, batch := range []*syseventspb.SystemEvents{
		{Service: "app-gateway", Instance: "h1", Events: events, Dropped: 3, Environment: "prod", ServiceVersion: "v1"},
		{Events: events[:1]},
		{Service: "s"},
	} {
		raws := make([][]byte, len(batch.Events))
		for i, ev := range batch.Events {
			raws[i], _ = proto.Marshal(ev)
		}
		var d captureDispatcher
		if err := (StreamSink{Dispatcher: &d}).writeEncoded(context.Background(), batch, raws); err != nil {
			t.Fatal(err)
		}
		want, _ := proto.Marshal(batch)
		if !bytes.Equal(d.raw, want) {
			t.Fatalf("envelope %x, want %x", d.raw, want)
		}
		if d.channel != Channel || d.topic != Topic(batch.GetService()) {
			t.Fatalf("dispatched to %s %s", d.channel, d.topic)
		}
		var back syseventspb.SystemEvents
		if err := proto.Unmarshal(d.raw, &back); err != nil || !proto.Equal(&back, batch) {
			t.Fatalf("decoded %v, %v", &back, err)
		}
	}
}

// captureEncodedDispatcher takes encoded envelopes too: writeEncoded hands
// it the assembled bytes, never a message.
type captureEncodedDispatcher struct {
	captureDispatcher
	encoded bool
}

func (c *captureEncodedDispatcher) DispatchEncoded(_ context.Context, channel, topic string, raw []byte) error {
	c.channel, c.topic, c.raw, c.encoded = channel, topic, raw, true
	return nil
}

// A dispatcher that takes encoded envelopes is handed the very bytes a
// plain one would marshal, to the same channel and topic.
func TestEncodedBatch_EncodedDispatcherGetsTheMarshalledBytes(t *testing.T) {
	events := []*syseventspb.SystemEvent{
		{TypeId: 7, Request: []byte{1, 2}, Response: bytes.Repeat([]byte{9}, 300), Origin: "storage", Chain: []string{"rest"}},
		{TypeId: 9, Metadata: map[string]string{"x-w17-user": "u"}, Edge: &syseventspb.Edge{Route: "/r", HttpStatus: 200}},
	}
	for _, batch := range []*syseventspb.SystemEvents{
		{Service: "app-storage", Instance: "h1", Events: events, Dropped: 1, Environment: "prod", ServiceVersion: "v1"},
		{Service: "s"},
	} {
		raws := make([][]byte, len(batch.Events))
		for i, ev := range batch.Events {
			raws[i], _ = proto.Marshal(ev)
		}
		var plain captureDispatcher
		if err := (StreamSink{Dispatcher: &plain}).writeEncoded(context.Background(), batch, raws); err != nil {
			t.Fatal(err)
		}
		var enc captureEncodedDispatcher
		if err := (StreamSink{Dispatcher: &enc}).writeEncoded(context.Background(), batch, raws); err != nil {
			t.Fatal(err)
		}
		if !enc.encoded {
			t.Fatal("the encoded dispatcher was handed a message")
		}
		want, _ := proto.Marshal(batch)
		if !bytes.Equal(enc.raw, want) || !bytes.Equal(enc.raw, plain.raw) {
			t.Fatalf("encoded %x\n plain %x\n  want %x", enc.raw, plain.raw, want)
		}
		if enc.channel != plain.channel || enc.topic != plain.topic {
			t.Fatalf("encoded to %s %s, plain to %s %s", enc.channel, enc.topic, plain.channel, plain.topic)
		}
	}
}
