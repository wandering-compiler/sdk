package subscriber

import (
	"bytes"
	"testing"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	syseventspb "github.com/wandering-compiler/sdk/go/pb/w17/sysevents"
)

// withoutPartsCopying is withoutParts as it was before it measured first:
// one buffer the size of the envelope, one more per event. The bytes the
// current one answers are held to it.
func withoutPartsCopying(envelope []byte, skip Parts) []byte {
	if skip == 0 {
		return envelope
	}
	out := make([]byte, 0, len(envelope))
	for b := envelope; len(b) > 0; {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return envelope
		}
		m := protowire.ConsumeFieldValue(num, typ, b[n:])
		if m < 0 {
			return envelope
		}
		field := b[:n+m]
		b = b[n+m:]
		if num != fieldEvents || typ != protowire.BytesType {
			out = append(out, field...)
			continue
		}
		ev, k := protowire.ConsumeBytes(field[n:])
		if k < 0 {
			return envelope
		}
		kept, ok := eventWithoutCopying(ev, skip)
		if !ok {
			return envelope
		}
		out = protowire.AppendTag(out, fieldEvents, protowire.BytesType)
		out = protowire.AppendBytes(out, kept)
	}
	return out
}

func eventWithoutCopying(ev []byte, skip Parts) ([]byte, bool) {
	out := make([]byte, 0, len(ev))
	for b := ev; len(b) > 0; {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return nil, false
		}
		m := protowire.ConsumeFieldValue(num, typ, b[n:])
		if m < 0 {
			return nil, false
		}
		field := b[:n+m]
		b = b[n+m:]
		switch {
		case num == fieldMetadata && skip&Metadata != 0,
			(num == fieldRequest || num == fieldResponse) && skip&Bodies != 0:
			continue
		}
		out = append(out, field...)
	}
	return out, true
}

// withoutPartsEnvelopes are the envelopes the two are compared on: events
// with and without each part, several per batch, a stream event, fields
// after the events, non-minimal varints, and broken bytes.
func withoutPartsEnvelopes(t *testing.T) map[string][]byte {
	t.Helper()
	mk := func(m proto.Message) []byte {
		b, err := proto.Marshal(m)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	rich := richEvent(t)
	bare := unary(t, 3)
	bare.Request, bare.Response, bare.Metadata = nil, nil, nil
	big := richEvent(t)
	big.Response = bytes.Repeat([]byte{0x0a, 0x03, 'a', 'b', 'c'}, 400)
	stream := richEvent(t)
	stream.Kind = syseventspb.Kind_KIND_STREAM
	out := map[string][]byte{
		"empty":      nil,
		"rich":       mk(&syseventspb.SystemEvents{Service: "s", Events: []*syseventspb.SystemEvent{rich}}),
		"bare":       mk(&syseventspb.SystemEvents{Service: "s", Events: []*syseventspb.SystemEvent{bare}}),
		"mixed":      mk(&syseventspb.SystemEvents{Service: "s", Instance: "i", Dropped: 4, Events: []*syseventspb.SystemEvent{rich, bare, big, stream}, Environment: "e", ServiceVersion: "v"}),
		"no events":  mk(&syseventspb.SystemEvents{Service: "s", Dropped: 2}),
		"big bodies": mk(&syseventspb.SystemEvents{Service: "s", Events: []*syseventspb.SystemEvent{big, big}}),
	}
	// An event whose length prefix and tag are padded varints: still valid
	// protobuf, re-encoded minimally when the event is rewritten.
	ev := mk(bare)
	padded := []byte{byte(fieldEvents<<3|2) | 0x80, 0x00}
	padded = append(padded, byte(len(ev))|0x80, 0x00)
	out["padded varints"] = append(padded, ev...)
	evRich := mk(rich)
	paddedRich := []byte{byte(fieldEvents<<3|2) | 0x80, 0x00}
	paddedRich = protowire.AppendVarint(paddedRich, uint64(len(evRich)))
	out["padded tag, rich"] = append(paddedRich, evRich...)
	m := out["mixed"]
	out["truncated"] = m[:len(m)-3]
	out["truncated event"] = append(protowire.AppendTag(nil, fieldEvents, protowire.BytesType), 0x05, 0x08)
	out["broken inside an event"] = append(protowire.AppendTag(nil, fieldEvents, protowire.BytesType), 0x02, 0x0a, 0x09)
	out["broken tag"] = []byte{0x80}
	return out
}

func TestWithoutParts_TheBytesOfTheCopyingVersion(t *testing.T) {
	for name, env := range withoutPartsEnvelopes(t) {
		for _, skip := range []Parts{0, Metadata, Bodies, Metadata | Bodies} {
			got, want := withoutParts(env, skip), withoutPartsCopying(env, skip)
			if !bytes.Equal(got, want) {
				t.Errorf("%s, skip %d:\n got %x\nwant %x", name, skip, got, want)
			}
		}
	}
}

// One allocation when a part is dropped, sized to what is kept; none when
// nothing is.
func TestWithoutParts_Allocations(t *testing.T) {
	envs := withoutPartsEnvelopes(t)
	big := envs["big bodies"]
	var got []byte
	if n := testing.AllocsPerRun(50, func() { got = withoutParts(big, Bodies|Metadata) }); n != 1 {
		t.Errorf("big bodies: %v allocations, want 1", n)
	}
	if cap(got) != len(got) {
		t.Errorf("big bodies: cap %d for %d kept bytes", cap(got), len(got))
	}
	bare := envs["bare"]
	if n := testing.AllocsPerRun(50, func() { got = withoutParts(bare, Bodies|Metadata) }); n != 0 {
		t.Errorf("nothing to drop: %v allocations, want 0", n)
	}
	if !bytes.Equal(got, bare) {
		t.Error("nothing to drop: the envelope was rewritten")
	}
}
