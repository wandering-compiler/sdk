package eventbus

import (
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	w17pb "github.com/wandering-compiler/sdk/go/pb/w17"
)

// wireAppender is a message that appends its own wire encoding: what
// proto.MarshalOptions{}.MarshalAppend would append, without the reflection
// it costs. The bus encodes such a message through it.
type wireAppender interface {
	appendWire(b []byte) []byte
}

// appendEnvelope appends envelope's encoding to b.
func appendEnvelope(b []byte, envelope proto.Message) ([]byte, error) {
	if w, ok := envelope.(wireAppender); ok {
		return w.appendWire(b), nil
	}
	return proto.MarshalOptions{}.MarshalAppend(b, envelope)
}

// outcomeWire is a WriteOutcome that the bus encodes with appendWriteOutcome.
// The batch path reuses one for every outcome of a batch.
type outcomeWire struct {
	*w17pb.WriteOutcome
}

func (o outcomeWire) appendWire(b []byte) []byte { return appendWriteOutcome(b, o.WriteOutcome) }

// writeOutcomeFields is how many fields appendWriteOutcome writes; a test
// holds it equal to the message's descriptor, so a field added to
// WriteOutcome in client.proto fails the build's tests instead of being
// silently left out of every published outcome.
const writeOutcomeFields = 7

// appendWriteOutcome appends out's wire encoding, byte for byte what
// proto.Marshal writes for it: proto3 strings are omitted when empty, and
// each labels entry is a length-delimited message of key (1) and value (2),
// both always written, in map iteration order (proto.Marshal's order is
// not deterministic either). The labels map costs proto.Marshal about four
// allocations per outcome through reflection; this costs none.
func appendWriteOutcome(b []byte, out *w17pb.WriteOutcome) []byte {
	b = appendString(b, 1, out.GetMethod())
	b = appendString(b, 2, out.GetId())
	b = appendString(b, 3, out.GetCode())
	b = appendString(b, 4, out.GetMessage())
	b = appendString(b, 5, out.GetReason())
	b = appendString(b, 6, out.GetUser())
	for k, v := range out.GetLabels() {
		n := protowire.SizeTag(1) + protowire.SizeBytes(len(k)) + protowire.SizeTag(2) + protowire.SizeBytes(len(v))
		b = protowire.AppendTag(b, 7, protowire.BytesType)
		b = protowire.AppendVarint(b, uint64(n))
		b = protowire.AppendTag(b, 1, protowire.BytesType)
		b = protowire.AppendString(b, k)
		b = protowire.AppendTag(b, 2, protowire.BytesType)
		b = protowire.AppendString(b, v)
	}
	return b
}

func appendString(b []byte, num protowire.Number, s string) []byte {
	if s == "" {
		return b
	}
	b = protowire.AppendTag(b, num, protowire.BytesType)
	return protowire.AppendString(b, s)
}
