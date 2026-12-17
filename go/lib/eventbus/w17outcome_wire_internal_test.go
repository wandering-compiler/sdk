package eventbus

import (
	"bytes"
	"fmt"
	"testing"

	"google.golang.org/protobuf/proto"

	w17pb "github.com/wandering-compiler/sdk/go/pb/w17"
)

func outcomeShapes() []*w17pb.WriteOutcome {
	return []*w17pb.WriteOutcome{
		{},
		{Method: "app.Svc.Accept", Id: "6f1c0e1e-0000-4000-8000-000000000001"},
		{Method: "m", Id: "i", Code: "INVALID_ARGUMENT", Message: "bad value: žluťoučký kůň", Reason: "UNIQUE_VIOLATION", User: "u-1"},
		{Method: "m", Id: "i", User: "u", Labels: map[string]string{}},
		{Method: "m", Id: "i", User: "u", Labels: map[string]string{"org_id": "o-1"}},
		{Method: "m", Id: "i", User: "u", Labels: map[string]string{"org_id": "o-1", "empty": "", "": "no key", "unicode": "日本語", "long": string(bytes.Repeat([]byte("x"), 300))}},
		{Message: string(bytes.Repeat([]byte("m"), 200)), Labels: map[string]string{"a": "1", "b": "2", "c": "3", "d": "4", "e": "5", "f": "6", "g": "7", "h": "8", "i": "9"}},
	}
}

// The hand-written encoding decodes to exactly the message, and with at most
// one label (map order out of the way) is byte for byte proto.Marshal's.
func TestAppendWriteOutcome_RoundTripsAndMatchesProtoMarshal(t *testing.T) {
	for i, in := range outcomeShapes() {
		got := appendWriteOutcome(nil, in)
		var back w17pb.WriteOutcome
		if err := proto.Unmarshal(got, &back); err != nil {
			t.Fatalf("shape %d: %v", i, err)
		}
		if !proto.Equal(in, &back) {
			t.Fatalf("shape %d: decoded %v, want %v", i, &back, in)
		}
		if len(in.GetLabels()) <= 1 {
			want, err := proto.Marshal(in)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(got, want) {
				t.Fatalf("shape %d: bytes differ from proto.Marshal\n got %x\nwant %x", i, got, want)
			}
		}
		if size := proto.Size(in); size != len(got) {
			t.Fatalf("shape %d: %d bytes, proto.Size says %d", i, len(got), size)
		}
		// appendEnvelope picks it for the wrapper and appends after what is there.
		prefix := []byte("prefix")
		viaEnv, err := appendEnvelope(append([]byte(nil), prefix...), &outcomeWire{in})
		if err != nil || !bytes.HasPrefix(viaEnv, prefix) {
			t.Fatalf("shape %d: appendEnvelope %x, %v", i, viaEnv, err)
		}
		var env w17pb.WriteOutcome
		if err := proto.Unmarshal(viaEnv[len(prefix):], &env); err != nil || !proto.Equal(in, &env) {
			t.Fatalf("shape %d: appendEnvelope's encoding decodes to %v (%v), want %v", i, &env, err, in)
		}
	}
}

// A field added to WriteOutcome in client.proto must be added to
// appendWriteOutcome too, or every published outcome silently loses it.
func TestAppendWriteOutcome_CoversEveryField(t *testing.T) {
	fields := (&w17pb.WriteOutcome{}).ProtoReflect().Descriptor().Fields()
	if fields.Len() != writeOutcomeFields {
		t.Fatalf("WriteOutcome has %d fields, appendWriteOutcome writes %d: encode the new field(s) there", fields.Len(), writeOutcomeFields)
	}
	for i := range fields.Len() {
		fd := fields.Get(i)
		if n := int(fd.Number()); n < 1 || n > writeOutcomeFields {
			t.Fatalf("field %s is number %d; appendWriteOutcome writes 1..%d", fd.Name(), n, writeOutcomeFields)
		}
	}
	// Every field set: the encoding carries each one (decoded back equal).
	full := &w17pb.WriteOutcome{Method: "1", Id: "2", Code: "3", Message: "4", Reason: "5", User: "6", Labels: map[string]string{"7": "7"}}
	var back w17pb.WriteOutcome
	if err := proto.Unmarshal(appendWriteOutcome(nil, full), &back); err != nil || !proto.Equal(full, &back) {
		t.Fatalf("full message did not round-trip: %v %v", &back, err)
	}
}

func TestAppendWriteOutcome_NoAllocs(t *testing.T) {
	out := &w17pb.WriteOutcome{Method: "app.Svc.Accept", Id: "6f1c0e1e-0000-4000-8000-000000000001", User: "u-1", Labels: map[string]string{"org_id": "o-1", "account_kind": "person"}}
	env := &outcomeWire{out}
	buf := make([]byte, 0, 1024)
	allocs := testing.AllocsPerRun(200, func() {
		var err error
		if buf, err = appendEnvelope(buf[:0], env); err != nil {
			t.Fatal(err)
		}
	})
	if allocs != 0 {
		t.Fatalf("encoding an outcome allocates %.1f times, want 0", allocs)
	}
	protoAllocs := testing.AllocsPerRun(200, func() {
		buf, _ = proto.MarshalOptions{}.MarshalAppend(buf[:0], out)
	})
	fmt.Printf("proto.MarshalAppend: %.1f allocs, appendWriteOutcome: %.1f\n", protoAllocs, allocs)
}
