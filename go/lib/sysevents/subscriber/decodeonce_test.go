//go:build !race

package subscriber

import (
	"testing"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoregistry"

	"github.com/wandering-compiler/sdk/go/lib/redact"
)

// ceilBody: what decoding one recorded body costs — a message with a nested
// one, decoded once (dynamicpb here: the test's types are not generated).
const ceilBody = 18

// The bodies are redacted at the source, so the subscriber decodes each
// once: no re-encoding through the plan and second decode as it took when
// the stream carried them whole. The old round trip is measured beside it.
func TestBody_DecodesOnce(t *testing.T) {
	setup(t)
	s := &runner{types: new(protoregistry.Types)}
	b := mustRecord(t, newReq("t", "hunter2", "n", "tok"))
	once := testing.AllocsPerRun(200, func() { _ = s.body(reqDesc, b) })
	roundTrip := testing.AllocsPerRun(200, func() {
		m := s.newMessage(reqDesc)
		_ = proto.Unmarshal(b, m)
		clean, _, _ := redact.Default.Append(nil, m, 0)
		out := s.newMessage(reqDesc)
		_ = proto.Unmarshal(clean, out)
	})
	t.Logf("one body: %v allocations decoded once, %v through the old round trip", once, roundTrip)
	if once > ceilBody {
		t.Errorf("one body: %v allocations, ceiling %v", once, ceilBody)
	}
	if got := s.body(reqDesc, b); str(got, "title") != "t" || str(got, "password") != "" || str(got, "inner", "token") != "" {
		t.Fatalf("decoded %v", got)
	}
}
