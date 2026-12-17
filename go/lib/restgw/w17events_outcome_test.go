package restgw_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/encoding/protowire"

	"github.com/wandering-compiler/sdk/go/lib/eventbus"
	"github.com/wandering-compiler/sdk/go/lib/reqmeta"
	"github.com/wandering-compiler/sdk/go/lib/restgw"
	w17pb "github.com/wandering-compiler/sdk/go/pb/w17"
)

// authRespOf is a marshalled auth response carrying userID as field 2,
// the user_id of every auth response by contract.
func authRespOf(userID string) []byte {
	b := protowire.AppendTag(nil, 2, protowire.BytesType)
	return protowire.AppendString(b, userID)
}

// nextEvent is the next frame on ch within d, or false.
func nextEvent(ch <-chan restgw.Event, d time.Duration) (restgw.Event, bool) {
	select {
	case ev, ok := <-ch:
		return ev, ok
	case <-time.After(d):
		return restgw.Event{}, false
	}
}

// TestEventbusEventSource_WriteOutcomeReachesItsCallerOnly — a batched
// write's outcome goes to the connections of the user who sent the row:
// not to another user of the same organization, not to an anonymous
// client, and an outcome without a user to nobody. The routing fields
// never reach the frame.
func TestEventbusEventSource_WriteOutcomeReachesItsCallerOnly(t *testing.T) {
	for _, isolation := range []bool{false, true} {
		bus := eventbus.NewMemoryBus()
		var labels restgw.PrincipalLabelsFunc
		if isolation {
			// Everyone in one organization: labels would admit them all.
			labels = func(reqmeta.Principal) map[string]string { return map[string]string{"org_id": "o1"} }
		}
		source := restgw.NewEventbusEventSource(bus, []string{"hub"}, rawTranscode, labels)
		ctx, cancel := context.WithCancel(context.Background())
		topics := []string{eventbus.W17WrittenTopic, eventbus.W17FailedTopic}
		alice, err := source.Subscribe(ctx, topics, reqmeta.PrincipalFromBytes(authRespOf("alice")))
		if err != nil {
			t.Fatal(err)
		}
		alice2, _ := source.Subscribe(ctx, topics, reqmeta.PrincipalFromBytes(authRespOf("alice"))) // a second tab
		bob, _ := source.Subscribe(ctx, topics, reqmeta.PrincipalFromBytes(authRespOf("bob")))
		anon, _ := source.Subscribe(ctx, topics, reqmeta.Principal{})

		publish := eventbus.PublishWriteOutcome(bus, "hub").PublishOutcome
		if err := publish(ctx, true, &w17pb.WriteOutcome{Method: "S.M", Id: "r1", User: "alice", Labels: map[string]string{"org_id": "o1"}}); err != nil {
			t.Fatal(err)
		}
		if err := publish(ctx, false, &w17pb.WriteOutcome{Method: "S.M", Id: "r2", User: "alice", Code: "INVALID_ARGUMENT", Reason: "UNIQUE_VIOLATION"}); err != nil {
			t.Fatal(err)
		}
		if err := publish(ctx, true, &w17pb.WriteOutcome{Method: "S.M", Id: "r3"}); err != nil { // no user
			t.Fatal(err)
		}

		for _, ch := range []<-chan restgw.Event{alice, alice2} {
			// The memory bus does not order deliveries: collect two frames.
			got := map[string]string{}
			for range 2 {
				ev, ok := nextEvent(ch, time.Second)
				if !ok {
					t.Fatalf("isolation=%v: got %v, want two frames", isolation, got)
				}
				got[ev.Topic] = string(ev.Data)
			}
			if w := got[eventbus.W17WrittenTopic]; !strings.Contains(w, `"r1"`) || strings.Contains(w, "alice") || strings.Contains(w, "o1") {
				t.Fatalf("isolation=%v: written frame %q (routing fields must not leak)", isolation, w)
			}
			if f := got[eventbus.W17FailedTopic]; !strings.Contains(f, `"r2"`) || !strings.Contains(f, "UNIQUE_VIOLATION") || strings.Contains(f, "alice") {
				t.Fatalf("isolation=%v: failed frame %q", isolation, f)
			}
			if ev, ok := nextEvent(ch, 50*time.Millisecond); ok {
				t.Fatalf("isolation=%v: the userless outcome reached a client: %q", isolation, ev.Data)
			}
		}
		for name, ch := range map[string]<-chan restgw.Event{"bob": bob, "anonymous": anon} {
			if ev, ok := nextEvent(ch, 50*time.Millisecond); ok {
				t.Fatalf("isolation=%v: %s received another caller's outcome: %s %q", isolation, name, ev.Topic, ev.Data)
			}
		}
		cancel()
	}
}
