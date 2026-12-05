package eventbus

import (
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

// An existing stream that already carries every setting w17 manages is used
// as it is (no update request); one that differs in any of them is updated.
func TestStreamConfigHolds(t *testing.T) {
	want := jetstream.StreamConfig{
		Subjects: []string{"c.>"}, Retention: jetstream.WorkQueuePolicy, Discard: jetstream.DiscardOld,
		MaxAge: time.Hour, MaxMsgs: -1, AllowMsgSchedules: true, AllowRollup: true,
	}
	if !streamConfigHolds(want, want) {
		t.Error("an identical stream would be updated")
	}
	// The server answers a config sent without a message limit (0) with -1.
	unset := want
	unset.MaxMsgs = 0
	if !streamConfigHolds(want, unset) {
		t.Error("MaxMsgs 0 and -1 (both: no limit) read as different")
	}
	more := want
	more.Subjects = []string{"other.>", "c.>"}
	if !streamConfigHolds(more, want) {
		t.Error("a stream listing more subjects would be updated")
	}
	for name, change := range map[string]func(*jetstream.StreamConfig){
		"subjects":  func(c *jetstream.StreamConfig) { c.Subjects = []string{"x.>"} },
		"retention": func(c *jetstream.StreamConfig) { c.Retention = jetstream.LimitsPolicy },
		"discard":   func(c *jetstream.StreamConfig) { c.Discard = jetstream.DiscardNew },
		"max age":   func(c *jetstream.StreamConfig) { c.MaxAge = time.Minute },
		"max msgs":  func(c *jetstream.StreamConfig) { c.MaxMsgs = 10 },
		"schedules": func(c *jetstream.StreamConfig) { c.AllowMsgSchedules = false },
		"rollup":    func(c *jetstream.StreamConfig) { c.AllowRollup = false },
	} {
		have := want
		change(&have)
		if streamConfigHolds(have, want) {
			t.Errorf("%s differs and the stream would not be updated", name)
		}
	}
}
