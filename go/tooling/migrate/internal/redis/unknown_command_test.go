package redis_test

import (
	"strings"
	"testing"

	applyfetchpb "github.com/wandering-compiler/sdk/go/pb/applyfetch"
)

// A command line the store does not recognise fails the migration — it is not
// skipped — and the migration is not recorded as applied.
func TestApply_UnknownCommandFailsTheMigration_Live(t *testing.T) {
	a, mr := liveApplier(t)
	err := a.Apply(liveCtx(t), &applyfetchpb.Migration{
		Id:    "20260401T000009Z",
		UpSql: "SET a 1\nFROBNICATE a\nSET b 2",
	})
	if err == nil || !strings.Contains(err.Error(), "FROBNICATE") {
		t.Fatalf("an unrecognised command line did not fail the migration: %v", err)
	}
	if mr.Exists("b") {
		t.Error("the line after the unrecognised one ran")
	}
	if mr.Exists("w17:migrations") && mr.HGet("w17:migrations", "20260401T000009Z") != "" {
		t.Error("a migration that failed on an unrecognised line was recorded as applied")
	}
}

// A line the client's command builder cannot send (an empty command name,
// or a SUBSCRIBE that would turn the connection into a subscriber) fails
// the migration with an error, never a panic.
func TestApply_UnsendableCommandFailsTheMigration_Live(t *testing.T) {
	for _, line := range []string{`"" a`, "SUBSCRIBE ch", "psubscribe ch:*"} {
		a, mr := liveApplier(t)
		err := a.Apply(liveCtx(t), &applyfetchpb.Migration{Id: "20260401T000010Z", UpSql: line + "\nSET b 2"})
		if err == nil {
			t.Errorf("%q: the migration did not fail", line)
		}
		if mr.Exists("b") {
			t.Errorf("%q: the line after it ran", line)
		}
	}
}

// A command line naming several keys is sent as is: the client talks to
// one server, so keys in different cluster slots are no concern of it
// (a cluster DSN is refused). The rename EVAL the emitter writes names two.
func TestApply_MultiKeyLineAcrossSlots_Live(t *testing.T) {
	a, mr := liveApplier(t)
	if err := mr.Set("old:1", "v"); err != nil {
		t.Fatal(err)
	}
	body := `EVAL "if redis.call('EXISTS', KEYS[1]) == 1 then redis.call('RENAME', KEYS[1], KEYS[2]) end return 0" 2 old:1 new:1`
	if err := a.Apply(liveCtx(t), &applyfetchpb.Migration{Id: "20260401T000011Z", UpSql: body}); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if got, _ := mr.Get("new:1"); got != "v" || mr.Exists("old:1") {
		t.Errorf("rename across slots did not run: new:1=%q old:1 exists=%v", got, mr.Exists("old:1"))
	}
}
