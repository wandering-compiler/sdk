package eventbus_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/wandering-compiler/sdk/go/lib/eventbus"
)

// legacyNatsDSN is a nats-server older than 2.12 (no message schedules),
// started with -js; without it these tests skip.
func legacyNatsDSN(t *testing.T) string {
	t.Helper()
	dsn := os.Getenv("W17_TEST_NATS_LEGACY_DSN")
	if dsn == "" {
		t.Skip("W17_TEST_NATS_LEGACY_DSN is not set (a nats-server < 2.12 with JetStream)")
	}
	return dsn
}

// A broker without message schedules accepts the schedule stream (it ignores
// the field it does not know) and stores the scheduled publish as a plain
// message that never fires. The emit must be refused, by name, instead of
// reporting success; an at-once emit and a subscription on the same broker
// keep working.
func TestNatsBus_DelayedEvent_RefusedWithoutMessageSchedules(t *testing.T) {
	dsn := legacyNatsDSN(t)
	run := fmt.Sprintf("lg%d", time.Now().UnixNano())
	channel := run + "-orders"
	obs := &recordingObserver{}
	pub, err := eventbus.NewNatsBus(eventbus.NatsBusOptions{DSN: dsn, DurablePrefix: run + "pub", Observer: obs})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pub.Close(timeout(t, 5*time.Second)) })
	sub := newNats(t, dsn, run+"sub")
	var d delivered
	subscribeAll(t, sub, channel, &d)

	err = pub.DispatchAt(context.Background(), channel, "order.reminder", wrapperspb.String("remind"), time.Now().Add(2*time.Second))
	if !errors.Is(err, eventbus.ErrNoMessageSchedules) {
		t.Fatalf("DispatchAt on a broker without message schedules: err = %v, want ErrNoMessageSchedules", err)
	}
	if !strings.Contains(err.Error(), "2.12") {
		t.Errorf("the refusal does not name the server version it needs: %v", err)
	}
	if _, fails, _, _, _ := obs.snapshots(); fails == 0 {
		t.Error("the refused delayed emit was not reported to the Observer")
	}

	// The neighbour: an at-once event on the same broker is delivered.
	if err := pub.Dispatch(context.Background(), channel, "order.now", wrapperspb.String("now")); err != nil {
		t.Fatalf("Dispatch: %v", err)
	}
	waitFor(t, 5*time.Second, "at-once event delivered", func() bool { return d.n.Load() >= 1 })
}

// The boot check: a binary whose bundle emits delayed events asks before it
// serves, so a broker that would keep every delayed event for ever stops the
// boot instead of losing them one at a time.
func TestCheckDelayed_RefusesANatsServerWithoutMessageSchedules(t *testing.T) {
	dsn := legacyNatsDSN(t)
	bus := newNats(t, dsn, fmt.Sprintf("ck%d", time.Now().UnixNano()))
	err := eventbus.CheckDelayed(context.Background(), bus, "orders")
	if !errors.Is(err, eventbus.ErrNoMessageSchedules) {
		t.Fatalf("CheckDelayed on a broker without message schedules: err = %v, want ErrNoMessageSchedules", err)
	}
	// No delayed channel: nothing to ask, nothing refused.
	if err := eventbus.CheckDelayed(context.Background(), bus); err != nil {
		t.Errorf("CheckDelayed with no channel: %v", err)
	}
}
