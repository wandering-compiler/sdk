package restgw

import (
	"context"
	"testing"
	"time"

	"github.com/wandering-compiler/sdk/go/lib/eventbus"
)

// On a row-scoped hub a client is filtered by the data scopes it had at
// connect. The re-auth watchdog publishes the principal's current AuthResp,
// and the hub ended the client only when its LABELS changed: a scope value
// that moved while the labels stayed (an axis carried in scopes, not in
// labels) kept filtering by the old value for the life of the stream. A
// change of either ends the client, so it reconnects on the fresh principal;
// an unchanged verdict keeps it.
func TestHub_ScopesChangedUnderTheWatchdogEndTheClient(t *testing.T) {
	labelsOf := func([]byte) map[string]string { return map[string]string{"org": "x"} }
	scopesOf := func(b []byte) map[string]string { return map[string]string{"org_id": "x", "user_id": string(b)} }
	transcode := func(string, []byte) ([]byte, map[string]string, bool, error) {
		return []byte("{}"), map[string]string{"org": "x"}, false, nil
	}
	for _, c := range []struct {
		name  string
		next  string
		ended bool
	}{{"same scopes, other bytes", "alice ", false}, {"a scope moved", "bob", true}} {
		e := NewEventbusEventSource(eventbus.NewMemoryBus(), []string{"c"}, transcode, labelsOf).
			WithRowScopes([]string{"org_id"}, []string{"user_id"}, func(b []byte) map[string]string {
				// "alice " is alice: the bytes differ, the scopes do not.
				if string(b) == "alice " {
					b = []byte("alice")
				}
				return scopesOf(b)
			})
		watch := &streamPrincipal{userData: []byte("alice"), changed: make(chan struct{}, 1)}
		ctx, cancel := context.WithCancel(context.WithValue(context.Background(), streamPrincipalKey{}, watch))
		out, err := e.Subscribe(ctx, []string{"t"}, []byte("alice"))
		if err != nil {
			t.Fatal(err)
		}
		watch.publish([]byte(c.next))
		select {
		case _, ok := <-out:
			if ok {
				t.Fatalf("%s: unexpected frame", c.name)
			}
			if !c.ended {
				t.Errorf("%s: the client was ended although its labels and scopes are unchanged", c.name)
			}
		case <-time.After(500 * time.Millisecond):
			if c.ended {
				t.Errorf("%s: the client keeps filtering by its connect-time scopes", c.name)
			}
		}
		cancel()
	}
}
