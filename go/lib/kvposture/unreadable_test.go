package kvposture

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/rueidis"

	"github.com/wandering-compiler/sdk/go/internal/redisclient"
)

// A server that will not say its eviction policy (a managed Redis with
// CONFIG disabled) gets a debug line and nothing louder: the check is
// advisory, and boot carries on at once.
func TestWarnIfEvicting_UnreadablePolicyLogsAtDebugOnly(t *testing.T) {
	srv := miniredis.RunT(t) // answers data commands, refuses CONFIG
	client, err := rueidis.NewClient(rueidis.ClientOption{InitAddress: []string{srv.Addr()}, DisableCache: true, ForceSingleClient: true})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	if err := client.Do(context.Background(), client.B().ConfigGet().Parameter("maxmemory-policy").Build()).Error(); err == nil {
		t.Skip("this server answers CONFIG GET; the unreadable path is not reachable with it")
	}

	var buf bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug})))
	defer slog.SetDefault(prev)

	done := make(chan struct{})
	go func() {
		WarnIfEvicting(context.Background(), "catalog-redis", redisclient.Wrap(client))
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the posture check held boot")
	}

	out := buf.String()
	if !strings.Contains(out, "level=DEBUG") || !strings.Contains(out, "not readable") {
		t.Errorf("want a debug line saying the policy is not readable; log = %q", out)
	}
	for _, loud := range []string{"level=WARN", "level=ERROR"} {
		if strings.Contains(out, loud) {
			t.Errorf("an unreadable policy logged at %s: %q", loud, out)
		}
	}
}
