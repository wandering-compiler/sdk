//go:build !race

// The race detector changes what escapes and allocates, so allocation counts
// are only measured without it.

package dpopstore

import (
	"context"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/wandering-compiler/sdk/go/lib/dpop"
)

// The compact store's request path, pinned, against the live Redis
// (W17_REDIS_ADDR: AllocsPerRun counts the whole process, so an in-process
// miniredis would count the server too). Before
// the total counter left it (sdk 9851a906: one pipeline of the EVALSHA,
// the total's INCR, its first PEXPIRE, every argument boxed per call),
// round took 32 allocations and a Record 32; now 11 each. Now round is one EVALSHA sent
// as a prepared command, its constant arguments boxed once per store or
// bucket; of what is left, go-redis's command, reply and connection
// handling are most.
func TestCompactRound_Allocations(t *testing.T) {
	addr := os.Getenv("W17_REDIS_ADDR")
	if addr == "" {
		if os.Getenv("W17_REQUIRE_LIVE_REDIS") == "1" {
			t.Fatal("W17_REQUIRE_LIVE_REDIS=1 but W17_REDIS_ADDR is not set — refusing to skip-green")
		}
		t.Skip("W17_REDIS_ADDR not set — live Redis test skipped")
	}
	c := redis.NewClient(&redis.Options{Addr: addr})
	t.Cleanup(func() { _ = c.Close() })
	s, err := NewCompactRedisJTIStore(c, WithRedisTotalFlushInterval(time.Hour),
		WithRedisPrefix("w17:test:alloc:"+strconv.FormatInt(time.Now().UnixNano(), 36)+":"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	ctx := context.Background()
	now := time.Now()
	keys := make([]string, 1000)
	for i := range keys {
		keys[i] = "tp\x00" + strconv.Itoa(i)
	}
	i := 0
	record := func() {
		i++
		if _, _, err := s.Record(ctx, keys[i%len(keys)], dpop.JTIRecord{Thumbprint: "tp", ProofHash: "h", FirstSeen: now}, time.Hour); err != nil {
			t.Fatal(err)
		}
	}
	record()
	k := s.keys(keys[0], dpop.JTIRecord{Thumbprint: "tp", FirstSeen: now}, time.Hour)
	val := encodeCompact(dpop.JTIRecord{Thumbprint: "tp", ProofHash: "h", FirstSeen: now})
	gotRound := testing.AllocsPerRun(500, func() {
		if _, _, err := s.round(ctx, k, val, false); err != nil {
			t.Fatal(err)
		}
	})
	if gotRound != 11 {
		t.Errorf("round: %v allocations, want 11", gotRound)
	}
	if got := testing.AllocsPerRun(500, record); got != 11 {
		t.Errorf("Record: %v allocations, want 11", got)
	}
}
