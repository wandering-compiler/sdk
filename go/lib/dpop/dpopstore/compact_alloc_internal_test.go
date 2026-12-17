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

	"github.com/redis/rueidis"

	"github.com/wandering-compiler/sdk/go/internal/redisclient"
	"github.com/wandering-compiler/sdk/go/lib/dpop"
)

// The compact store's request path, pinned, against the live Redis
// (W17_REDIS_ADDR: AllocsPerRun counts the whole process, so an in-process
// miniredis would count the server too). Before the total counter left it
// (sdk 9851a906: one pipeline of the EVALSHA, the total's INCR, its first
// PEXPIRE, every argument boxed per call), round took 32 allocations and a
// Record 32; with go-redis and the counter off the path, 11 each. On
// rueidis, which pools its commands and replies, round of a repeat (the
// stored record read back) takes at most 10 and a Record of a fresh proof
// at most 3; fewer when its pools happen to be warm. A garbage collection
// empties those pools, and a run it lands in counts the refills, so each
// count is the lowest of three runs, and the pin is a ceiling.
func TestCompactRound_Allocations(t *testing.T) {
	addr := os.Getenv("W17_REDIS_ADDR")
	if addr == "" {
		if os.Getenv("W17_REQUIRE_LIVE_REDIS") == "1" {
			t.Fatal("W17_REQUIRE_LIVE_REDIS=1 but W17_REDIS_ADDR is not set — refusing to skip-green")
		}
		t.Skip("W17_REDIS_ADDR not set — live Redis test skipped")
	}
	c, err := rueidis.NewClient(rueidis.ClientOption{InitAddress: []string{addr}, DisableCache: true, ForceSingleClient: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	s, err := NewCompactRedisJTIStore(redisclient.Wrap(c), WithRedisTotalFlushInterval(time.Hour),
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
		if _, _, err := s.Record(ctx, jk(keys[i%len(keys)]), dpop.JTIRecord{Thumbprint: "tp", ProofSum: ph("h"), FirstSeen: now}, time.Hour); err != nil {
			t.Fatal(err)
		}
	}
	record()
	k := s.keys(jk(keys[0]), dpop.JTIRecord{Thumbprint: "tp", FirstSeen: now}, time.Hour)
	val := encodeCompact(dpop.JTIRecord{Thumbprint: "tp", ProofSum: ph("h"), FirstSeen: now})
	lowest := func(f func()) float64 {
		n := testing.AllocsPerRun(500, f)
		for range 2 {
			n = min(n, testing.AllocsPerRun(500, f))
		}
		return n
	}
	gotRound := lowest(func() {
		if _, _, err := s.round(ctx, k, val, false); err != nil {
			t.Fatal(err)
		}
	})
	if gotRound > 10 {
		t.Errorf("round: %v allocations, want at most 10", gotRound)
	}
	if got := lowest(record); got > 3 {
		t.Errorf("Record: %v allocations, want at most 3", got)
	}
}
