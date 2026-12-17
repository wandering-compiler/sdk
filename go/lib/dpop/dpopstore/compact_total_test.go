package dpopstore_test

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"testing"
	"time"

	"github.com/redis/rueidis"

	"github.com/wandering-compiler/sdk/go/lib/dpop"
	"github.com/wandering-compiler/sdk/go/lib/dpop/dpopstore"
)

// totalCounted sums the store's total counters in Redis (<prefix>{t}:…).
func totalCounted(t *testing.T, c rueidis.Client, prefix string) int64 {
	t.Helper()
	ctx := context.Background()
	keys := mustKeys(t, c, prefix+"{t}:*")
	var n int64
	for _, k := range keys {
		v, err := c.Do(ctx, c.B().Get().Key(k).Build()).ToString()
		if err != nil {
			t.Fatal(err)
		}
		i, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			t.Fatal(err)
		}
		n += i
	}
	return n
}

func waitFor(t *testing.T, what string, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !ok() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// liveOrMini opens the Redis of a test twice: two clients of one server,
// as two replicas have.
func liveOrMini(t *testing.T) map[string]func(t *testing.T) (rueidis.Client, rueidis.Client) {
	return map[string]func(t *testing.T) (rueidis.Client, rueidis.Client){
		"miniredis": func(t *testing.T) (rueidis.Client, rueidis.Client) {
			mr, c := miniClient(t)
			return c, newClient(t, mr.Addr())
		},
		"live": func(t *testing.T) (rueidis.Client, rueidis.Client) {
			addr := liveAddr(t)
			return newClient(t, addr), newClient(t, addr)
		},
	}
}

// Two replicas — two stores, each with a client of its own, on one Redis
// and one prefix: a jti one recorded is a repeat on the other, whatever
// the other's estimate of the total (the replay check is the script's, on
// every Record).
func TestCompactRedisJTIStore_ReplayRefusedAcrossStores(t *testing.T) {
	for name, open := range liveOrMini(t) {
		t.Run(name, func(t *testing.T) {
			first, second := open(t)
			prefix := "w17:test:dpop:" + randomSuffix(t) + ":"
			a := newCompact(t, first, prefix, 0, 0)
			b := newCompact(t, second, prefix, 0, 0)
			ctx := context.Background()
			now := time.Now()
			for i := range 20 {
				key := fmt.Sprint("tp\x00", i)
				if _, created, err := a.Record(ctx, jk(key), dpop.JTIRecord{Thumbprint: "tp", ProofSum: ph(hexHash(i)), FirstSeen: now}, time.Minute); err != nil || !created {
					t.Fatalf("a %d: %v %v", i, created, err)
				}
				got, created, err := b.Record(ctx, jk(key), dpop.JTIRecord{Thumbprint: "tp", ProofSum: ph(hexHash(1000 + i)), FirstSeen: now.Add(time.Second)}, time.Minute)
				if err != nil || created || got.ProofSum != ph(hexHash(i)) || !got.FirstSeen.Equal(now.Truncate(time.Millisecond)) {
					t.Fatalf("b %d = (%+v, %v, %v), want a's record", i, got, created, err)
				}
			}
			// And through two verifiers: the second refuses the replay.
			va, err := dpop.NewVerifier(dpop.Config{Origin: "https://api.example.com", JTIs: a, MintJTIs: dpop.NewMemoryJTIStore(0)})
			if err != nil {
				t.Fatal(err)
			}
			vb, err := dpop.NewVerifier(dpop.Config{Origin: "https://api.example.com", JTIs: b, MintJTIs: dpop.NewMemoryJTIStore(0), ReuseWindow: -1})
			if err != nil {
				t.Fatal(err)
			}
			key, err := dpop.GenerateKey(dpop.KeyP256)
			if err != nil {
				t.Fatal(err)
			}
			proof, err := dpop.NewProof(key, "GET", "https://api.example.com/r", "tok", "")
			if err != nil {
				t.Fatal(err)
			}
			req := dpop.Request{Method: "GET", Path: "/r", Proofs: []string{proof}, AccessToken: "tok", Binding: key.Thumbprint()}
			if _, err := va.Verify(ctx, req); err != nil {
				t.Fatal(err)
			}
			if _, err := vb.Verify(ctx, req); !errors.Is(err, dpop.ErrReplay) {
				t.Fatalf("the other replica = %v, want ErrReplay", err)
			}
		})
	}
}

// The store's recorded proofs reach its total counter in Redis within the
// flush interval, without a Record waiting for them.
func TestCompactRedisJTIStore_TotalFlushInterval(t *testing.T) {
	for name, open := range liveOrMini(t) {
		t.Run(name, func(t *testing.T) {
			c, _ := open(t)
			prefix := "w17:test:dpop:" + randomSuffix(t) + ":"
			s := newCompact(t, c, prefix, 0, 0, dpopstore.WithRedisTotalFlushInterval(20*time.Millisecond))
			now := time.Now()
			for i := range 7 {
				if _, created, err := s.Record(context.Background(), jk(fmt.Sprint("tp\x00", i)), dpop.JTIRecord{Thumbprint: "tp", ProofSum: ph("h"), FirstSeen: now}, time.Minute); err != nil || !created {
					t.Fatal(created, err)
				}
			}
			waitFor(t, "the flush", func() bool { return totalCounted(t, c, prefix) == 7 })
			// A repeat or a refusal adds nothing.
			if _, created, err := s.Record(context.Background(), jk("tp\x000"), dpop.JTIRecord{Thumbprint: "tp", ProofSum: ph("h"), FirstSeen: now}, time.Minute); err != nil || created {
				t.Fatal(created, err)
			}
			time.Sleep(60 * time.Millisecond)
			if n := totalCounted(t, c, prefix); n != 7 {
				t.Fatalf("counted %d after a repeat, want 7", n)
			}
			for _, k := range mustKeys(t, c, prefix+"{t}:*") {
				ms, _ := c.Do(context.Background(), c.B().Pttl().Key(k).Build()).AsInt64()
				if ttl := time.Duration(ms) * time.Millisecond; ttl <= 0 || ttl > (dpopstore.CompactBuckets+2)*time.Minute/dpopstore.CompactBuckets {
					t.Errorf("%s: ttl %v", k, ttl)
				}
			}
		})
	}
}

func mustKeys(t *testing.T, c rueidis.Client, pattern string) []string {
	t.Helper()
	k, err := c.Do(context.Background(), c.B().Keys().Pattern(pattern).Build()).AsStrSlice()
	if err != nil {
		t.Fatal(err)
	}
	return k
}

// Close flushes what the store recorded since the last flush: with an
// interval of an hour, nothing reaches Redis before it, all after it.
func TestCompactRedisJTIStore_CloseFlushes(t *testing.T) {
	for name, open := range liveOrMini(t) {
		t.Run(name, func(t *testing.T) {
			c, _ := open(t)
			prefix := "w17:test:dpop:" + randomSuffix(t) + ":"
			s := newCompact(t, c, prefix, 0, 0, dpopstore.WithRedisTotalFlushInterval(time.Hour))
			now := time.Now()
			for i := range 5 {
				if _, _, err := s.Record(context.Background(), jk(fmt.Sprint("tp\x00", i)), dpop.JTIRecord{Thumbprint: "tp", ProofSum: ph("h"), FirstSeen: now}, time.Minute); err != nil {
					t.Fatal(err)
				}
			}
			if n := totalCounted(t, c, prefix); n != 0 {
				t.Fatalf("counted %d before Close, want 0 (the interval is an hour)", n)
			}
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
			if n := totalCounted(t, c, prefix); n != 5 {
				t.Fatalf("counted %d after Close, want 5", n)
			}
			if err := s.Close(); err != nil { // idempotent, flushes nothing twice
				t.Fatal(err)
			}
			if n := totalCounted(t, c, prefix); n != 5 {
				t.Fatalf("counted %d after a second Close, want 5", n)
			}
		})
	}
}

// The total cap across replicas is reached through the estimate: once one
// replica's proofs are flushed, the other — which recorded none of them —
// refuses within about one flush interval, having accepted only what it
// recorded before its reading caught up.
func TestCompactRedisJTIStore_CapReachedThroughTheEstimate(t *testing.T) {
	for name, open := range liveOrMini(t) {
		t.Run(name, func(t *testing.T) {
			first, second := open(t)
			prefix := "w17:test:dpop:" + randomSuffix(t) + ":"
			const capacity = 5
			every := dpopstore.WithRedisTotalFlushInterval(20 * time.Millisecond)
			a := newCompact(t, first, prefix, 0, capacity, every)
			b := newCompact(t, second, prefix, 0, capacity, every)
			ctx := context.Background()
			now := time.Now()
			rec := func(s *dpopstore.CompactRedisJTIStore, tp string) error {
				_, _, err := s.Record(ctx, jk(tp+"\x00j"), dpop.JTIRecord{Thumbprint: tp, ProofSum: ph("h"), FirstSeen: now}, time.Minute)
				return err
			}
			for i := range capacity {
				if err := rec(a, fmt.Sprint("a", i)); err != nil {
					t.Fatal(err)
				}
			}
			// The replica that recorded them is full at once.
			if err := rec(a, "a-over"); !errors.Is(err, dpop.ErrJTIStoreFull) {
				t.Fatalf("a over its cap = %v, want ErrJTIStoreFull", err)
			}
			waitFor(t, "a's flush", func() bool { return totalCounted(t, first, prefix) == capacity })
			accepted := 0
			deadline := time.Now().Add(5 * time.Second)
			for {
				err := rec(b, fmt.Sprint("b", accepted))
				if errors.Is(err, dpop.ErrJTIStoreFull) {
					break
				}
				if err != nil {
					t.Fatal(err)
				}
				accepted++
				if time.Now().After(deadline) {
					t.Fatalf("b accepted %d and never saw the cap", accepted)
				}
				time.Sleep(5 * time.Millisecond)
			}
			// b's first Record runs before its first reading: the lag.
			if accepted > 3 {
				t.Errorf("b accepted %d past the cap, want at most a few (its reading lags about one interval)", accepted)
			}
		})
	}
}

// A new bucket carries the buckets still counted over from the last
// reading, and room frees as the bucket that held the entries leaves the
// window — judged by rec.FirstSeen, with nothing flushed to Redis yet.
func TestCompactRedisJTIStore_EstimateFollowsTheBuckets(t *testing.T) {
	_, c := miniClient(t)
	prefix := "w17:t:" + randomSuffix(t) + ":"
	s := newCompact(t, c, prefix, 0, 3, dpopstore.WithRedisTotalFlushInterval(time.Hour))
	const ttl = 800 * time.Millisecond // a bucket of 100 ms
	bucket := ttl / dpopstore.CompactBuckets
	base := time.UnixMilli(1_800_000_000_000)
	ctx := context.Background()
	n := 0
	rec := func(at time.Time) error {
		n++
		tp := fmt.Sprint("tp", n)
		_, _, err := s.Record(ctx, jk(tp+"\x00j"), dpop.JTIRecord{Thumbprint: tp, ProofSum: ph("h"), FirstSeen: at}, ttl)
		return err
	}
	for range 3 {
		if err := rec(base); err != nil {
			t.Fatal(err)
		}
	}
	for j := 1; j <= dpopstore.CompactBuckets; j++ {
		if err := rec(base.Add(time.Duration(j) * bucket)); !errors.Is(err, dpop.ErrJTIStoreFull) {
			t.Fatalf("%d buckets later = %v, want ErrJTIStoreFull (the first bucket is still counted)", j, err)
		}
	}
	if err := rec(base.Add((dpopstore.CompactBuckets + 1) * bucket)); err != nil {
		t.Fatalf("once the first bucket left the window: %v", err)
	}
	// The past buckets' counts are flushed once the bucket changes; the
	// current one's waits for the interval.
	waitFor(t, "the first bucket's flush", func() bool { return totalCounted(t, c, prefix) == 3 })
	time.Sleep(20 * time.Millisecond)
	if got := totalCounted(t, c, prefix); got != 3 {
		t.Fatalf("counted %d, want the first bucket's 3", got)
	}
}
