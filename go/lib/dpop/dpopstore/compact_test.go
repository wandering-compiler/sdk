package dpopstore_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"

	"github.com/wandering-compiler/sdk/go/lib/dpop"
	"github.com/wandering-compiler/sdk/go/lib/dpop/dpopstore"
)

func compactHarness(client redis.Cmdable, advance func(t *testing.T, d time.Duration)) harness {
	return harness{
		newStore: func(t *testing.T, maxPerKey, maxTotal int) dpop.JTIStore {
			return newCompact(t, client, "w17:test:dpop:"+randomSuffix(t)+":", maxPerKey, maxTotal)
		},
		advance: advance,
	}
}

func newCompact(t *testing.T, client redis.Cmdable, prefix string, maxPerKey, maxTotal int, opts ...dpopstore.RedisOption) *dpopstore.CompactRedisJTIStore {
	t.Helper()
	s, err := dpopstore.NewCompactRedisJTIStore(client, append([]dpopstore.RedisOption{
		dpopstore.WithRedisPrefix(prefix),
		dpopstore.WithRedisMaxPerKey(maxPerKey),
		dpopstore.WithRedisMaxEntries(maxTotal)}, opts...)...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func miniClient(t *testing.T) (*miniredis.Miniredis, *redis.Client) {
	t.Helper()
	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	return mr, client
}

// liveClient is a client of the Redis at W17_REDIS_ADDR; CI sets
// W17_REQUIRE_LIVE_REDIS=1 so the live tests cannot skip.
func liveClient(t *testing.T) *redis.Client {
	t.Helper()
	addr := os.Getenv("W17_REDIS_ADDR")
	if addr == "" {
		if os.Getenv("W17_REQUIRE_LIVE_REDIS") == "1" {
			t.Fatal("W17_REQUIRE_LIVE_REDIS=1 but W17_REDIS_ADDR is not set — refusing to skip-green")
		}
		t.Skip("W17_REDIS_ADDR not set — live Redis test skipped")
	}
	client := redis.NewClient(&redis.Options{Addr: addr})
	t.Cleanup(func() { _ = client.Close() })
	return client
}

// hexHash is a proof hash as the verifier makes it: 64 lowercase hex.
func hexHash(i int) string { return fmt.Sprintf("%064x", i+1) }

func TestCompactRedisJTIStore_Contract(t *testing.T) {
	mr, client := miniClient(t)
	runContract(t, compactHarness(client, func(_ *testing.T, d time.Duration) { mr.FastForward(d) }))
}

func TestCompactRedisJTIStore_Contract_Live(t *testing.T) {
	client := liveClient(t)
	runContract(t, compactHarness(client, func(_ *testing.T, d time.Duration) { time.Sleep(d) }))
}

// An accepted proof is one short key with the ttl, holding first seen and
// the proof hash; the counters expire on their own; nothing outlives them.
func TestCompactRedisJTIStore_LayoutAndTTL(t *testing.T) {
	mr, client := miniClient(t)
	s := newCompact(t, client, "w17:dpop:app:rest:b:", 0, 0)
	now := time.UnixMilli(1_800_000_000_123)
	rec := dpop.JTIRecord{Thumbprint: "tp", ProofHash: hexHash(7), FirstSeen: now}
	if _, created, err := s.Record(context.Background(), "tp\x00j", rec, 4*time.Minute); err != nil || !created {
		t.Fatal(created, err)
	}
	// The store's counter is written by the flush; Close flushes.
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	var entry string
	for _, k := range mr.Keys() {
		ttl := mr.TTL(k)
		if ttl <= 0 || ttl > 4*time.Minute+3*30*time.Second {
			t.Errorf("%s: ttl %v", k, ttl)
		}
		if !strings.Contains(strings.TrimPrefix(k, "w17:dpop:app:rest:b:"), ":") {
			entry = k
		}
	}
	// The entry, the key's counter and the store's counter.
	if n := len(mr.Keys()); n != 3 {
		t.Fatalf("keys = %v, want the entry and two counters", mr.Keys())
	}
	// prefix + "{" + 12 + "}" + 22.
	if want := len("w17:dpop:app:rest:b:") + 36; len(entry) != want {
		t.Errorf("entry %q: %d bytes, want %d", entry, len(entry), want)
	}
	if ttl := mr.TTL(entry); ttl != 4*time.Minute {
		t.Errorf("entry ttl %v, want the jti ttl", ttl)
	}
	v, _ := mr.Get(entry)
	if len(v) != 8+1+32 {
		t.Errorf("value of %d bytes, want 41 (first seen, kind, 32-byte hash)", len(v))
	}
	// A repeat reads it back exactly: the reuse window compares both.
	got, created, err := s.Record(context.Background(), "tp\x00j", dpop.JTIRecord{Thumbprint: "tp", ProofHash: hexHash(8), FirstSeen: now.Add(time.Second)}, 4*time.Minute)
	if err != nil || created || got.ProofHash != hexHash(7) || !got.FirstSeen.Equal(now) || got.Thumbprint != "tp" {
		t.Fatalf("repeat = (%+v, %v, %v)", got, created, err)
	}
	mr.FastForward(4*time.Minute + 2*30*time.Second + time.Second)
	if keys := mr.Keys(); len(keys) != 0 {
		t.Errorf("keys outlived the window: %v", keys)
	}
}

// A key's share is counted over the jti ttl (and at most one bucket, an
// eighth of it, more): with a 4-minute ttl it is still full a second before
// the entries expire, and free once the ttl and one bucket have passed.
func TestCompactRedisJTIStore_PerKeyShareFollowsTheTTL(t *testing.T) {
	_, client := miniClient(t)
	s := newCompact(t, client, "w17:t:", 2, 0)
	const ttl = 4 * time.Minute
	ctx := context.Background()
	t0 := time.Unix(1_800_000_000, 0)
	rec := func(i int, at time.Time) error {
		_, _, err := s.Record(ctx, fmt.Sprint("tp\x00", i), dpop.JTIRecord{Thumbprint: "tp", ProofHash: fmt.Sprint(i), FirstSeen: at}, ttl)
		return err
	}
	for i := range 2 {
		if err := rec(i, t0); err != nil {
			t.Fatalf("record %d: %v", i, err)
		}
	}
	if err := rec(2, t0.Add(ttl-time.Second)); !errors.Is(err, dpop.ErrJTIStoreFull) {
		t.Fatalf("a second before the ttl ends = %v, want ErrJTIStoreFull", err)
	}
	if err := rec(3, t0.Add(ttl+ttl/dpopstore.CompactBuckets)); err != nil {
		t.Fatalf("after the ttl and one bucket: %v", err)
	}
}

// A flood of unbound proofs from throwaway keys takes at most the mint
// store's cap of Redis: a refused proof writes no entry.
func TestCompactRedisJTIStore_FloodStaysWithinTheCap(t *testing.T) {
	mr, client := miniClient(t)
	const mintCap = 50
	mint := newCompact(t, client, "w17:mint:", 0, mintCap)
	bound := newCompact(t, client, "w17:bound:", 0, 0)
	ctx := context.Background()
	now := time.Now()
	full := 0
	for i := range 10 * mintCap {
		tp := fmt.Sprint("throwaway-", i)
		_, _, err := mint.Record(ctx, tp+"\x00j", dpop.JTIRecord{Thumbprint: tp, ProofHash: "h", FirstSeen: now}, time.Minute)
		switch {
		case errors.Is(err, dpop.ErrJTIStoreFull):
			full++
		case err != nil:
			t.Fatal(err)
		}
	}
	if full != 9*mintCap {
		t.Fatalf("%d of %d flood records refused, want %d", full, 10*mintCap, 9*mintCap)
	}
	entries, total := 0, 0
	for _, k := range mr.Keys() {
		if !strings.HasPrefix(k, "w17:mint:") {
			continue
		}
		total++
		if !strings.Contains(strings.TrimPrefix(k, "w17:mint:"), ":") {
			entries++
		}
	}
	// One entry and one key counter per recorded proof, plus the total's.
	if entries != mintCap || total > 2*mintCap+1 {
		t.Fatalf("the flood left %d entries and %d keys, want %d and at most %d", entries, total, mintCap, 2*mintCap+1)
	}
	for i := range 3 {
		if _, created, err := bound.Record(ctx, fmt.Sprint("dev\x00", i), dpop.JTIRecord{Thumbprint: "dev", ProofHash: fmt.Sprint(i), FirstSeen: now}, time.Minute); err != nil || !created {
			t.Fatalf("bound record %d after the flood: %v %v", i, created, err)
		}
	}
}

// A repeat gives back the total increment it took: replaying a captured
// proof cannot fill the store.
func TestCompactRedisJTIStore_RepeatsDoNotCount(t *testing.T) {
	_, client := miniClient(t)
	s := newCompact(t, client, "w17:t:", 0, 2)
	ctx := context.Background()
	now := time.Now()
	rec := dpop.JTIRecord{Thumbprint: "a", ProofHash: "ha", FirstSeen: now}
	if _, created, err := s.Record(ctx, "a\x00j", rec, time.Minute); err != nil || !created {
		t.Fatal(created, err)
	}
	for range 20 {
		if _, created, err := s.Record(ctx, "a\x00j", rec, time.Minute); err != nil || created {
			t.Fatalf("repeat = (%v, %v)", created, err)
		}
	}
	if _, created, err := s.Record(ctx, "b\x00j", dpop.JTIRecord{Thumbprint: "b", ProofHash: "hb", FirstSeen: now}, time.Minute); err != nil || !created {
		t.Fatalf("the second entry was refused after repeats: %v %v", created, err)
	}
}

// Each Record of a fresh proof under the caps is one round trip, its
// script alone: no pipeline, no counter command. The total's counter is
// the background flush's (an hour apart here, so none runs); the reading a
// new bucket asks for is the flush's too, never the Record's.
func TestCompactRedisJTIStore_OneRoundTrip(t *testing.T) {
	_, client := miniClient(t)
	s := newCompact(t, client, "w17:t:", 0, 0, dpopstore.WithRedisTotalFlushInterval(time.Hour))
	ctx := context.Background()
	now := time.Now()
	// The first opens the connection and loads the script.
	if _, _, err := s.Record(ctx, "a\x000", dpop.JTIRecord{Thumbprint: "a", ProofHash: "h", FirstSeen: now}, time.Hour); err != nil {
		t.Fatal(err)
	}
	hook := &countHook{}
	client.AddHook(hook)
	for i := 1; i <= 10; i++ {
		if _, created, err := s.Record(ctx, fmt.Sprint("a\x00", i), dpop.JTIRecord{Thumbprint: "a", ProofHash: "h", FirstSeen: now}, time.Hour); err != nil || !created {
			t.Fatal(created, err)
		}
	}
	hook.mu.Lock()
	defer hook.mu.Unlock()
	if hook.cmds["evalsha"] != 10 || hook.pipelines != 0 {
		t.Errorf("10 Records sent %d EVALSHA and %d pipelines, want 10 and 0", hook.cmds["evalsha"], hook.pipelines)
	}
	for name, n := range hook.cmds {
		if name != "evalsha" && name != "mget" {
			t.Errorf("%d %s sent, want only EVALSHA (and the flush's MGET)", n, name)
		}
	}
	if hook.cmds["mget"] > 1 {
		t.Errorf("%d readings of the total for one bucket, want at most 1", hook.cmds["mget"])
	}
}

// countHook counts the commands and pipelines a client sends.
type countHook struct {
	mu        sync.Mutex
	cmds      map[string]int
	pipelines int
}

func (*countHook) DialHook(next redis.DialHook) redis.DialHook { return next }
func (h *countHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		h.mu.Lock()
		if h.cmds == nil {
			h.cmds = map[string]int{}
		}
		h.cmds[cmd.Name()]++
		h.mu.Unlock()
		return next(ctx, cmd)
	}
}
func (h *countHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		h.mu.Lock()
		h.pipelines++
		h.mu.Unlock()
		return next(ctx, cmds)
	}
}

// A Redis that lost its script cache gets the script again; the Record
// succeeds and counts once (with a cap of 2, the third Record is refused).
func TestCompactRedisJTIStore_ReloadsAFlushedScript(t *testing.T) {
	mr, client := miniClient(t)
	s := newCompact(t, client, "w17:t:", 0, 2)
	ctx := context.Background()
	now := time.Now()
	if _, _, err := s.Record(ctx, "a\x00j", dpop.JTIRecord{Thumbprint: "a", ProofHash: "h", FirstSeen: now}, time.Minute); err != nil {
		t.Fatal(err)
	}
	mr.FlushAll()
	if err := client.ScriptFlush(ctx).Err(); err != nil {
		t.Fatal(err)
	}
	if _, created, err := s.Record(ctx, "b\x00j", dpop.JTIRecord{Thumbprint: "b", ProofHash: "h", FirstSeen: now}, time.Minute); err != nil || !created {
		t.Fatalf("after SCRIPT FLUSH = (%v, %v)", created, err)
	}
	if _, _, err := s.Record(ctx, "c\x00j", dpop.JTIRecord{Thumbprint: "c", ProofHash: "h", FirstSeen: now}, time.Minute); !errors.Is(err, dpop.ErrJTIStoreFull) {
		t.Fatalf("the reloaded Record was not counted once: %v", err)
	}
}

func TestCompactRedisJTIStore_FailingBackendFailsClosed(t *testing.T) {
	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr(), MaxRetries: -1})
	t.Cleanup(func() { _ = client.Close() })
	s := newCompact(t, client, "w17:t:", 0, 0)
	mr.Close()
	_, created, err := s.Record(context.Background(), "tp\x00j", dpop.JTIRecord{Thumbprint: "tp", ProofHash: "h", FirstSeen: time.Now()}, time.Minute)
	if err == nil || created {
		t.Fatalf("Record against a dead Redis = (%v, %v), want an error", created, err)
	}
	if errors.Is(err, dpop.ErrJTIStoreFull) {
		t.Error("an outage reported as a full store")
	}
	if _, err := dpopstore.NewCompactRedisJTIStore(nil); err == nil {
		t.Error("a store without a client was built")
	}
}

// One jti presented at once to two replicas, each with its own client of
// the shared Redis: exactly one records it.
func TestCompactRedisJTIStore_DoubleSubmitAcrossClients_Live(t *testing.T) {
	addr := liveClient(t).Options().Addr
	prefix := "w17:test:dpop:" + randomSuffix(t) + ":"
	clients := make([]*redis.Client, 2)
	stores := make([]*dpopstore.CompactRedisJTIStore, 2)
	for i := range clients {
		clients[i] = redis.NewClient(&redis.Options{Addr: addr})
		t.Cleanup(func() { _ = clients[i].Close() })
		stores[i] = newCompact(t, clients[i], prefix, 0, 0)
	}
	ctx := context.Background()
	for round := range 50 {
		start := make(chan struct{})
		var wg sync.WaitGroup
		created := make([]bool, 2)
		errs := make([]error, 2)
		for i := range stores {
			wg.Go(func() {
				<-start
				_, created[i], errs[i] = stores[i].Record(ctx, fmt.Sprint("tp\x00", round), dpop.JTIRecord{Thumbprint: "tp", ProofHash: hexHash(round), FirstSeen: time.Now()}, time.Minute)
			})
		}
		close(start)
		wg.Wait()
		if errs[0] != nil || errs[1] != nil {
			t.Fatal(errs)
		}
		if created[0] == created[1] {
			t.Fatalf("round %d: created = %v, want exactly one", round, created)
		}
	}
}

// A Redis out of memory (noeviction, full) refuses the write; the store
// says full and the verifier answers 503 with Retry-After, never 500. Needs
// a Redis of its own (W17_DPOP_REDIS_OOM_ADDR), since the test fills it.
func TestCompactRedisJTIStore_OOMIsAFullStore_Live(t *testing.T) {
	addr := os.Getenv("W17_DPOP_REDIS_OOM_ADDR")
	if addr == "" {
		if os.Getenv("W17_REQUIRE_LIVE_REDIS_OOM") == "1" {
			t.Fatal("W17_REQUIRE_LIVE_REDIS_OOM=1 but W17_DPOP_REDIS_OOM_ADDR is not set")
		}
		t.Skip("W17_DPOP_REDIS_OOM_ADDR not set — a Redis of its own is needed to fill it")
	}
	client := redis.NewClient(&redis.Options{Addr: addr})
	t.Cleanup(func() { _ = client.Close() })
	ctx := context.Background()
	if err := client.FlushAll(ctx).Err(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.FlushAll(context.Background()).Err() })
	if err := client.ConfigSet(ctx, "maxmemory-policy", "noeviction").Err(); err != nil {
		t.Fatal(err)
	}
	used, err := usedMemory(ctx, client)
	if err != nil {
		t.Fatal(err)
	}
	if err := client.ConfigSet(ctx, "maxmemory", fmt.Sprint(used+4<<20)).Err(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.ConfigSet(context.Background(), "maxmemory", "0").Err() })
	bound := newCompact(t, client, "w17:oom:b:", 0, 0)
	mint := newCompact(t, client, "w17:oom:m:", 0, 0)
	// A key recorded before the Redis is full is still a repeat after.
	before := dpop.JTIRecord{Thumbprint: "tp", ProofHash: hexHash(1), FirstSeen: time.Now()}
	if _, created, err := bound.Record(ctx, "tp\x00before", before, time.Minute); err != nil || !created {
		t.Fatal(created, err)
	}
	// Fill it in shrinking pieces until even a small write is refused (a
	// large one's own query buffer counts against maxmemory while it is
	// read, so its refusal alone leaves room); again before each check, as
	// a freed buffer can leave a little room.
	i := 0
	fill := func() {
		for size := 64 << 10; size >= 8; size /= 4 {
			filler := strings.Repeat("x", size)
			for ; ; i++ {
				if err := client.Set(ctx, fmt.Sprint("filler:", i), filler, 0).Err(); err != nil {
					if !strings.Contains(err.Error(), "OOM") {
						t.Fatal(err)
					}
					break
				}
			}
		}
	}
	fill()
	_, _, err = bound.Record(ctx, "tp\x00after", dpop.JTIRecord{Thumbprint: "tp", ProofHash: hexHash(2), FirstSeen: time.Now()}, time.Minute)
	if !errors.Is(err, dpop.ErrJTIStoreFull) {
		t.Fatalf("Record on a Redis out of memory = %v, want ErrJTIStoreFull", err)
	}
	fill()
	if got, created, err := bound.Record(ctx, "tp\x00before", before, time.Minute); err != nil || created || got.ProofHash != before.ProofHash {
		t.Fatalf("repeat on a full Redis = (%+v, %v, %v), want the stored record", got, created, err)
	}

	v, err := dpop.NewVerifier(dpop.Config{Origin: "https://api.example.com", JTIs: bound, MintJTIs: mint})
	if err != nil {
		t.Fatal(err)
	}
	key, err := dpop.GenerateKey(dpop.KeyP256)
	if err != nil {
		t.Fatal(err)
	}
	proof, err := dpop.NewProof(key, http.MethodGet, "https://api.example.com/v1/notes", "tok", "")
	if err != nil {
		t.Fatal(err)
	}
	fill()
	_, err = v.Verify(ctx, dpop.Request{Method: http.MethodGet, Path: "/v1/notes", Proofs: []string{proof}, AccessToken: "tok", Binding: key.Thumbprint()})
	if !errors.Is(err, dpop.ErrUnavailable) || dpop.HTTPStatus(err) != http.StatusServiceUnavailable {
		t.Fatalf("verify on a Redis out of memory = %v (status %d), want 503", err, dpop.HTTPStatus(err))
	}
	h := http.Header{}
	dpop.SetChallenge(h, err)
	if h.Get("Retry-After") == "" {
		t.Error("no Retry-After on the 503")
	}
}

func usedMemory(ctx context.Context, c *redis.Client) (int64, error) {
	info, err := c.Info(ctx, "memory").Result()
	if err != nil {
		return 0, err
	}
	for _, line := range strings.Split(info, "\n") {
		if v, ok := strings.CutPrefix(strings.TrimSpace(line), "used_memory:"); ok {
			var n int64
			_, err := fmt.Sscan(v, &n)
			return n, err
		}
	}
	return 0, errors.New("no used_memory in INFO")
}

// The store on a Redis Cluster: the script's keys share the thumbprint's
// hash tag and the total's counters theirs, so every command lands in one
// slot. Run by CI's redis-cluster job (-run Cluster).
func TestCompactRedisJTIStore_Cluster_Live(t *testing.T) {
	dsn := os.Getenv("W17_TEST_REDIS_CLUSTER_DSN")
	if dsn == "" {
		if os.Getenv("W17_REQUIRE_LIVE_REDIS_CLUSTER") != "" {
			t.Fatal("W17_REQUIRE_LIVE_REDIS_CLUSTER is set but W17_TEST_REDIS_CLUSTER_DSN is not")
		}
		t.Skip("W17_TEST_REDIS_CLUSTER_DSN not set — live Redis Cluster test skipped")
	}
	u, err := url.Parse(dsn)
	if err != nil {
		t.Fatal(err)
	}
	client := redis.NewClusterClient(&redis.ClusterOptions{Addrs: []string{u.Host}})
	t.Cleanup(func() { _ = client.Close() })
	runContract(t, compactHarness(client, func(_ *testing.T, d time.Duration) { time.Sleep(d) }))

	// The total's flush (INCRBY and PEXPIRE of one {t} key) and its
	// reading (MGET of the {t} keys) land in one slot too.
	s := newCompact(t, client, "w17:test:dpop:"+randomSuffix(t)+":", 0, 0, dpopstore.WithRedisTotalFlushInterval(10*time.Millisecond))
	for i := range 3 {
		if _, created, err := s.Record(context.Background(), fmt.Sprint("tp\x00", i), dpop.JTIRecord{Thumbprint: "tp", ProofHash: "h", FirstSeen: time.Now()}, time.Minute); err != nil || !created {
			t.Fatal(created, err)
		}
	}
	time.Sleep(50 * time.Millisecond)
	if _, created, err := s.Record(context.Background(), "tp\x00last", dpop.JTIRecord{Thumbprint: "tp", ProofHash: "h", FirstSeen: time.Now()}, time.Minute); err != nil || !created {
		t.Fatal(created, err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("the flush on a cluster: %v", err)
	}
}

type fakeAlias struct {
	c      redis.UniversalClient
	prefix string
}

func (a fakeAlias) Redis() (redis.UniversalClient, string, error) { return a.c, a.prefix, nil }

// On an alias the keys are the alias's prefix and the sub-prefix; a bad
// sub-prefix is refused.
func TestCompactRedisJTIStoreOnAlias(t *testing.T) {
	mr, client := miniClient(t)
	a := fakeAlias{client, "w17:dpop:"}
	s, err := dpopstore.NewCompactRedisJTIStoreOnAlias(a, "app:rest:b:", dpopstore.WithRedisPrefix("ignored:"))
	if err != nil {
		t.Fatal(err)
	}
	if _, created, err := s.Record(context.Background(), "tp\x00j", dpop.JTIRecord{Thumbprint: "tp", ProofHash: "h", FirstSeen: time.Now()}, time.Minute); err != nil || !created {
		t.Fatal(created, err)
	}
	for _, k := range mr.Keys() {
		if !strings.HasPrefix(k, "w17:dpop:app:rest:b:{") {
			t.Errorf("key %q outside the alias's prefix", k)
		}
	}
	for _, sub := range []string{"", "no-colon", "{tag}:"} {
		if _, err := dpopstore.NewCompactRedisJTIStoreOnAlias(a, sub); err == nil {
			t.Errorf("sub-prefix %q accepted", sub)
		}
	}
	if _, err := dpopstore.NewCompactRedisJTIStoreOnAlias(nil, "x:"); err == nil {
		t.Error("a nil alias accepted")
	}
}
