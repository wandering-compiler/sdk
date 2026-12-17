package dpopstore_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/rueidis"

	"github.com/wandering-compiler/sdk/go/internal/redisclient"
	"github.com/wandering-compiler/sdk/go/lib/dpop"
	"github.com/wandering-compiler/sdk/go/lib/dpop/dpopstore"
	"github.com/wandering-compiler/sdk/go/lib/redis"
)

func compactHarness(client rueidis.Client, advance func(t *testing.T, d time.Duration)) harness {
	return harness{
		newStore: func(t *testing.T, maxPerKey, maxTotal int) dpop.JTIStore {
			return newCompact(t, client, "w17:test:dpop:"+randomSuffix(t)+":", maxPerKey, maxTotal)
		},
		advance: advance,
	}
}

func newCompact(t *testing.T, client rueidis.Client, prefix string, maxPerKey, maxTotal int, opts ...dpopstore.RedisOption) *dpopstore.CompactRedisJTIStore {
	t.Helper()
	s, err := dpopstore.NewCompactRedisJTIStore(redisclient.Wrap(client), append([]dpopstore.RedisOption{
		dpopstore.WithRedisPrefix(prefix),
		dpopstore.WithRedisMaxPerKey(maxPerKey),
		dpopstore.WithRedisMaxEntries(maxTotal)}, opts...)...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func miniClient(t *testing.T) (*miniredis.Miniredis, rueidis.Client) {
	t.Helper()
	mr := miniredis.RunT(t)
	return mr, newClient(t, mr.Addr())
}

// newClient is a client of the one Redis at addr, as lib/redis opens
// it; query adds DSN options.
func newClient(t *testing.T, addr string, query ...string) rueidis.Client {
	t.Helper()
	dsn := "redis://" + addr
	if len(query) > 0 {
		dsn += "?" + strings.Join(query, "&")
	}
	client, err := redisclient.OpenDriver(dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)
	return client
}

// liveAddr is the Redis at W17_REDIS_ADDR; CI sets W17_REQUIRE_LIVE_REDIS=1
// so the live tests cannot skip.
func liveAddr(t *testing.T) string {
	t.Helper()
	addr := os.Getenv("W17_REDIS_ADDR")
	if addr == "" {
		if os.Getenv("W17_REQUIRE_LIVE_REDIS") == "1" {
			t.Fatal("W17_REQUIRE_LIVE_REDIS=1 but W17_REDIS_ADDR is not set — refusing to skip-green")
		}
		t.Skip("W17_REDIS_ADDR not set — live Redis test skipped")
	}
	return addr
}

// liveClient is a client of the Redis at W17_REDIS_ADDR.
func liveClient(t *testing.T) rueidis.Client {
	t.Helper()
	return newClient(t, liveAddr(t))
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
	rec := dpop.JTIRecord{Thumbprint: "tp", ProofSum: ph(hexHash(7)), FirstSeen: now}
	if _, created, err := s.Record(context.Background(), jk("tp\x00j"), rec, 4*time.Minute); err != nil || !created {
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
	got, created, err := s.Record(context.Background(), jk("tp\x00j"), dpop.JTIRecord{Thumbprint: "tp", ProofSum: ph(hexHash(8)), FirstSeen: now.Add(time.Second)}, 4*time.Minute)
	if err != nil || created || got.ProofSum != ph(hexHash(7)) || !got.FirstSeen.Equal(now) || got.Thumbprint != "tp" {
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
		_, _, err := s.Record(ctx, jk(fmt.Sprint("tp\x00", i)), dpop.JTIRecord{Thumbprint: "tp", ProofSum: ph(fmt.Sprint(i)), FirstSeen: at}, ttl)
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
		_, _, err := mint.Record(ctx, jk(tp+"\x00j"), dpop.JTIRecord{Thumbprint: tp, ProofSum: ph("h"), FirstSeen: now}, time.Minute)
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
		if _, created, err := bound.Record(ctx, jk(fmt.Sprint("dev\x00", i)), dpop.JTIRecord{Thumbprint: "dev", ProofSum: ph(fmt.Sprint(i)), FirstSeen: now}, time.Minute); err != nil || !created {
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
	rec := dpop.JTIRecord{Thumbprint: "a", ProofSum: ph("ha"), FirstSeen: now}
	if _, created, err := s.Record(ctx, jk("a\x00j"), rec, time.Minute); err != nil || !created {
		t.Fatal(created, err)
	}
	for range 20 {
		if _, created, err := s.Record(ctx, jk("a\x00j"), rec, time.Minute); err != nil || created {
			t.Fatalf("repeat = (%v, %v)", created, err)
		}
	}
	if _, created, err := s.Record(ctx, jk("b\x00j"), dpop.JTIRecord{Thumbprint: "b", ProofSum: ph("hb"), FirstSeen: now}, time.Minute); err != nil || !created {
		t.Fatalf("the second entry was refused after repeats: %v %v", created, err)
	}
}

// Each Record of a fresh proof under the caps is one round trip, its
// script alone: no pipeline, no counter command. The total's counter is
// the background flush's (an hour apart here, so none runs); the reading a
// new bucket asks for is the flush's too, never the Record's.
func TestCompactRedisJTIStore_OneRoundTrip(t *testing.T) {
	_, inner := miniClient(t)
	client := &countClient{Client: inner}
	s := newCompact(t, client, "w17:t:", 0, 0, dpopstore.WithRedisTotalFlushInterval(time.Hour))
	ctx := context.Background()
	now := time.Now()
	// The first opens the connection and loads the script.
	if _, _, err := s.Record(ctx, jk("a\x000"), dpop.JTIRecord{Thumbprint: "a", ProofSum: ph("h"), FirstSeen: now}, time.Hour); err != nil {
		t.Fatal(err)
	}
	hook := client
	hook.reset()
	for i := 1; i <= 10; i++ {
		if _, created, err := s.Record(ctx, jk(fmt.Sprint("a\x00", i)), dpop.JTIRecord{Thumbprint: "a", ProofSum: ph("h"), FirstSeen: now}, time.Hour); err != nil || !created {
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

// countClient counts the commands and pipelines a client sends.
type countClient struct {
	rueidis.Client
	mu        sync.Mutex
	cmds      map[string]int
	pipelines int
}

func (h *countClient) reset() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.cmds, h.pipelines = map[string]int{}, 0
}

func (h *countClient) count(cmd rueidis.Completed) {
	if h.cmds == nil {
		h.cmds = map[string]int{}
	}
	h.cmds[strings.ToLower(cmd.Commands()[0])]++
}

func (h *countClient) Do(ctx context.Context, cmd rueidis.Completed) rueidis.RedisResult {
	h.mu.Lock()
	h.count(cmd)
	h.mu.Unlock()
	return h.Client.Do(ctx, cmd)
}

func (h *countClient) DoMulti(ctx context.Context, multi ...rueidis.Completed) []rueidis.RedisResult {
	h.mu.Lock()
	h.pipelines++
	for _, c := range multi {
		h.count(c)
	}
	h.mu.Unlock()
	return h.Client.DoMulti(ctx, multi...)
}

// A Redis that lost its script cache gets the script again; the Record
// succeeds and counts once (with a cap of 2, the third Record is refused).
func TestCompactRedisJTIStore_ReloadsAFlushedScript(t *testing.T) {
	mr, client := miniClient(t)
	s := newCompact(t, client, "w17:t:", 0, 2)
	ctx := context.Background()
	now := time.Now()
	if _, _, err := s.Record(ctx, jk("a\x00j"), dpop.JTIRecord{Thumbprint: "a", ProofSum: ph("h"), FirstSeen: now}, time.Minute); err != nil {
		t.Fatal(err)
	}
	mr.FlushAll()
	if err := client.Do(ctx, client.B().ScriptFlush().Build()).Error(); err != nil {
		t.Fatal(err)
	}
	if _, created, err := s.Record(ctx, jk("b\x00j"), dpop.JTIRecord{Thumbprint: "b", ProofSum: ph("h"), FirstSeen: now}, time.Minute); err != nil || !created {
		t.Fatalf("after SCRIPT FLUSH = (%v, %v)", created, err)
	}
	if _, _, err := s.Record(ctx, jk("c\x00j"), dpop.JTIRecord{Thumbprint: "c", ProofSum: ph("h"), FirstSeen: now}, time.Minute); !errors.Is(err, dpop.ErrJTIStoreFull) {
		t.Fatalf("the reloaded Record was not counted once: %v", err)
	}
}

func TestCompactRedisJTIStore_FailingBackendFailsClosed(t *testing.T) {
	mr := miniredis.RunT(t)
	client := newClient(t, mr.Addr(), "max_retries=0")
	s := newCompact(t, client, "w17:t:", 0, 0)
	mr.Close()
	_, created, err := s.Record(context.Background(), jk("tp\x00j"), dpop.JTIRecord{Thumbprint: "tp", ProofSum: ph("h"), FirstSeen: time.Now()}, time.Minute)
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
	addr := liveAddr(t)
	prefix := "w17:test:dpop:" + randomSuffix(t) + ":"
	stores := make([]*dpopstore.CompactRedisJTIStore, 2)
	for i := range stores {
		stores[i] = newCompact(t, newClient(t, addr), prefix, 0, 0)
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
				_, created[i], errs[i] = stores[i].Record(ctx, jk(fmt.Sprint("tp\x00", round)), dpop.JTIRecord{Thumbprint: "tp", ProofSum: ph(hexHash(round)), FirstSeen: time.Now()}, time.Minute)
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
	client := newClient(t, addr)
	ctx := context.Background()
	do := func(ctx context.Context, cmd rueidis.Completed) error { return client.Do(ctx, cmd).Error() }
	configSet := func(ctx context.Context, k, v string) error {
		return do(ctx, client.B().ConfigSet().ParameterValue().ParameterValue(k, v).Build())
	}
	if err := do(ctx, client.B().Flushall().Build()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = do(context.Background(), client.B().Flushall().Build()) })
	if err := configSet(ctx, "maxmemory-policy", "noeviction"); err != nil {
		t.Fatal(err)
	}
	used, err := usedMemory(ctx, client)
	if err != nil {
		t.Fatal(err)
	}
	if err := configSet(ctx, "maxmemory", fmt.Sprint(used+4<<20)); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = configSet(context.Background(), "maxmemory", "0") })
	bound := newCompact(t, client, "w17:oom:b:", 0, 0)
	mint := newCompact(t, client, "w17:oom:m:", 0, 0)
	// A key recorded before the Redis is full is still a repeat after.
	before := dpop.JTIRecord{Thumbprint: "tp", ProofSum: ph(hexHash(1)), FirstSeen: time.Now()}
	if _, created, err := bound.Record(ctx, jk("tp\x00before"), before, time.Minute); err != nil || !created {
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
				if err := do(ctx, client.B().Set().Key(fmt.Sprint("filler:", i)).Value(filler).Build()); err != nil {
					if !strings.Contains(err.Error(), "OOM") {
						t.Fatal(err)
					}
					break
				}
			}
		}
	}
	fill()
	_, _, err = bound.Record(ctx, jk("tp\x00after"), dpop.JTIRecord{Thumbprint: "tp", ProofSum: ph(hexHash(2)), FirstSeen: time.Now()}, time.Minute)
	if !errors.Is(err, dpop.ErrJTIStoreFull) {
		t.Fatalf("Record on a Redis out of memory = %v, want ErrJTIStoreFull", err)
	}
	fill()
	if got, created, err := bound.Record(ctx, jk("tp\x00before"), before, time.Minute); err != nil || created || got.ProofSum != before.ProofSum {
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

func usedMemory(ctx context.Context, c rueidis.Client) (int64, error) {
	info, err := c.Do(ctx, c.B().Info().Section("memory").Build()).ToString()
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
	client, err := redisclient.OpenDriver(dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)
	if client.Mode() != rueidis.ClientModeCluster {
		t.Fatalf("%s is not a cluster DSN (add cluster=true)", dsn)
	}
	runContract(t, compactHarness(client, func(_ *testing.T, d time.Duration) { time.Sleep(d) }))

	// The total's flush (INCRBY and PEXPIRE of one {t} key) and its
	// reading (MGET of the {t} keys) land in one slot too.
	s := newCompact(t, client, "w17:test:dpop:"+randomSuffix(t)+":", 0, 0, dpopstore.WithRedisTotalFlushInterval(10*time.Millisecond))
	for i := range 3 {
		if _, created, err := s.Record(context.Background(), jk(fmt.Sprint("tp\x00", i)), dpop.JTIRecord{Thumbprint: "tp", ProofSum: ph("h"), FirstSeen: time.Now()}, time.Minute); err != nil || !created {
			t.Fatal(created, err)
		}
	}
	time.Sleep(50 * time.Millisecond)
	if _, created, err := s.Record(context.Background(), jk("tp\x00last"), dpop.JTIRecord{Thumbprint: "tp", ProofSum: ph("h"), FirstSeen: time.Now()}, time.Minute); err != nil || !created {
		t.Fatal(created, err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("the flush on a cluster: %v", err)
	}
}

type fakeAlias struct {
	c      rueidis.Client
	prefix string
}

func (a fakeAlias) Redis() (*redis.Client, string, error) {
	return redisclient.Wrap(a.c), a.prefix, nil
}

// On an alias the keys are the alias's prefix and the sub-prefix; a bad
// sub-prefix is refused.
func TestCompactRedisJTIStoreOnAlias(t *testing.T) {
	mr, client := miniClient(t)
	a := fakeAlias{client, "w17:dpop:"}
	s, err := dpopstore.NewCompactRedisJTIStoreOnAlias(a, "app:rest:b:", dpopstore.WithRedisPrefix("ignored:"))
	if err != nil {
		t.Fatal(err)
	}
	if _, created, err := s.Record(context.Background(), jk("tp\x00j"), dpop.JTIRecord{Thumbprint: "tp", ProofSum: ph("h"), FirstSeen: time.Now()}, time.Minute); err != nil || !created {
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

// miniCluster is a cluster client of a miniredis: miniredis answers
// CLUSTER SLOTS with one node holding every slot, so rueidis builds its
// cluster client, whose command builder panics on a command whose keys
// hash to different slots (a real cluster would refuse it with CROSSSLOT).
func miniCluster(t *testing.T) (*miniredis.Miniredis, rueidis.Client) {
	t.Helper()
	mr := miniredis.RunT(t)
	c, err := rueidis.NewClient(rueidis.ClientOption{InitAddress: []string{mr.Addr()}, DisableCache: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	if c.Mode() != rueidis.ClientModeCluster {
		t.Fatalf("miniredis gave a %s client, want a cluster one", c.Mode())
	}
	return mr, c
}

// Every command both Redis stores send — the scripts, the total's flush
// (INCRBY and PEXPIRE) and its reading (MGET) — names keys of one slot:
// built by a cluster client, none panics.
func TestRedisStores_EveryCommandIsSameSlotUnderAClusterClient(t *testing.T) {
	mr, client := miniCluster(t)
	advance := func(_ *testing.T, d time.Duration) { mr.FastForward(d) }
	t.Run("compact", func(t *testing.T) { runContract(t, compactHarness(client, advance)) })
	t.Run("0.2", func(t *testing.T) { runContract(t, redisHarness(client, advance)) })
	t.Run("total", func(t *testing.T) {
		prefix := "w17:test:dpop:" + randomSuffix(t) + ":"
		s := newCompact(t, client, prefix, 0, 0, dpopstore.WithRedisTotalFlushInterval(5*time.Millisecond))
		for i := range 3 {
			if _, created, err := s.Record(context.Background(), jk(fmt.Sprint("tp", i, "\x00j")), dpop.JTIRecord{Thumbprint: fmt.Sprint("tp", i), ProofSum: ph("h"), FirstSeen: time.Now()}, time.Minute); err != nil || !created {
				t.Fatal(created, err)
			}
		}
		waitFor(t, "the flush", func() bool { return totalCounted(t, client, prefix) == 3 })
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
	})
}
