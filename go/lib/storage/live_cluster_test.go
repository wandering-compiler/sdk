package storage_test

import (
	"context"
	"os"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/wandering-compiler/sdk/go/lib/redisdsn"
	"github.com/wandering-compiler/sdk/go/lib/storage"
)

// TestLive_RedisClusterEviction: on a Redis Cluster every master is asked
// for its eviction policy. With ONE master set to evict, an EvictionNone
// store refuses the boot and an EvictionAllowed store opens.
//
//	W17_TEST_REDIS_CLUSTER_DSN       redis://127.0.0.1:7000?cluster=true
//	W17_REQUIRE_LIVE_REDIS_CLUSTER   set: a missing DSN fails instead of skipping
//
// It changes one master's maxmemory and policy and puts them back after.
func TestLive_RedisClusterEviction(t *testing.T) {
	dsn := os.Getenv("W17_TEST_REDIS_CLUSTER_DSN")
	if dsn == "" {
		if os.Getenv("W17_REQUIRE_LIVE_REDIS_CLUSTER") != "" {
			t.Fatal("W17_REQUIRE_LIVE_REDIS_CLUSTER is set but W17_TEST_REDIS_CLUSTER_DSN is not")
		}
		t.Skip("W17_TEST_REDIS_CLUSTER_DSN not set — live cluster test skipped")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	c, err := redisdsn.Open(dsn, redisdsn.Options{})
	if err != nil {
		t.Fatal(err)
	}
	// A cleanup, not a defer: the restore below needs the client open.
	t.Cleanup(func() { _ = c.Close() })
	cc, ok := c.(*redis.ClusterClient)
	if !ok {
		t.Fatalf("%s is not a cluster DSN (add cluster=true)", dsn)
	}
	var mu sync.Mutex
	masters := map[string]*redis.Client{}
	if err := cc.ForEachMaster(ctx, func(_ context.Context, m *redis.Client) error {
		mu.Lock()
		defer mu.Unlock()
		masters[m.Options().Addr] = m
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(masters) < 2 {
		t.Fatalf("the cluster has %d masters; the test needs two or more", len(masters))
	}
	addrs := make([]string, 0, len(masters))
	for a := range masters {
		addrs = append(addrs, a)
	}
	sort.Strings(addrs)
	evicting := masters[addrs[len(addrs)-1]]
	before, err := evicting.ConfigGet(ctx, "maxmemory*").Result()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx := context.Background()
		for _, k := range []string{"maxmemory-policy", "maxmemory"} {
			if err := evicting.ConfigSet(ctx, k, before[k]).Err(); err != nil {
				t.Errorf("restoring %s on the cluster: %v", k, err)
			}
		}
	})
	for _, kv := range [][2]string{{"maxmemory", "67108864"}, {"maxmemory-policy", "allkeys-lru"}} {
		if err := evicting.ConfigSet(ctx, kv[0], kv[1]).Err(); err != nil {
			t.Fatal(err)
		}
	}
	for _, c := range []struct {
		eviction storage.Eviction
		refused  bool
	}{{storage.EvictionNone, true}, {storage.EvictionAllowed, false}} {
		store := "cluster-" + strings.ToLower(c.eviction.String()) + "-" + rnd(t)
		_, err := open(t, map[string]string{storage.EnvName(store): dsn}, nil,
			[]storage.StoreSpec{{Name: store, Kind: storage.KindKV, Eviction: c.eviction}},
			[]storage.AliasSpec{{Key: "a", Store: store, Path: "live", Access: storage.AccessWrite, DefaultTTL: time.Minute}})
		if c.refused {
			if err == nil || !strings.Contains(err.Error(), "allkeys-lru") || !strings.Contains(err.Error(), storage.EnvName(store)) {
				t.Errorf("%s with one evicting master: err = %v; want a refusal naming the policy and the variable", c.eviction, err)
			}
			continue
		}
		if err != nil {
			t.Errorf("%s with one evicting master refused: %v", c.eviction, err)
		}
	}
}
