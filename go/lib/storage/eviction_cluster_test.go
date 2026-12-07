package storage

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

// fakeCluster stands for redis.ClusterClient.ForEachMaster: one goroutine
// per master, and it returns only after every call has.
func fakeCluster(masters map[string]configGetter) eachMaster {
	return func(ctx context.Context, fn func(context.Context, string, configGetter) error) error {
		var wg sync.WaitGroup
		errCh := make(chan error, len(masters))
		for addr, c := range masters {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if err := fn(ctx, addr, c); err != nil {
					errCh <- err
				}
			}()
		}
		wg.Wait()
		select {
		case err := <-errCh:
			return err
		default:
			return nil
		}
	}
}

// failingConfig answers no CONFIG GET, as a master that is down.
type failingConfig struct{}

func (failingConfig) ConfigGet(ctx context.Context, p string) *redis.MapStringStringCmd {
	cmd := redis.NewMapStringStringCmd(ctx, "config", "get", p)
	cmd.SetErr(errors.New("dial tcp: connection refused"))
	return cmd
}

// A cluster with more masters than any buffer is still read to the end:
// the check neither blocks the boot nor drops an answer.
func TestReadMasters_ManyMastersDoNotBlock(t *testing.T) {
	masters := map[string]configGetter{}
	for i := range 200 {
		masters[fmt.Sprintf("10.0.%d.%d:6379", i/250, i%250)] = fakeConfig{"maxmemory": "0", "maxmemory-policy": "noeviction"}
	}
	done := make(chan struct{})
	var answers []serverPolicy
	go func() {
		defer close(done)
		answers, _, _ = readMasters(t.Context(), fakeCluster(masters))
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("readMasters did not return: a master's answer blocked")
	}
	if len(answers) != len(masters) {
		t.Errorf("%d answers from %d masters", len(answers), len(masters))
	}
}

// One master that does not answer hides no other: an evicting master that
// did answer still refuses an EvictionNone store, and the silent master is
// logged by address.
func TestCheckMasters_JudgesEveryAnswer(t *testing.T) {
	none := StoreSpec{Name: "cluster-none", Kind: KindKV}
	masters := map[string]configGetter{
		"10.0.0.1:6379": fakeConfig{"maxmemory": "0", "maxmemory-policy": "noeviction"},
		"10.0.0.2:6379": failingConfig{},
		"10.0.0.3:6379": fakeConfig{"maxmemory": "67108864", "maxmemory-policy": "allkeys-lru"},
	}
	err := checkMasters(t.Context(), none, "W17_STORE_CLUSTER_NONE_DSN", fakeCluster(masters), slog.Default())
	if err == nil || !strings.Contains(err.Error(), "allkeys-lru") {
		t.Fatalf("err = %v; want the evicting master refused", err)
	}

	quiet := StoreSpec{Name: "cluster-partial", Kind: KindKV}
	delete(masters, "10.0.0.3:6379")
	l, buf := logBuf()
	if err := checkMasters(t.Context(), quiet, "W17_STORE_CLUSTER_PARTIAL_DSN", fakeCluster(masters), l); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(buf.String(), "10.0.0.2:6379") || !strings.Contains(buf.String(), "answered=1") {
		t.Errorf("the silent master was not logged by address:\n%s", buf.String())
	}

	silent := StoreSpec{Name: "cluster-silent", Kind: KindKV}
	l, buf = logBuf()
	if err := checkMasters(t.Context(), silent, "V", fakeCluster(map[string]configGetter{"10.0.0.9:6379": failingConfig{}}), l); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(buf.String(), "did not answer CONFIG GET") || !strings.Contains(buf.String(), "10.0.0.9:6379") {
		t.Errorf("a cluster with no answer was not logged:\n%s", buf.String())
	}
}
