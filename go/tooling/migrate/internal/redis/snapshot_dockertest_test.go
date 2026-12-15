//go:build dockertest

package redis_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/redis/rueidis"

	"github.com/wandering-compiler/sdk/go/internal/redisclient"
	applyfetchpb "github.com/wandering-compiler/sdk/go/pb/applyfetch"
	"github.com/wandering-compiler/sdk/go/tooling/migrate"
	"github.com/wandering-compiler/sdk/go/tooling/migrate/internal/redis"
)

// TestSnapshotter_RoundTrip is the S2 redis verify: seed mixed-type
// keys → dump → flush → restore → values + TTL preserved. Gated by
// `//go:build dockertest`; run via:
//
//	go test -tags=dockertest ./tooling/migrate/internal/redis/
func TestSnapshotter_RoundTrip(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	dsn := startThrowawayRedis(ctx, t)
	client := mustOpen(t, dsn)
	defer client.Close()
	do := func(what string, cmd rueidis.Completed) rueidis.RedisResult {
		t.Helper()
		r := client.Do(ctx, cmd)
		if err := r.Error(); err != nil && !rueidis.IsRedisNil(err) {
			t.Fatalf("%s: %v", what, err)
		}
		return r
	}

	// Seed several value types + a TTL'd key.
	do("seed str", client.B().Set().Key("str").Value("hello").Build())
	do("seed hash", client.B().Hset().Key("hash").FieldValue().FieldValue("f1", "v1").FieldValue("f2", "v2").Build())
	do("seed list", client.B().Rpush().Key("list").Element("a", "b", "c").Build())
	do("seed ttlkey", client.B().Set().Key("ttlkey").Value("x").Ex(time.Hour).Build())

	snap, err := redis.NewSnapshotter(dsn)
	if err != nil {
		t.Fatalf("NewSnapshotter: %v", err)
	}

	var dump bytes.Buffer
	if err := snap.Dump(ctx, &dump); err != nil {
		t.Fatalf("Dump: %v", err)
	}
	if dump.Len() == 0 {
		t.Fatal("Dump empty")
	}

	do("flush", client.B().Flushall().Build())
	if n, _ := do("dbsize", client.B().Dbsize().Build()).AsInt64(); n != 0 {
		t.Fatalf("flush left %d keys", n)
	}

	if err := snap.Restore(ctx, bytes.NewReader(dump.Bytes())); err != nil {
		t.Fatalf("Restore: %v", err)
	}

	if got, _ := do("get str", client.B().Get().Key("str").Build()).ToString(); got != "hello" {
		t.Errorf("str = %q, want hello", got)
	}
	if got, _ := do("hget", client.B().Hget().Key("hash").Field("f2").Build()).ToString(); got != "v2" {
		t.Errorf("hash.f2 = %q, want v2", got)
	}
	if got, _ := do("lrange", client.B().Lrange().Key("list").Start(0).Stop(-1).Build()).AsStrSlice(); strings.Join(got, ",") != "a,b,c" {
		t.Errorf("list = %v, want [a b c]", got)
	}
	ttl, _ := do("ttl", client.B().Ttl().Key("ttlkey").Build()).AsInt64()
	if ttl <= 0 || ttl > int64(time.Hour/time.Second) {
		t.Errorf("ttlkey TTL = %ds, want (0, 3600]", ttl)
	}
}

func mustOpen(t *testing.T, dsn string) rueidis.Client {
	t.Helper()
	c, err := redisclient.OpenDriver(dsn)
	if err != nil {
		t.Fatalf("open %s: %v", dsn, err)
	}
	return c
}

func startThrowawayRedis(ctx context.Context, t *testing.T) string {
	t.Helper()
	out, err := exec.CommandContext(ctx, "docker", "run", "-d", "--rm", "redis:8-alpine").Output()
	if err != nil {
		t.Skipf("docker run failed (no docker?): %v", err)
	}
	id := strings.TrimSpace(string(out))
	t.Cleanup(func() { _ = exec.Command("docker", "stop", id).Run() })

	ip := containerIP(ctx, t, id)
	dsn := fmt.Sprintf("redis://%s:6379/0", ip)

	deadline := time.Now().Add(60 * time.Second)
	for {
		c := mustOpen(t, dsn)
		err := c.Do(ctx, c.B().Ping().Build()).Error()
		c.Close()
		if err == nil {
			return dsn
		}
		if time.Now().After(deadline) {
			t.Fatalf("redis not ready: %v", err)
		}
		select {
		case <-ctx.Done():
			t.Fatalf("ctx cancelled: %v", ctx.Err())
		case <-time.After(time.Second):
		}
	}
}

// TestRunLockAndApply_RealRedis runs the run lock and a command body
// against a real Redis: SET NX PX, the owner-checked refresh and release
// scripts (EVALSHA, with EVAL after a NOSCRIPT), and an arbitrary command
// line.
func TestRunLockAndApply_RealRedis(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	dsn := startThrowawayRedis(ctx, t)
	client := mustOpen(t, dsn)
	defer client.Close()

	a1, err := redis.New(ctx, dsn)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer func() { _ = a1.Close() }()
	a2, err := redis.New(ctx, dsn)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer func() { _ = a2.Close() }()
	a1.SetLockTunablesForTest(time.Minute, time.Hour)

	l1, err := a1.AcquireRunLock(ctx)
	if err != nil {
		t.Fatalf("acquire: %v", err)
	}
	if _, err := a2.AcquireRunLock(ctx); !errors.Is(err, migrate.ErrLockHeld) {
		t.Fatalf("second acquire = %v, want ErrLockHeld", err)
	}
	// Flush the script cache: the refresh must fall back to EVAL.
	if err := client.Do(ctx, client.B().ScriptFlush().Build()).Error(); err != nil {
		t.Fatalf("SCRIPT FLUSH: %v", err)
	}
	if err := redis.RefreshForTest(l1); err != nil {
		t.Fatalf("refresh: %v", err)
	}
	pttl, _ := client.Do(ctx, client.B().Pttl().Key(redis.RunLockKeyForTest()).Build()).AsInt64()
	if pttl <= 0 || pttl > time.Minute.Milliseconds() {
		t.Fatalf("lock PTTL after refresh = %d ms, want (0, 60000]", pttl)
	}

	if err := a1.Apply(ctx, &applyfetchpb.Migration{Id: "20260101T000000Z", UpSql: "SET plain:k v\nHSET w17:migrations 20260101T000000Z abc"}); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if head, err := a1.AppliedHead(ctx); err != nil || head != "20260101T000000Z" {
		t.Fatalf("AppliedHead = %q, %v", head, err)
	}

	if err := l1.Release(ctx); err != nil {
		t.Fatalf("release: %v", err)
	}
	if n, _ := client.Do(ctx, client.B().Exists().Key(redis.RunLockKeyForTest()).Build()).AsInt64(); n != 0 {
		t.Fatal("release left the lock key")
	}
	l2, err := a2.AcquireRunLock(ctx)
	if err != nil {
		t.Fatalf("acquire after release: %v", err)
	}
	// Someone else's lock: the release must not delete it, and reports the loss.
	if err := client.Do(ctx, client.B().Set().Key(redis.RunLockKeyForTest()).Value("other").Build()).Error(); err != nil {
		t.Fatal(err)
	}
	if err := l2.Release(ctx); !errors.Is(err, migrate.ErrLockLost) {
		t.Fatalf("release of a taken-over lock = %v, want ErrLockLost", err)
	}
	if v, _ := client.Do(ctx, client.B().Get().Key(redis.RunLockKeyForTest()).Build()).ToString(); v != "other" {
		t.Fatalf("release deleted another run's lock (now %q)", v)
	}
}
