package redisclient

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
)

func TestClient_Operations(t *testing.T) {
	m := miniredis.RunT(t)
	c, err := Open("redis://" + m.Addr())
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := c.Close(); err != nil {
			t.Error(err)
		}
	}()
	ctx := context.Background()

	if err := c.Ping(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Get(ctx, "nope"); !IsNil(err) || err != ErrNil {
		t.Fatalf("Get of a missing key = %v, want ErrNil", err)
	}
	if !IsNil(errors.Join(errors.New("x"), ErrNil)) || IsNil(errors.New("redis: nil")) || IsNil(nil) {
		t.Error("IsNil")
	}
	if err := c.Set(ctx, "k", []byte("v\x00"), 0); err != nil {
		t.Fatal(err)
	}
	if b, err := c.Get(ctx, "k"); err != nil || string(b) != "v\x00" {
		t.Fatalf("Get = %q, %v", b, err)
	}
	if m.TTL("k") != 0 {
		t.Error("a SET without a TTL has one")
	}
	if err := c.Set(ctx, "k", []byte("v"), 60); err != nil || m.TTL("k") != time.Minute {
		t.Errorf("Set with ttl: %v, TTL %v", err, m.TTL("k"))
	}
	if err := c.Persist(ctx, "k"); err != nil || m.TTL("k") != 0 {
		t.Errorf("Persist: %v, TTL %v", err, m.TTL("k"))
	}
	if err := c.Expire(ctx, "k", 30); err != nil || m.TTL("k") != 30*time.Second {
		t.Errorf("Expire: %v, TTL %v", err, m.TTL("k"))
	}
	if err := c.Set(ctx, "k", []byte("v"), -1); err != nil || m.TTL("k") != 0 {
		t.Errorf("Set with a negative ttl: %v, TTL %v", err, m.TTL("k"))
	}
	if err := c.Set(ctx, "k2", []byte("w"), 0); err != nil {
		t.Fatal(err)
	}
	vs, err := c.MGet(ctx, []string{"k", "nope", "k2"})
	if err != nil || vs.Len() != 3 {
		t.Fatalf("MGet: %v, %d", err, vs.Len())
	}
	for i, want := range []string{"v", "", "w"} {
		b, ok, err := vs.Bytes(i)
		if err != nil || ok != (want != "") || string(b) != want {
			t.Errorf("MGet[%d] = %q, %v, %v", i, b, ok, err)
		}
	}
	if err := c.Del(ctx, "k2"); err != nil || m.Exists("k2") {
		t.Errorf("Del: %v", err)
	}

	if err := c.HSet(ctx, "b", "f", []byte("x")); err != nil {
		t.Fatal(err)
	}
	if b, err := c.HGet(ctx, "b", "f"); err != nil || string(b) != "x" {
		t.Errorf("HGet = %q, %v", b, err)
	}
	if _, err := c.HGet(ctx, "b", "g"); err != ErrNil {
		t.Errorf("HGet of a missing field = %v", err)
	}
	if err := c.HDel(ctx, "b", "f"); err != nil {
		t.Fatal(err)
	}
	if _, err := c.HGet(ctx, "b", "f"); err != ErrNil {
		t.Errorf("HGet after HDel = %v", err)
	}

	// A transaction: DEL + HSET + EXPIRE replaces a hash atomically.
	m.HSet("h", "stale", "1")
	tx := c.Multi()
	tx.Del("h")
	tx.HSet("h", []string{"a", "1", "b", "2"})
	tx.Expire("h", 90)
	tx.Set("s", []byte("x"), 0)
	tx.Del("k")
	if err := tx.Exec(ctx); err != nil {
		t.Fatal(err)
	}
	got, err := c.HGetAll(ctx, "h")
	if err != nil || len(got) != 2 || got["a"] != "1" || got["b"] != "2" || m.TTL("h") != 90*time.Second {
		t.Errorf("after the transaction: %v, %v, TTL %v", got, err, m.TTL("h"))
	}
	if m.Exists("k") || !m.Exists("s") {
		t.Error("the transaction's SET / DEL did not run")
	}
	if empty, err := c.HGetAll(ctx, "nope"); err != nil || len(empty) != 0 {
		t.Errorf("HGetAll of a missing key = %v, %v", empty, err)
	}
	hs := c.HGetAllMulti(ctx, []string{"h", "nope"})
	if hs.Len() != 2 {
		t.Fatalf("HGetAllMulti: %d", hs.Len())
	}
	if h0, err := hs.Map(0); err != nil || h0["a"] != "1" {
		t.Errorf("HGetAllMulti[0] = %v, %v", h0, err)
	}
	if h1, err := hs.Map(1); err != nil || len(h1) != 0 {
		t.Errorf("HGetAllMulti[1] = %v, %v", h1, err)
	}

	// A command that fails while EXEC runs it fails Exec.
	if err := m.Set("str", "x"); err != nil {
		t.Fatal(err)
	}
	tx = c.Multi()
	tx.HSet("str", []string{"a", "1"})
	if err := tx.Exec(ctx); err == nil {
		t.Error("an HSET of a string key inside the transaction did not fail it")
	}

	// A done context fails at once.
	done, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := c.Get(done, "k"); !errors.Is(err, context.Canceled) {
		t.Errorf("Get on a done context = %v", err)
	}
}

func TestWrapDriver_Nil(t *testing.T) {
	if Wrap(nil) != nil || Driver(nil) != nil {
		t.Error("nil does not round-trip")
	}
}
