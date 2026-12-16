package storage_test

// Live tests: the stores against MinIO, Azurite and Redis servers started
// with fixed eviction settings. Each location variable holds `{loc}` where
// the test puts its own bucket/container and prefix:
//
//	W17_STORAGE_LIVE_S3_DSN      s3://<key>:<secret>@{loc}?endpoint=http://minio:9000
//	W17_STORAGE_LIVE_AZBLOB_DSN  azblob://devstoreaccount1/{loc}?key=…&endpoint=…
//	W17_STORAGE_LIVE_REDIS_DSN          a Redis with maxmemory 0
//	W17_STORAGE_LIVE_REDIS_NOEVICT_DSN  maxmemory > 0, maxmemory-policy noeviction
//	W17_STORAGE_LIVE_REDIS_LRU_DSN      maxmemory > 0, maxmemory-policy allkeys-lru
//
// W17_REQUIRE_LIVE_STORAGE=1 turns a missing one into a failure, so the
// lane cannot go green by skipping.

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/wandering-compiler/sdk/go/internal/redisclient"
	"github.com/wandering-compiler/sdk/go/lib/dpop"
	"github.com/wandering-compiler/sdk/go/lib/dpop/dpopstore"
	"github.com/wandering-compiler/sdk/go/lib/kvfs"
	kvfsstore "github.com/wandering-compiler/sdk/go/lib/kvfs/store"
	"github.com/wandering-compiler/sdk/go/lib/storage"
	"github.com/wandering-compiler/sdk/go/lib/storage/system"
)

func liveEnv(t *testing.T, name string) string {
	t.Helper()
	v := os.Getenv(name)
	if v == "" {
		if os.Getenv("W17_REQUIRE_LIVE_STORAGE") == "1" {
			t.Fatalf("W17_REQUIRE_LIVE_STORAGE=1 but %s is not set — refusing to skip-green", name)
		}
		t.Skipf("%s not set — live store test skipped", name)
	}
	return v
}

func rnd(t *testing.T) string {
	var b [5]byte
	if _, err := rand.Read(b[:]); err != nil {
		t.Fatal(err)
	}
	return hex.EncodeToString(b[:])
}

type liveLog struct{ buf bytes.Buffer }

func open(t *testing.T, env map[string]string, log *liveLog, stores []storage.StoreSpec, aliases []storage.AliasSpec) (*storage.Registry, error) {
	t.Helper()
	l := slog.New(slog.DiscardHandler)
	if log != nil {
		l = slog.New(slog.NewTextHandler(&log.buf, nil))
	}
	r, err := storage.Open(context.Background(), storage.Config{
		Tier: "business", Stores: stores, Aliases: aliases,
		LookupEnv: func(k string) (string, bool) { v, ok := env[k]; return v, ok },
		Environ:   func() []string { return nil },
		Logger:    l,
	})
	if err == nil {
		t.Cleanup(func() { _ = r.Close() })
	}
	return r, err
}

// liveObject runs the object guarantees on one backend: the writer creates
// its bucket, handles are keys under the STORE root (bucket prefix
// included), a second process reads them as a reader, and neither reaches
// a key outside its alias.
func liveObject(t *testing.T, tmpl, bucket string) {
	ctx := context.Background()
	prefix := "pfx-" + rnd(t)
	dsn := strings.Replace(tmpl, "{loc}", bucket+"/"+prefix, 1)
	store := "live-" + rnd(t)
	env := map[string]string{storage.EnvName(store): dsn}
	spec := []storage.StoreSpec{{Name: store, Kind: storage.KindObject}}
	w, err := open(t, env, nil, spec, []storage.AliasSpec{
		{Key: "invoices", Store: store, Path: "billing/invoices", Access: storage.AccessWrite},
	})
	if err != nil {
		t.Fatalf("writer: %v", err)
	}
	inv, _ := w.ObjectWriter("invoices")
	handle, err := inv.PutPlaced(ctx, kvfs.Placement{BucketPath: "/billing/invoices", ExpectedObjects: 1 << 20, MaxPerBucket: 1000}, strings.NewReader("%PDF-1.7"))
	if err != nil {
		t.Fatalf("PutPlaced: %v", err)
	}
	named, _ := inv.Key("2026/12/report.txt")
	if _, err := inv.Put(ctx, named, strings.NewReader("report")); err != nil {
		t.Fatalf("Put: %v", err)
	}

	// The handle is the key under the store root: the bucket without the
	// DSN's prefix holds it at <prefix>/<handle>.
	raw, err := kvfsstore.Open(ctx, strings.Replace(tmpl, "{loc}", bucket, 1), false)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := raw.Stat(ctx, prefix+"/"+handle); err != nil {
		t.Errorf("%s/%s not in the bucket: %v", prefix, handle, err)
	}

	r, err := open(t, env, nil, spec, []storage.AliasSpec{
		{Key: "invoices", Store: store, Path: "/billing/invoices/", Access: storage.AccessRead},
		{Key: "avatars", Store: store, Path: "avatars", Access: storage.AccessRead},
	})
	if err != nil {
		t.Fatalf("reader: %v", err)
	}
	rd, _ := r.ObjectReader("invoices")
	if b, err := rd.Get(ctx, handle); err != nil || string(b) != "%PDF-1.7" {
		t.Errorf("reader Get = %q, %v", b, err)
	}
	if b, err := rd.Get(ctx, named); err != nil || string(b) != "report" {
		t.Errorf("reader Get(named) = %q, %v", b, err)
	}
	av, _ := r.ObjectReader("avatars")
	if _, err := av.Get(ctx, handle); !errors.Is(err, storage.ErrOutsideAlias) {
		t.Errorf("another alias read the handle: %v", err)
	}
	if _, err := r.ObjectWriter("invoices"); !errors.Is(err, storage.ErrUnknownAlias) {
		t.Errorf("the reader process got a writer: %v", err)
	}
	if _, err := inv.Put(ctx, "billing/invoicesx/y", strings.NewReader("x")); !errors.Is(err, storage.ErrOutsideAlias) {
		t.Errorf("a key beside the alias path was written: %v", err)
	}
	if err := inv.Delete(ctx, handle); err != nil {
		t.Fatal(err)
	}
	if _, err := rd.Stat(ctx, handle); !errors.Is(err, kvfs.ErrNotFound) {
		t.Errorf("after Delete: %v", err)
	}
	_ = inv.Delete(ctx, named)
}

func TestLive_S3(t *testing.T) {
	tmpl := liveEnv(t, "W17_STORAGE_LIVE_S3_DSN")
	liveObject(t, tmpl, "stores-"+rnd(t))
}

func TestLive_AzureBlob(t *testing.T) {
	tmpl := liveEnv(t, "W17_STORAGE_LIVE_AZBLOB_DSN")
	liveObject(t, tmpl, "stores-"+rnd(t))
}

func TestLive_RedisEviction(t *testing.T) {
	unbounded := liveEnv(t, "W17_STORAGE_LIVE_REDIS_DSN")
	noevict := liveEnv(t, "W17_STORAGE_LIVE_REDIS_NOEVICT_DSN")
	lru := liveEnv(t, "W17_STORAGE_LIVE_REDIS_LRU_DSN")
	cases := []struct {
		name     string
		dsn      string
		eviction storage.Eviction
		refused  bool
		warned   bool
	}{
		{"NONE on maxmemory 0", unbounded, storage.EvictionNone, false, false},
		{"NONE on noeviction", noevict, storage.EvictionNone, false, false},
		{"NONE on allkeys-lru", lru, storage.EvictionNone, true, false},
		{"ALLOWED on allkeys-lru", lru, storage.EvictionAllowed, false, false},
		{"ALLOWED on noeviction", noevict, storage.EvictionAllowed, false, true},
		{"ALLOWED on maxmemory 0", unbounded, storage.EvictionAllowed, false, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			store := "evict-" + rnd(t)
			log := &liveLog{}
			_, err := open(t, map[string]string{storage.EnvName(store): c.dsn}, log,
				[]storage.StoreSpec{{Name: store, Kind: storage.KindKV, Eviction: c.eviction}},
				[]storage.AliasSpec{{Key: "a", Store: store, Path: "live", Access: storage.AccessWrite, DefaultTTL: time.Minute}})
			if c.refused {
				if err == nil || !strings.Contains(err.Error(), "allkeys-lru") || !strings.Contains(err.Error(), storage.EnvName(store)) {
					t.Fatalf("err = %v; want a refusal naming the policy and the variable", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("refused: %v", err)
			}
			if warned := strings.Contains(log.buf.String(), store); warned != c.warned {
				t.Errorf("warned = %v, want %v:\n%s", warned, c.warned, log.buf.String())
			}
		})
	}
}

func TestLive_RedisKVAndDPoP(t *testing.T) {
	dsn := liveEnv(t, "W17_STORAGE_LIVE_REDIS_NOEVICT_DSN")
	ctx := context.Background()
	store, path := "kv-"+rnd(t), "live:"+rnd(t)
	reg, err := open(t, map[string]string{storage.EnvName(store): dsn}, nil,
		[]storage.StoreSpec{{Name: store, Kind: storage.KindKV}},
		[]storage.AliasSpec{
			{Key: "rates", Store: store, Path: path, Access: storage.AccessWrite, DefaultTTL: time.Minute},
			{Key: "replay", Store: store, Path: "w17:dpop", Feature: storage.FeatureDPoPReplay},
		})
	if err != nil {
		t.Fatal(err)
	}
	raw, err := redisclient.OpenDriver(dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(raw.Close)
	kv, _ := reg.KVWriter("rates")
	if err := kv.Set(ctx, "eur", []byte("1.0"), 0); err != nil {
		t.Fatal(err)
	}
	pttl, _ := raw.Do(ctx, raw.B().Pttl().Key(path+":eur").Build()).AsInt64()
	if ttl := time.Duration(pttl) * time.Millisecond; ttl <= 0 || ttl > time.Minute {
		t.Errorf("PTTL = %s; want the alias's default", ttl)
	}
	if v, ok, err := kv.Get(ctx, "eur"); err != nil || !ok || string(v) != "1.0" {
		t.Errorf("Get = %q %v %v", v, ok, err)
	}

	sys, err := system.Open(reg, storage.FeatureDPoPReplay)
	if err != nil {
		t.Fatal(err)
	}
	sub := "live_" + rnd(t) + "_:rest:bound:"
	onAlias, err := dpopstore.NewRedisJTIStoreOnAlias(sys, sub)
	if err != nil {
		t.Fatal(err)
	}
	old, err := dpopstore.NewRedisJTIStore(redisclient.Wrap(raw), dpopstore.WithRedisPrefix("w17:dpop:"+sub))
	if err != nil {
		t.Fatal(err)
	}
	rec := dpop.JTIRecord{Thumbprint: "tp", ProofSum: sha256.Sum256([]byte("h")), FirstSeen: time.Now()}
	if _, stored, err := onAlias.Record(ctx, dpop.JTIKey{Thumb: "tp", JTI: "jti"}, rec, time.Minute); err != nil || !stored {
		t.Fatalf("Record on the alias = %v %v", stored, err)
	}
	if _, stored, err := old.Record(ctx, dpop.JTIKey{Thumb: "tp", JTI: "jti"}, rec, time.Minute); err != nil || stored {
		t.Errorf("the 0.2 store did not see the alias store's jti: stored=%v err=%v", stored, err)
	}
	var keys []string
	for cursor := uint64(0); ; {
		e, err := raw.Do(ctx, raw.B().Scan().Cursor(cursor).Match("w17:dpop:"+sub+"*").Count(100).Build()).AsScanEntry()
		if err != nil {
			t.Fatal(err)
		}
		keys = append(keys, e.Elements...)
		if cursor = e.Cursor; cursor == 0 {
			break
		}
	}
	if len(keys) == 0 {
		t.Errorf("no key under w17:dpop:%s", sub)
	}
	for _, k := range append(keys, path+":eur") {
		_ = raw.Do(ctx, raw.B().Del().Key(k).Build()).Error()
	}
}
