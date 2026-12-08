package ssr_test

// The page cache and the stamps on real stores: the kvfs volume driver
// (a directory) through the storage registry's SSR_PAGE_CACHE alias, and —
// live — an S3 bucket (MinIO), the same way lib/storage's live tests reach
// it:
//
//	W17_STORAGE_LIVE_S3_DSN  s3://<key>:<secret>@{loc}?endpoint=http://minio:9000
//
// W17_REQUIRE_LIVE_STORAGE=1 turns a missing one into a failure.

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"

	"github.com/wandering-compiler/sdk/go/lib/kvfs"
	kvfsstore "github.com/wandering-compiler/sdk/go/lib/kvfs/store"
	"github.com/wandering-compiler/sdk/go/lib/ssr"
	"github.com/wandering-compiler/sdk/go/lib/storage"
	"github.com/wandering-compiler/sdk/go/lib/storage/system"
)

func registry(t *testing.T, env map[string]string, dev bool, stores []storage.StoreSpec, aliases []storage.AliasSpec) (*storage.Registry, error) {
	t.Helper()
	r, err := storage.Open(context.Background(), storage.Config{
		Tier: "gateway", Stores: stores, Aliases: aliases, Dev: dev,
		LookupEnv: func(k string) (string, bool) { v, ok := env[k]; return v, ok },
		Environ:   func() []string { return nil },
		Logger:    slog.New(slog.DiscardHandler),
	})
	if err == nil {
		t.Cleanup(func() { _ = r.Close() })
	}
	return r, err
}

func pagesAlias(store string, kind storage.Kind) ([]storage.StoreSpec, []storage.AliasSpec) {
	return []storage.StoreSpec{{Name: store, Kind: kind, DevOptional: true}},
		[]storage.AliasSpec{{Key: "ssr-pages", Store: store, Path: "ssr/pages", Feature: storage.FeatureSSRPageCache}}
}

// exercise stores a page and a stamp through the alias and reads them back
// through a second, fresh cache (another replica), checking where they
// landed on the store.
func exercise(t *testing.T, d kvfs.Driver, path string, raw kvfs.Driver, rawPrefix string) {
	t.Helper()
	ctx := context.Background()
	key := strings.Repeat("ab", 32)
	c := ssr.NewPageCache(d, path, "web", "0123456789ab")
	if e, err := c.Get(ctx, key); err != nil || e != nil {
		t.Fatalf("empty cache: %v %v", e, err)
	}
	now := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	want := &ssr.Entry{RenderedAt: now, Status: 200, HTML: "<p>x</p>", Head: "<title>t</title>", Entities: []ssr.Entity{{Group: "shop.v1", Message: "Order"}}}
	if err := c.Put(ctx, key, want); err != nil {
		t.Fatal(err)
	}
	got, err := ssr.NewPageCache(d, path, "web", "0123456789ab").Get(ctx, key)
	if err != nil || got == nil || got.HTML != want.HTML || !got.RenderedAt.Equal(now) || len(got.Entities) != 1 {
		t.Fatalf("read back %+v, %v", got, err)
	}
	if other, _ := ssr.NewPageCache(d, path, "web", "ffffffffffff").Get(ctx, key); other != nil {
		t.Fatal("another bundle read this bundle's page")
	}
	wantKey := rawPrefix + "ssr/pages/web/0123456789ab/p/ab/" + key
	if _, err := raw.Stat(ctx, wantKey); err != nil {
		t.Fatalf("the page is not at %s: %v", wantKey, err)
	}
	s := ssr.NewStamps(d, path, "web", nil)
	e := ssr.Entity{Group: "shop.v1", Message: "Order"}
	if err := s.Bump(ctx, e, now); err != nil {
		t.Fatal(err)
	}
	if got, err := ssr.NewStamps(d, path, "web", nil).Max(ctx, []ssr.Entity{e}); err != nil || !got.Equal(now) {
		t.Fatalf("stamp read back %v, %v", got, err)
	}
	if _, err := raw.Stat(ctx, rawPrefix+"ssr/pages/web/inv/shop.v1/Order"); err != nil {
		t.Fatalf("the stamp is not where it belongs: %v", err)
	}
}

// The page cache on the kvfs volume driver, reached the way generated
// wiring reaches it: the registry's SSR_PAGE_CACHE alias, by feature.
func TestPageCacheOnAVolumeAlias(t *testing.T) {
	dir := t.TempDir()
	stores, aliases := pagesAlias("cache", storage.KindObject)
	reg, err := registry(t, map[string]string{storage.EnvName("cache"): "file://" + dir}, false, stores, aliases)
	if err != nil {
		t.Fatal(err)
	}
	sys, err := system.Open(reg, storage.FeatureSSRPageCache)
	if err != nil {
		t.Fatal(err)
	}
	d, p, err := ssr.OpenStore(sys, "APP_GATEWAY", nil)
	if err != nil || p != "ssr/pages" {
		t.Fatalf("OpenStore: %q %v", p, err)
	}
	raw, err := kvfsstore.Open(context.Background(), dir, false)
	if err != nil {
		t.Fatal(err)
	}
	exercise(t, d, p, raw, "")
	// The alias is confined to its path: nothing outside it is reachable.
	if _, err := d.Open(context.Background(), "elsewhere/x"); err == nil || errors.Is(err, kvfs.ErrNotFound) {
		t.Fatalf("a key outside the alias was not refused: %v", err)
	}
}

// Q3: without a store (no alias, or one left unset under W17_ENV=dev) the
// pages go to a temporary directory, with a warning.
func TestNoStoreFallsBackToATemporaryDirectory(t *testing.T) {
	t.Setenv("TMPDIR", t.TempDir())
	var logs []string
	logf := func(f string, a ...any) { logs = append(logs, f) }
	d, p, err := ssr.OpenStore(nil, "APP_GATEWAY", logf)
	if err != nil || d == nil || p != "ssr" {
		t.Fatalf("no alias: %v %q", err, p)
	}
	if len(logs) != 1 || !strings.Contains(logs[0], "SSR_PAGE_CACHE") {
		t.Fatalf("no warning: %v", logs)
	}
	// Review L5: a fresh directory of its own (unpredictable, 0700), never
	// one another local user could have planted.
	dirs, _ := filepath.Glob(filepath.Join(os.TempDir(), "w17-ssr-app_gateway-*"))
	if len(dirs) != 1 {
		t.Fatalf("temporary directories: %v", dirs)
	}
	if st, err := os.Stat(dirs[0]); err != nil || st.Mode().Perm() != 0o700 {
		t.Fatalf("%s: %v %v, want 0700", dirs[0], st.Mode(), err)
	}
	planted := filepath.Join(os.TempDir(), "w17-ssr-app_gateway")
	if _, err := os.Stat(planted); err == nil {
		t.Fatalf("the predictable %s was made", planted)
	}
	// An alias whose store is unset under W17_ENV=dev answers
	// ErrNotConfigured: the same fallback.
	logs = nil
	if _, _, err := ssr.OpenStore(notConfigured{}, "APP_GATEWAY", logf); err != nil || len(logs) != 2 {
		t.Fatalf("an unset dev store: %v %v", err, logs)
	}
	if dirs, _ = filepath.Glob(filepath.Join(os.TempDir(), "w17-ssr-app_gateway-*")); len(dirs) != 2 {
		t.Fatalf("a second fallback reused a directory: %v", dirs)
	}
	if _, _, err := ssr.OpenStore(brokenAlias{}, "APP_GATEWAY", logf); err == nil {
		t.Fatal("an alias that fails otherwise fell back")
	}
}

type brokenAlias struct{}

func (brokenAlias) Objects() (kvfs.Driver, string, error) { return nil, "", errors.New("boom") }

type notConfigured struct{}

func (notConfigured) Objects() (kvfs.Driver, string, error) {
	return nil, "", storage.ErrNotConfigured
}

// The page cache is an object alias: one on a KV store is refused, naming
// the store.
func TestPageCacheOnAKVAliasIsRefused(t *testing.T) {
	mr := miniredis.RunT(t)
	stores := []storage.StoreSpec{{Name: "cache", Kind: storage.KindKV}}
	aliases := []storage.AliasSpec{{Key: "ssr-pages", Store: "cache", Path: "ssr", Feature: storage.FeatureSSRPageCache}}
	reg, err := registry(t, map[string]string{storage.EnvName("cache"): "redis://" + mr.Addr() + "/0"}, false, stores, aliases)
	if err != nil {
		t.Fatal(err)
	}
	sys, err := system.Open(reg, storage.FeatureSSRPageCache)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := ssr.OpenStore(sys, "P", nil); err == nil || !strings.Contains(err.Error(), "not an object store") {
		t.Fatalf("a KV alias accepted: %v", err)
	}
}

func TestPageCacheOnS3Live(t *testing.T) {
	tmpl := os.Getenv("W17_STORAGE_LIVE_S3_DSN")
	if tmpl == "" {
		if os.Getenv("W17_REQUIRE_LIVE_STORAGE") == "1" {
			t.Fatal("W17_REQUIRE_LIVE_STORAGE=1 but W17_STORAGE_LIVE_S3_DSN is not set — refusing to skip-green")
		}
		t.Skip("W17_STORAGE_LIVE_S3_DSN not set — live store test skipped")
	}
	var b [5]byte
	_, _ = rand.Read(b[:])
	bucket, prefix := "ssr-"+hex.EncodeToString(b[:]), "pfx"
	stores, aliases := pagesAlias("cache", storage.KindObject)
	reg, err := registry(t, map[string]string{storage.EnvName("cache"): strings.Replace(tmpl, "{loc}", bucket+"/"+prefix, 1)}, false, stores, aliases)
	if err != nil {
		t.Fatal(err)
	}
	sys, err := system.Open(reg, storage.FeatureSSRPageCache)
	if err != nil {
		t.Fatal(err)
	}
	d, p, err := ssr.OpenStore(sys, "APP_GATEWAY", nil)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := kvfsstore.Open(context.Background(), strings.Replace(tmpl, "{loc}", bucket, 1), false)
	if err != nil {
		t.Fatal(err)
	}
	exercise(t, d, p, raw, prefix+"/")
}
