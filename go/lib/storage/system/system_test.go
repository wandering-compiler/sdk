package system_test

import (
	"context"
	"crypto/sha256"
	"errors"
	"log/slog"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"

	"github.com/wandering-compiler/sdk/go/internal/redisclient"
	"github.com/wandering-compiler/sdk/go/lib/dpop"
	"github.com/wandering-compiler/sdk/go/lib/dpop/dpopstore"
	"github.com/wandering-compiler/sdk/go/lib/kvfs"
	"github.com/wandering-compiler/sdk/go/lib/storage"
	"github.com/wandering-compiler/sdk/go/lib/storage/system"
)

func registry(t *testing.T, env map[string]string, dev bool, stores []storage.StoreSpec, aliases []storage.AliasSpec) (*storage.Registry, error) {
	t.Helper()
	r, err := storage.Open(t.Context(), storage.Config{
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

// implicitDPoP is what codegen adds when no DPoP alias is declared: the
// store w17-dpop (KV, eviction NONE) and the alias w17-dpop-replay at path
// w17:dpop, read from <P>_DPOP_REDIS_DSN until a deploy writes the new name.
func implicitDPoP() ([]storage.StoreSpec, []storage.AliasSpec) {
	return []storage.StoreSpec{{Name: "w17-dpop", Kind: storage.KindKV, Legacy: []string{"APP_GATEWAY_DPOP_REDIS_DSN"}, DevOptional: true}},
		[]storage.AliasSpec{{Key: "w17-dpop-replay", Store: "w17-dpop", Path: "w17:dpop", Feature: storage.FeatureDPoPReplay}}
}

// The DPoP replay store on the implicit alias keeps exactly the keys a
// 0.2 gateway writes (`w17:dpop:<prefix lower>:<surface>:{bound,mint}:…`):
// a proof one side recorded is a replay on the other during a blue/green
// switch.
func TestDPoPOnTheImplicitAliasKeepsTheKeys(t *testing.T) {
	mr := miniredis.RunT(t)
	stores, aliases := implicitDPoP()
	reg, err := registry(t, map[string]string{"APP_GATEWAY_DPOP_REDIS_DSN": "redis://" + mr.Addr()}, false, stores, aliases)
	if err != nil {
		t.Fatal(err)
	}
	sys, err := system.Open(reg, storage.FeatureDPoPReplay)
	if err != nil {
		t.Fatal(err)
	}
	if sys.Alias() != "w17-dpop-replay" || sys.StoreName() != "w17-dpop" || sys.Feature() != storage.FeatureDPoPReplay {
		t.Errorf("resolved %s on %s for %s", sys.Alias(), sys.StoreName(), sys.Feature())
	}
	_, prefix, err := sys.Redis()
	if err != nil || prefix != "w17:dpop:" {
		t.Fatalf("Redis() prefix = %q, %v", prefix, err)
	}
	newStore, err := dpopstore.NewRedisJTIStoreOnAlias(sys, "app_gateway_:rest:bound:")
	if err != nil {
		t.Fatal(err)
	}
	rec := dpop.JTIRecord{Thumbprint: "tp", ProofSum: sha256.Sum256([]byte("h")), FirstSeen: time.Now()}
	if _, stored, err := newStore.Record(t.Context(), dpop.JTIKey{Thumb: "tp", JTI: "jti-1"}, rec, time.Minute); err != nil || !stored {
		t.Fatalf("Record = %v, %v", stored, err)
	}
	newKeys := mr.Keys()

	mr2 := miniredis.RunT(t)
	c2, err := redisclient.OpenDriver("redis://" + mr2.Addr())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c2.Close)
	oldStore, err := dpopstore.NewRedisJTIStore(redisclient.Wrap(c2), dpopstore.WithRedisPrefix("w17:dpop:"+strings.ToLower("APP_GATEWAY_")+":rest"+":bound:"))
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := oldStore.Record(context.Background(), dpop.JTIKey{Thumb: "tp", JTI: "jti-1"}, rec, time.Minute); err != nil {
		t.Fatal(err)
	}
	oldKeys := mr2.Keys()
	sort.Strings(newKeys)
	sort.Strings(oldKeys)
	if strings.Join(newKeys, "\n") != strings.Join(oldKeys, "\n") {
		t.Errorf("keys differ\n alias: %v\n 0.2:   %v", newKeys, oldKeys)
	}
	// And on one Redis the 0.2 store answers the alias store's record as a
	// repeat.
	c1, err := redisclient.OpenDriver("redis://" + mr.Addr())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c1.Close)
	old1, _ := dpopstore.NewRedisJTIStore(redisclient.Wrap(c1), dpopstore.WithRedisPrefix("w17:dpop:app_gateway_:rest:bound:"))
	if _, stored, err := old1.Record(context.Background(), dpop.JTIKey{Thumb: "tp", JTI: "jti-1"}, rec, time.Minute); err != nil || stored {
		t.Errorf("the 0.2 store did not see the alias store's jti: stored=%v err=%v", stored, err)
	}
}

func TestNewRedisJTIStoreOnAliasRefusesABadSubPrefix(t *testing.T) {
	mr := miniredis.RunT(t)
	stores, aliases := implicitDPoP()
	reg, err := registry(t, map[string]string{"W17_STORE_W17_DPOP_DSN": "redis://" + mr.Addr()}, false, stores, aliases)
	if err != nil {
		t.Fatal(err)
	}
	sys, _ := system.Open(reg, storage.FeatureDPoPReplay)
	for _, sub := range []string{"", "no-colon", "{tag}:"} {
		if _, err := dpopstore.NewRedisJTIStoreOnAlias(sys, sub); err == nil {
			t.Errorf("sub-prefix %q accepted", sub)
		}
	}
}

// Under W17_ENV=dev the implicit store may stay unset: the feature is told
// ErrNotConfigured and keeps its in-memory store. Outside dev it refuses
// the boot naming the variable.
func TestDevOptionalStoreFallsBack(t *testing.T) {
	stores, aliases := implicitDPoP()
	reg, err := registry(t, map[string]string{}, true, stores, aliases)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := system.Open(reg, storage.FeatureDPoPReplay); !errors.Is(err, storage.ErrNotConfigured) {
		t.Errorf("system.Open on an unset dev store = %v; want ErrNotConfigured", err)
	}
	if _, err := registry(t, map[string]string{}, false, stores, aliases); err == nil || !strings.Contains(err.Error(), "W17_STORE_W17_DPOP_DSN") {
		t.Errorf("outside dev = %v; want not configured naming the variable", err)
	}
}

func TestOpenResolvesByFeature(t *testing.T) {
	mr := miniredis.RunT(t)
	dir := t.TempDir()
	reg, err := registry(t, map[string]string{"W17_STORE_REPLAY_DSN": "redis://" + mr.Addr(), "W17_STORE_MEDIA_DSN": dir}, false,
		[]storage.StoreSpec{{Name: "replay", Kind: storage.KindKV}, {Name: "media", Kind: storage.KindObject}},
		[]storage.AliasSpec{
			{Key: "replay-a", Store: "replay", Path: "dpop", Feature: storage.FeatureDPoPReplay},
			{Key: "geo", Store: "media", Path: "/system/geoip/", Feature: storage.FeatureGeoIP},
		})
	if err != nil {
		t.Fatal(err)
	}
	geo, err := system.Open(reg, storage.FeatureGeoIP)
	if err != nil {
		t.Fatal(err)
	}
	d, path, err := geo.Objects()
	if err != nil || path != "system/geoip" {
		t.Fatalf("Objects() = %q, %v", path, err)
	}
	if _, _, err := geo.Redis(); err == nil {
		t.Error("an object alias gave a Redis client")
	}
	// The raw driver is still confined to the alias.
	if err := d.Delete(t.Context(), "other/x"); err == nil {
		t.Error("the system driver reached a key outside its alias")
	}
	if _, err := d.Stat(t.Context(), "system/geoip/dbip.mmdb"); !errors.Is(err, kvfs.ErrNotFound) {
		t.Errorf("Stat inside the alias = %v", err)
	}
	dp, _ := system.Open(reg, storage.FeatureDPoPReplay)
	if _, _, err := dp.Objects(); err == nil {
		t.Error("a KV alias gave an object driver")
	}
	if _, err := system.Open(reg, storage.FeatureSSRPageCache); err == nil {
		t.Error("a feature without an alias resolved")
	}
	if _, err := system.Open(nil, storage.FeatureGeoIP); err == nil {
		t.Error("a nil registry resolved")
	}
}

// A nil *Store held in a feature's alias interface is not == nil; it answers
// an error instead of panicking.
func TestANilStoreIsAnError(t *testing.T) {
	var s *system.Store
	if _, _, err := s.Redis(); err == nil {
		t.Error("Redis on a nil Store answered no error")
	}
	if _, _, err := s.Objects(); err == nil {
		t.Error("Objects on a nil Store answered no error")
	}
	if _, err := dpopstore.NewRedisJTIStoreOnAlias(s, "p:gw:bound:"); err == nil {
		t.Error("a typed-nil alias was accepted by dpopstore")
	}
}
