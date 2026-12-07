package storage

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"

	"github.com/wandering-compiler/sdk/go/lib/kvfs"
	localfs "github.com/wandering-compiler/sdk/go/lib/kvfs/local_fs"
)

// env is a fake environment for Config.
type env map[string]string

func (e env) lookup(k string) (string, bool) { v, ok := e[k]; return v, ok }
func (e env) environ() []string {
	out := make([]string, 0, len(e))
	for k, v := range e {
		out = append(out, k+"="+v)
	}
	return out
}

func logBuf() (*slog.Logger, *bytes.Buffer) {
	var b bytes.Buffer
	return slog.New(slog.NewTextHandler(&b, nil)), &b
}

func cfgWith(e env, stores []StoreSpec, aliases []AliasSpec) Config {
	l, _ := logBuf()
	return Config{Tier: "business", Stores: stores, Aliases: aliases, LookupEnv: e.lookup, Environ: e.environ, Logger: l}
}

func TestEnvName(t *testing.T) {
	for in, want := range map[string]string{
		"my-s3-storage": "W17_STORE_MY_S3_STORAGE_DSN",
		"cache":         "W17_STORE_CACHE_DSN",
		"w17-dpop":      "W17_STORE_W17_DPOP_DSN",
		"a.b":           "W17_STORE_A_B_DSN",
	} {
		if got := EnvName(in); got != want {
			t.Errorf("EnvName(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestObjectPath(t *testing.T) {
	for in, want := range map[string]string{
		"/images/product":  "images/product",
		"images/product":   "images/product",
		"images/product/":  "images/product",
		" /avatars ":       "avatars",
		"billing/invoices": "billing/invoices",
	} {
		got, err := ObjectPath(in)
		if err != nil || got != want {
			t.Errorf("ObjectPath(%q) = %q, %v; want %q", in, got, err, want)
		}
	}
	for _, bad := range []string{"", "/", "a//b", "a/../b", "./a", "a/.", "..", "a/\x00", `a\b`, "a/b\nc", "a/\x7f"} {
		if got, err := ObjectPath(bad); err == nil {
			t.Errorf("ObjectPath(%q) = %q; want a refusal", bad, got)
		}
	}
}

func TestKVPath(t *testing.T) {
	for _, ok := range []string{"w17:dpop", "billing:rates", "a", "a_b-c:9"} {
		if err := KVPath(ok); err != nil {
			t.Errorf("KVPath(%q): %v", ok, err)
		}
	}
	for _, bad := range []string{"", "a::b", ":a", "a:", "{tag}", "a:{b}", "Billing", "a/b", "a b"} {
		if err := KVPath(bad); err == nil {
			t.Errorf("KVPath(%q) accepted", bad)
		}
	}
}

func objectStore(name string) StoreSpec { return StoreSpec{Name: name, Kind: KindObject} }

func TestOpen_AnUnsetStoreIsNotConfigured(t *testing.T) {
	_, err := Open(t.Context(), cfgWith(env{}, []StoreSpec{objectStore("my-s3-storage")},
		[]AliasSpec{{Key: "avatars", Store: "my-s3-storage", Path: "avatars", Access: AccessRead}}))
	if err == nil {
		t.Fatal("an unset store opened")
	}
	if !errors.Is(err, ErrNotConfigured) {
		t.Errorf("err = %v; want ErrNotConfigured", err)
	}
	if want := "store `my-s3-storage` is not configured: set W17_STORE_MY_S3_STORAGE_DSN"; err.Error() != want {
		t.Errorf("err = %q\nwant  %q", err, want)
	}
}

// A misspelt variable must end as "not configured", never as a write
// somewhere else: the store's own name is the only one read.
func TestOpen_AMisspeltVariableIsNotReadAndIsLogged(t *testing.T) {
	dir := t.TempDir()
	e := env{"W17_STORE_MEDAI_TYPO_DSN": dir, "W17_STORE_OTHERS_STORE_DSN": dir}
	cfg := cfgWith(e, []StoreSpec{objectStore("media-typo")},
		[]AliasSpec{{Key: "avatars", Store: "media-typo", Path: "avatars", Access: AccessRead}})
	cfg.ProjectStores = []string{"media-typo", "others-store"}
	l, buf := logBuf()
	cfg.Logger = l
	if _, err := Open(t.Context(), cfg); !errors.Is(err, ErrNotConfigured) {
		t.Fatalf("err = %v; want not configured", err)
	}
	out := buf.String()
	if !strings.Contains(out, "W17_STORE_MEDAI_TYPO_DSN") || !strings.Contains(out, "media-typo, others-store") {
		t.Errorf("the typo is not logged with the declared names:\n%s", out)
	}
	if strings.Contains(out, "W17_STORE_OTHERS_STORE_DSN") {
		t.Errorf("another process's store was logged as unknown:\n%s", out)
	}
	if strings.Contains(out, dir) {
		t.Errorf("a variable's value was logged:\n%s", out)
	}
}

func TestOpen_KindMustFitTheScheme(t *testing.T) {
	cases := []struct {
		spec StoreSpec
		dsn  string
		path string
	}{
		{objectStore("obj-redis"), "redis://:s3cret@cache:6379/0", "avatars"},
		{objectStore("obj-relative"), "relative/dir", "avatars"},
		{StoreSpec{Name: "kv-s3", Kind: KindKV}, "s3://AKID:s3cret@bucket", "rates"},
		{StoreSpec{Name: "kv-file", Kind: KindKV}, "/var/lib/x", "rates"},
	}
	for _, c := range cases {
		e := env{EnvName(c.spec.Name): c.dsn}
		_, err := Open(t.Context(), cfgWith(e, []StoreSpec{c.spec}, []AliasSpec{{Key: "a", Store: c.spec.Name, Path: c.path, Access: AccessRead}}))
		if err == nil {
			t.Errorf("%s: %q accepted", c.spec.Name, c.dsn)
			continue
		}
		msg := err.Error()
		if !strings.Contains(msg, c.spec.Name) || !strings.Contains(msg, EnvName(c.spec.Name)) {
			t.Errorf("%s: the refusal does not name the store and its variable: %v", c.spec.Name, err)
		}
		// The declared kind is what refuses, before any driver is tried.
		if want := "is " + map[Kind]string{KindObject: "an OBJECT", KindKV: "a KV"}[c.spec.Kind] + " store"; !strings.Contains(msg, want) {
			t.Errorf("%s: the refusal does not say the declared kind (%q): %v", c.spec.Name, want, err)
		}
		if strings.Contains(msg, "s3cret") {
			t.Errorf("%s: the refusal repeats a credential: %v", c.spec.Name, err)
		}
	}
}

func TestOpen_LegacyVariables(t *testing.T) {
	dir := t.TempDir()
	spec := StoreSpec{Name: "legacy-one", Kind: KindObject, Legacy: []string{"APP_GW_UPLOAD_MEDIA_ROOT", "APP_ADMIN_UPLOAD_MEDIA_ROOT"}}
	aliases := []AliasSpec{{Key: "avatars", Store: "legacy-one", Path: "avatars", Access: AccessWrite}}

	t.Run("the old variable is read with one warning", func(t *testing.T) {
		cfg := cfgWith(env{"APP_ADMIN_UPLOAD_MEDIA_ROOT": dir}, []StoreSpec{spec}, aliases)
		l, buf := logBuf()
		cfg.Logger = l
		r, err := Open(t.Context(), cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = r.Close() }()
		if !strings.Contains(buf.String(), "APP_ADMIN_UPLOAD_MEDIA_ROOT") || !strings.Contains(buf.String(), "W17_STORE_LEGACY_ONE_DSN") {
			t.Errorf("no warning naming the old and the new variable:\n%s", buf.String())
		}
		buf.Reset()
		r2, err := Open(t.Context(), cfg)
		if err != nil {
			t.Fatal(err)
		}
		_ = r2.Close()
		if buf.Len() != 0 {
			t.Errorf("the warning was repeated:\n%s", buf.String())
		}
	})
	t.Run("two old variables that differ refuse", func(t *testing.T) {
		e := env{"APP_GW_UPLOAD_MEDIA_ROOT": dir, "APP_ADMIN_UPLOAD_MEDIA_ROOT": dir + "/elsewhere"}
		_, err := Open(t.Context(), cfgWith(e, []StoreSpec{spec}, aliases))
		if err == nil || !strings.Contains(err.Error(), "one store now") {
			t.Fatalf("err = %v; want the split refused", err)
		}
		if strings.Contains(err.Error(), dir) {
			t.Errorf("the refusal repeats a value: %v", err)
		}
	})
	t.Run("two equal old variables are one", func(t *testing.T) {
		e := env{"APP_GW_UPLOAD_MEDIA_ROOT": dir, "APP_ADMIN_UPLOAD_MEDIA_ROOT": dir}
		r, err := Open(t.Context(), cfgWith(e, []StoreSpec{spec}, aliases))
		if err != nil {
			t.Fatal(err)
		}
		_ = r.Close()
	})
	t.Run("the new variable wins", func(t *testing.T) {
		newDir := t.TempDir()
		e := env{"W17_STORE_LEGACY_ONE_DSN": newDir, "APP_GW_UPLOAD_MEDIA_ROOT": dir, "APP_ADMIN_UPLOAD_MEDIA_ROOT": dir + "/x"}
		r, err := Open(t.Context(), cfgWith(e, []StoreSpec{spec}, aliases))
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = r.Close() }()
		w, err := r.ObjectWriter("avatars")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := w.Put(t.Context(), "avatars/a.txt", strings.NewReader("x")); err != nil {
			t.Fatal(err)
		}
		if _, err := os.Stat(filepath.Join(newDir, "avatars", "a.txt")); err != nil {
			t.Errorf("not written to the new variable's store: %v", err)
		}
	})
}

func TestCheckConfig_Refusals(t *testing.T) {
	kvNone := StoreSpec{Name: "replay", Kind: KindKV}
	kvCache := StoreSpec{Name: "cache", Kind: KindKV, Eviction: EvictionAllowed}
	obj := objectStore("media")
	cases := map[string]Config{
		"alias on an undeclared store": {Stores: []StoreSpec{obj}, Aliases: []AliasSpec{{Key: "a", Store: "nope", Path: "a", Access: AccessRead}}},
		"two aliases of one key":       {Stores: []StoreSpec{obj}, Aliases: []AliasSpec{{Key: "a", Store: "media", Path: "a", Access: AccessRead}, {Key: "a", Store: "media", Path: "b", Access: AccessRead}}},
		"DPoP on an evicting store":    {Stores: []StoreSpec{kvCache}, Aliases: []AliasSpec{{Key: "d", Store: "cache", Path: "dpop", Feature: FeatureDPoPReplay}}},
		"DPoP on an object store":      {Stores: []StoreSpec{obj}, Aliases: []AliasSpec{{Key: "d", Store: "media", Path: "dpop", Feature: FeatureDPoPReplay}}},
		"GeoIP on a KV store":          {Stores: []StoreSpec{kvNone}, Aliases: []AliasSpec{{Key: "g", Store: "replay", Path: "geo", Feature: FeatureGeoIP}}},
		"two aliases of one feature":   {Stores: []StoreSpec{kvNone}, Aliases: []AliasSpec{{Key: "d1", Store: "replay", Path: "a", Feature: FeatureDPoPReplay}, {Key: "d2", Store: "replay", Path: "b", Feature: FeatureDPoPReplay}}},
		"default_ttl on an object":     {Stores: []StoreSpec{obj}, Aliases: []AliasSpec{{Key: "a", Store: "media", Path: "a", Access: AccessWrite, DefaultTTL: time.Minute}}},
		"a KV path with a brace":       {Stores: []StoreSpec{kvNone}, Aliases: []AliasSpec{{Key: "a", Store: "replay", Path: "{x}", Access: AccessWrite}}},
		"an object path with ..":       {Stores: []StoreSpec{obj}, Aliases: []AliasSpec{{Key: "a", Store: "media", Path: "a/../b", Access: AccessWrite}}},
		"an alias without access":      {Stores: []StoreSpec{obj}, Aliases: []AliasSpec{{Key: "a", Store: "media", Path: "a"}}},
		"two stores of one variable":   {Stores: []StoreSpec{obj, objectStore("MEDIA")}},
		"eviction on an object store":  {Stores: []StoreSpec{{Name: "o", Kind: KindObject, Eviction: EvictionAllowed}}},
		"a store without a kind":       {Stores: []StoreSpec{{Name: "o"}}},
	}
	for name, cfg := range cases {
		if _, _, err := checkConfig(cfg); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

func openObject(t *testing.T, dir string, aliases ...AliasSpec) *Registry {
	t.Helper()
	name := "obj-" + strings.ToLower(strings.ReplaceAll(t.Name(), "/", "-"))
	for i := range aliases {
		aliases[i].Store = name
	}
	r, err := Open(t.Context(), cfgWith(env{EnvName(name): dir}, []StoreSpec{objectStore(name)}, aliases))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = r.Close() })
	return r
}

// Keys stay store-root keys: what kvfs.Put with a 0.2 field's placement
// (`bucket_path: "/avatars"`) returned is read back through the alias of
// path "avatars" unchanged — stored handles survive the move to aliases.
func TestObject_HandlesAreStoreRootKeys(t *testing.T) {
	dir := t.TempDir()
	r := openObject(t, dir, AliasSpec{Key: "avatars", Path: "/avatars/", Access: AccessWrite})
	w, err := r.ObjectWriter("avatars")
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	handle, err := w.PutPlaced(ctx, kvfs.Placement{BucketPath: "/avatars", ExpectedObjects: 1 << 20, MaxPerBucket: 1000}, strings.NewReader("png"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(handle, "avatars/") || strings.Count(handle, "/") < 2 {
		t.Fatalf("handle %q is not <path>/<sub-bucket>/<object>", handle)
	}
	// A 0.2 driver over the same root reads it at the same key.
	old, err := kvfsOpenDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := old.Stat(ctx, handle); err != nil {
		t.Errorf("the handle is not the store-root key: %v", err)
	}
	rd, err := r.ObjectReader("avatars")
	if err != nil {
		t.Fatal(err)
	}
	got, err := rd.Get(ctx, handle)
	if err != nil || string(got) != "png" {
		t.Fatalf("Get = %q, %v", got, err)
	}
	// An image variant beside the object is under the alias too.
	if _, err := w.Put(ctx, handle+"~thumb", strings.NewReader("t")); err != nil {
		t.Errorf("a variant key was refused: %v", err)
	}
}

func TestObject_KeysOutsideTheAliasAreRefused(t *testing.T) {
	dir := t.TempDir()
	r := openObject(t, dir, AliasSpec{Key: "avatars", Path: "avatars", Access: AccessWrite})
	w, _ := r.ObjectWriter("avatars")
	rd, err := r.ObjectReader("avatars")
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	if err := os.WriteFile(filepath.Join(dir, "secret.txt"), []byte("s"), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{
		"secret.txt", "other/x", "avatars", "avatars/", "avatarsx/y", "/avatars/x",
		"avatars/../secret.txt", "avatars/./x", "avatars//x", "avatars/x/..", "",
		"avatars/.w17-staging/w17-upload-1", "avatars/ab/.hidden",
		// A backslash is a separator to some backends (MinIO, an Azure
		// front end that canonicalises it); control bytes are never part of
		// a handle.
		`avatars/a\..\..\secret.txt`, `avatars\x`, "avatars/x\r\nInjected", "avatars/x\x01", "avatars/x\x1f", "avatars/x\x7f",
	} {
		if _, err := w.Get(ctx, key); !errors.Is(err, ErrOutsideAlias) {
			t.Errorf("Get(%q) = %v; want ErrOutsideAlias", key, err)
		}
		if _, err := w.Stat(ctx, key); !errors.Is(err, ErrOutsideAlias) {
			t.Errorf("Stat(%q) = %v; want ErrOutsideAlias", key, err)
		}
		if _, err := w.Put(ctx, key, strings.NewReader("x")); !errors.Is(err, ErrOutsideAlias) {
			t.Errorf("Put(%q) = %v; want ErrOutsideAlias", key, err)
		}
		if err := w.Delete(ctx, key); !errors.Is(err, ErrOutsideAlias) {
			t.Errorf("Delete(%q) = %v; want ErrOutsideAlias", key, err)
		}
		if _, err := w.Driver().PutFromTempFile(ctx, key, "/nonexistent"); !errors.Is(err, ErrOutsideAlias) {
			t.Errorf("Driver().PutFromTempFile(%q) = %v; want ErrOutsideAlias", key, err)
		}
		if _, err := w.Reader().Open(ctx, key); !errors.Is(err, ErrOutsideAlias) {
			t.Errorf("Reader().Open(%q) = %v; want ErrOutsideAlias", key, err)
		}
		// The seekable opens are the download route's read path.
		if _, err := w.OpenSeekable(ctx, key); !errors.Is(err, ErrOutsideAlias) {
			t.Errorf("OpenSeekable(%q) = %v; want ErrOutsideAlias", key, err)
		}
		if _, err := kvfs.OpenSeekableSized(ctx, w.Driver(), key, 1); !errors.Is(err, ErrOutsideAlias) {
			t.Errorf("kvfs.OpenSeekableSized(Driver(), %q) = %v; want ErrOutsideAlias", key, err)
		}
		for name, rd := range map[string]kvfs.Reader{"writer": w.Reader(), "reader": rd.Reader()} {
			if _, err := rd.OpenSeekable(ctx, key); !errors.Is(err, ErrOutsideAlias) {
				t.Errorf("%s Reader().OpenSeekable(%q) = %v; want ErrOutsideAlias", name, key, err)
			}
			so, ok := rd.(kvfs.SizedSeekableOpener)
			if !ok {
				t.Fatalf("%s Reader() lost the sized seekable open", name)
			}
			if _, err := so.OpenSeekableSized(ctx, key, 1); !errors.Is(err, ErrOutsideAlias) {
				t.Errorf("%s Reader().OpenSeekableSized(%q) = %v; want ErrOutsideAlias", name, key, err)
			}
		}
	}
	// A placement outside the alias is refused before anything is stored.
	if _, err := w.PutPlaced(ctx, kvfs.Placement{BucketPath: "/other"}, strings.NewReader("x")); !errors.Is(err, ErrOutsideAlias) {
		t.Errorf("PutPlaced outside the alias = %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "secret.txt")); err != nil {
		t.Errorf("a key outside the alias was deleted: %v", err)
	}
	for _, rel := range []string{"", "../x", "a//b", ".", `a\b`, "a\tb"} {
		if k, err := w.Key(rel); err == nil {
			t.Errorf("Key(%q) = %q; want a refusal", rel, k)
		}
	}
	if k, err := w.Key("2026/report.pdf"); err != nil || k != "avatars/2026/report.pdf" {
		t.Errorf("Key = %q, %v", k, err)
	}
}

// A reader is a distinct type: it has no write method, and neither it nor
// the kvfs.Reader it hands out can be asserted into a writer.
func TestReadersCannotBecomeWriters(t *testing.T) {
	for _, typ := range []reflect.Type{reflect.TypeFor[*ObjectReader](), reflect.TypeFor[*KVReader]()} {
		for _, m := range []string{"Put", "PutPlaced", "Delete", "Set", "Driver", "PutFromTempFile"} {
			if _, has := typ.MethodByName(m); has {
				t.Errorf("%s has %s", typ, m)
			}
		}
	}
	dir := t.TempDir()
	r := openObject(t, dir,
		AliasSpec{Key: "ro", Path: "ro", Access: AccessRead},
		AliasSpec{Key: "rw", Path: "rw", Access: AccessWrite})
	rd, err := r.ObjectReader("ro")
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := any(rd.Reader()).(kvfs.Driver); ok {
		t.Error("a reader's kvfs.Reader is a kvfs.Driver")
	}
	if _, ok := any(rd).(interface {
		Delete(context.Context, string) error
	}); ok {
		t.Error("an ObjectReader can delete")
	}
	if _, err := r.ObjectWriter("ro"); err == nil || !errors.Is(err, ErrUnknownAlias) {
		t.Errorf("ObjectWriter on a reader alias = %v", err)
	}
	h, err := r.Instance("ro")
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := h.(*ObjectWriter); ok {
		t.Error("Instance handed a writer for a read-only alias")
	}
	// The reader view of a writer alias is a reader, not the writer.
	rv, err := r.ObjectReader("rw")
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := any(rv).(interface {
		Driver() kvfs.Driver
	}); ok {
		t.Error("the reader view of a writer alias carries the writer's driver")
	}
	if _, err := r.Instance("nope"); err == nil || !strings.Contains(err.Error(), "ro, rw") {
		t.Errorf("an unknown alias does not list the tier's aliases: %v", err)
	}
}

// Only the writer creates a missing root; a reader is refused one, so a
// typo cannot become an empty store answering "not found".
func TestObject_OnlyTheWriterEnsuresTheRoot(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "not-yet")
	_, err := Open(t.Context(), cfgWith(env{EnvName("ensure-r"): missing}, []StoreSpec{objectStore("ensure-r")},
		[]AliasSpec{{Key: "a", Store: "ensure-r", Path: "a", Access: AccessRead}}))
	if err == nil {
		t.Fatal("a reader opened a missing root")
	}
	r, err := Open(t.Context(), cfgWith(env{EnvName("ensure-w"): missing}, []StoreSpec{objectStore("ensure-w")},
		[]AliasSpec{{Key: "a", Store: "ensure-w", Path: "a", Access: AccessWrite}}))
	if err != nil {
		t.Fatalf("the writer did not create its root: %v", err)
	}
	_ = r.Close()
	if _, err := os.Stat(missing); err != nil {
		t.Errorf("root not created: %v", err)
	}
}

func openKV(t *testing.T, mr *miniredis.Miniredis, aliases ...AliasSpec) *Registry {
	t.Helper()
	name := "kv-" + strings.ToLower(strings.ReplaceAll(t.Name(), "/", "-"))
	for i := range aliases {
		aliases[i].Store = name
	}
	r, err := Open(t.Context(), cfgWith(env{EnvName(name): "redis://" + mr.Addr()}, []StoreSpec{{Name: name, Kind: KindKV}}, aliases))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = r.Close() })
	return r
}

func TestKV_KeysArePrefixedAndTheTTLRuleHolds(t *testing.T) {
	mr := miniredis.RunT(t)
	r := openKV(t, mr,
		AliasSpec{Key: "rates", Path: "billing:rates", Access: AccessWrite, DefaultTTL: 15 * time.Minute},
		AliasSpec{Key: "flags", Path: "billing:flags", Access: AccessWrite},
		AliasSpec{Key: "ro", Path: "billing:ro", Access: AccessRead})
	ctx := t.Context()
	rates, err := r.KVWriter("rates")
	if err != nil {
		t.Fatal(err)
	}
	if err := rates.Set(ctx, "eur", []byte("1.0"), 0); err != nil {
		t.Fatal(err)
	}
	if v, _ := mr.Get("billing:rates:eur"); v != "1.0" {
		t.Errorf("stored at the wrong key: %v", mr.Keys())
	}
	if ttl := mr.TTL("billing:rates:eur"); ttl != 15*time.Minute {
		t.Errorf("ttl 0 took %s; want the alias's default 15m", ttl)
	}
	if err := rates.Set(ctx, "usd", []byte("2"), time.Minute); err != nil {
		t.Fatal(err)
	}
	if ttl := mr.TTL("billing:rates:usd"); ttl != time.Minute {
		t.Errorf("ttl > 0 took %s; want 1m", ttl)
	}
	v, found, err := rates.Get(ctx, "eur")
	if err != nil || !found || string(v) != "1.0" {
		t.Errorf("Get = %q %v %v", v, found, err)
	}
	if _, found, err := rates.Get(ctx, "gone"); err != nil || found {
		t.Errorf("a missing key: found=%v err=%v", found, err)
	}

	flags, _ := r.KVWriter("flags")
	if err := flags.Set(ctx, "x", []byte("1"), 0); !errors.Is(err, ErrTTLRequired) {
		t.Errorf("ttl 0 without default_ttl = %v; want ErrTTLRequired", err)
	}
	if mr.Exists("billing:flags:x") {
		t.Error("a refused write stored the key")
	}
	if err := flags.Set(ctx, "x", []byte("1"), NoExpiry); err != nil {
		t.Fatal(err)
	}
	if ttl := mr.TTL("billing:flags:x"); ttl != 0 {
		t.Errorf("NoExpiry left a ttl of %s", ttl)
	}
	for _, neg := range []time.Duration{-5 * time.Second, -1, NoExpiry + 1} {
		if err := flags.Set(ctx, "y", []byte("1"), neg); err == nil {
			t.Errorf("the negative ttl %d other than NoExpiry was accepted", neg)
		}
	}
	if err := flags.Delete(ctx, "x"); err != nil || mr.Exists("billing:flags:x") {
		t.Errorf("Delete: %v", err)
	}
	if err := flags.Set(ctx, "", []byte("1"), NoExpiry); err == nil {
		t.Error("an empty key was accepted")
	}

	if _, err := r.KVWriter("ro"); !errors.Is(err, ErrUnknownAlias) {
		t.Errorf("KVWriter on a reader alias = %v", err)
	}
	ro, err := r.KVReader("ro")
	if err != nil {
		t.Fatal(err)
	}
	if err := mr.Set("billing:ro:k", "v"); err != nil {
		t.Fatal(err)
	}
	if v, found, _ := ro.Get(ctx, "k"); !found || string(v) != "v" {
		t.Errorf("reader Get = %q %v", v, found)
	}
	if _, err := r.ObjectReader("rates"); !errors.Is(err, ErrWrongKind) {
		t.Errorf("an object reader of a KV alias = %v", err)
	}
}

func TestJudgePolicy(t *testing.T) {
	none := StoreSpec{Name: "judge-none", Kind: KindKV}
	cache := StoreSpec{Name: "judge-cache", Kind: KindKV, Eviction: EvictionAllowed}
	refuse := []serverPolicy{{1 << 20, "allkeys-lru"}, {1 << 20, "volatile-lru"}, {1 << 20, "allkeys-random"}, {1 << 20, "volatile-ttl"}}
	for _, p := range refuse {
		err := judgePolicy(none, "W17_STORE_JUDGE_NONE_DSN", p, slog.Default())
		if err == nil || !strings.Contains(err.Error(), p.policy) || !strings.Contains(err.Error(), "W17_STORE_JUDGE_NONE_DSN") {
			t.Errorf("NONE on %v = %v; want a refusal naming the policy and the variable", p, err)
		}
	}
	for _, p := range []serverPolicy{{0, "allkeys-lru"}, {0, "noeviction"}, {1 << 20, "noeviction"}} {
		if err := judgePolicy(none, "V", p, slog.Default()); err != nil {
			t.Errorf("NONE on %v refused: %v", p, err)
		}
	}
	l, buf := logBuf()
	if err := judgePolicy(cache, "V", serverPolicy{1 << 20, "noeviction"}, l); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(buf.String(), "judge-cache") {
		t.Errorf("ALLOWED on noeviction not warned:\n%s", buf.String())
	}
	buf.Reset()
	for _, p := range []serverPolicy{{1 << 20, "allkeys-lru"}, {0, "noeviction"}} {
		if err := judgePolicy(cache, "V", p, l); err != nil {
			t.Errorf("ALLOWED on %v refused: %v", p, err)
		}
	}
	if buf.Len() != 0 {
		t.Errorf("an evicting or unbounded server was warned about for a cache:\n%s", buf.String())
	}
}

// A server that will not answer CONFIG (miniredis has no CONFIG GET, as a
// managed Redis may hide it) is logged with the policy the store needs; the
// boot goes on.
func TestEviction_AHiddenConfigIsLogged(t *testing.T) {
	mr := miniredis.RunT(t)
	cfg := cfgWith(env{"W17_STORE_HIDDEN_CFG_DSN": "redis://" + mr.Addr()}, []StoreSpec{{Name: "hidden-cfg", Kind: KindKV}},
		[]AliasSpec{{Key: "a", Store: "hidden-cfg", Path: "a", Access: AccessWrite}})
	l, buf := logBuf()
	cfg.Logger = l
	r, err := Open(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	_ = r.Close()
	if !strings.Contains(buf.String(), "hidden-cfg") || !strings.Contains(buf.String(), "noeviction") {
		t.Errorf("not logged with the needed policy:\n%s", buf.String())
	}
}

type fakeConfig map[string]string

func (f fakeConfig) ConfigGet(ctx context.Context, p string) *redis.MapStringStringCmd {
	cmd := redis.NewMapStringStringCmd(ctx, "config", "get", p)
	if v, ok := f[p]; ok {
		cmd.SetVal(map[string]string{p: v})
	} else {
		cmd.SetVal(map[string]string{})
	}
	return cmd
}

func TestReadPolicy(t *testing.T) {
	p, err := readPolicy(t.Context(), fakeConfig{"maxmemory": "1048576", "maxmemory-policy": " AllKeys-LRU "})
	if err != nil || p.maxmemory != 1048576 || p.policy != "allkeys-lru" {
		t.Errorf("readPolicy = %+v, %v", p, err)
	}
	if _, err := readPolicy(t.Context(), fakeConfig{"maxmemory-policy": "noeviction"}); err == nil {
		t.Error("a missing maxmemory was read as an answer")
	}
	if _, err := readPolicy(t.Context(), fakeConfig{"maxmemory": "x", "maxmemory-policy": "noeviction"}); err == nil {
		t.Error("a non-numeric maxmemory was read as an answer")
	}
}

// A system alias is not reachable from the app-facing API: Instance and the
// typed getters do not know its key.
func TestSystemAliasesAreNotAppHandles(t *testing.T) {
	mr := miniredis.RunT(t)
	r := openKV(t, mr,
		AliasSpec{Key: "w17-dpop-replay", Path: "w17:dpop", Feature: FeatureDPoPReplay},
		AliasSpec{Key: "rates", Path: "rates", Access: AccessWrite, DefaultTTL: time.Minute})
	if _, err := r.Instance("w17-dpop-replay"); !errors.Is(err, ErrUnknownAlias) {
		t.Errorf("Instance reached a system alias: %v", err)
	}
	if _, err := r.KVWriter("w17-dpop-replay"); !errors.Is(err, ErrUnknownAlias) {
		t.Errorf("KVWriter reached a system alias: %v", err)
	}
	if got := r.Aliases(); len(got) != 1 || got[0] != "rates" {
		t.Errorf("Aliases = %v", got)
	}
}

func TestOpen_DevOptionalStore(t *testing.T) {
	spec := StoreSpec{Name: "dev-opt", Kind: KindKV, DevOptional: true}
	aliases := []AliasSpec{{Key: "d", Store: "dev-opt", Path: "w17:dpop", Feature: FeatureDPoPReplay}}
	cfg := cfgWith(env{}, []StoreSpec{spec}, aliases)
	if _, err := Open(t.Context(), cfg); !errors.Is(err, ErrNotConfigured) {
		t.Fatalf("outside dev an unset store = %v; want not configured", err)
	}
	cfg.Dev = true
	r, err := Open(t.Context(), cfg)
	if err != nil {
		t.Fatalf("under dev: %v", err)
	}
	_ = r.Close()
}

func kvfsOpenDir(dir string) (kvfs.Driver, error) { return localfs.New(dir), nil }

// A value read from a legacy variable is refused under THAT variable's
// name — the one the operator set — with the new name beside it.
func TestOpen_RefusalsNameTheVariableThatWasRead(t *testing.T) {
	spec := StoreSpec{Name: "lg2", Kind: KindObject, Legacy: []string{"APP_GW_UPLOAD_MEDIA_ROOT"}}
	aliases := []AliasSpec{{Key: "avatars", Store: "lg2", Path: "avatars", Access: AccessWrite}}
	for _, v := range []string{"./uploads", "redis://cache:6379", "file://host/x"} {
		_, err := Open(t.Context(), cfgWith(env{"APP_GW_UPLOAD_MEDIA_ROOT": v}, []StoreSpec{spec}, aliases))
		if err == nil {
			t.Fatalf("%q accepted", v)
		}
		msg := err.Error()
		if !strings.Contains(msg, "APP_GW_UPLOAD_MEDIA_ROOT (the old name of W17_STORE_LG2_DSN)") {
			t.Errorf("%q: the refusal does not name the variable that was read: %v", v, err)
		}
	}
	kv := StoreSpec{Name: "lg-kv", Kind: KindKV, Legacy: []string{"APP_DPOP_REDIS_DSN"}}
	_, err := Open(t.Context(), cfgWith(env{"APP_DPOP_REDIS_DSN": "s3://bucket"}, []StoreSpec{kv},
		[]AliasSpec{{Key: "r", Store: "lg-kv", Path: "r", Access: AccessWrite}}))
	if err == nil || !strings.Contains(err.Error(), "APP_DPOP_REDIS_DSN (the old name of W17_STORE_LG_KV_DSN)") {
		t.Errorf("a KV legacy refusal = %v", err)
	}
	// The store's own variable is named as itself.
	_, err = Open(t.Context(), cfgWith(env{"W17_STORE_LG2_DSN": "./uploads"}, []StoreSpec{spec}, aliases))
	if err == nil || !strings.Contains(err.Error(), "W17_STORE_LG2_DSN must") || strings.Contains(err.Error(), "old name") {
		t.Errorf("the own variable's refusal = %v", err)
	}
}

// No driver refusal of a store's value repeats a credential it carries,
// whichever driver refused and however it quoted the value.
func TestOpen_DriverRefusalsAreRedacted(t *testing.T) {
	cases := []struct {
		spec StoreSpec
		dsn  string
	}{
		{objectStore("cr-file"), "file://AKIA:SUPERSECRET@host/x"},
		{objectStore("cr-s3"), "s3://AKIA:SUPERSECRET@media?path_style=maybe"},
		{objectStore("cr-az"), "azblob://acct/media?key=SUPERSECRET&sas=SUPERSECRET"},
		{StoreSpec{Name: "cr-redis", Kind: KindKV}, "redis://user:SUPERSECRET@cache:6379/notadb"},
		{StoreSpec{Name: "cr-redis2", Kind: KindKV}, "redis://user:SUPERSECRET@cache:6379/0?bogus=1"},
	}
	for _, c := range cases {
		_, err := Open(t.Context(), cfgWith(env{EnvName(c.spec.Name): c.dsn}, []StoreSpec{c.spec},
			[]AliasSpec{{Key: "a", Store: c.spec.Name, Path: "a", Access: AccessRead}}))
		if err == nil {
			t.Errorf("%s: %q accepted", c.spec.Name, c.dsn)
			continue
		}
		if strings.Contains(err.Error(), "SUPERSECRET") {
			t.Errorf("%s: the refusal repeats the credential: %v", c.spec.Name, err)
		}
		if !strings.Contains(err.Error(), EnvName(c.spec.Name)) {
			t.Errorf("%s: the refusal does not name the variable: %v", c.spec.Name, err)
		}
	}
	// The rule itself, over a driver error that quotes the value whole and
	// its password alone; the driver's error stays reachable.
	inner := errors.New(`parse "redis://u:p%40ss@h:1/0": bad; password p%40ss`)
	err := storeErr("s", "V", "redis://u:p%40ss@h:1/0", inner)
	if strings.Contains(err.Error(), "p%40ss") || strings.Contains(err.Error(), "p@ss") {
		t.Errorf("storeErr kept the password: %v", err)
	}
	if !errors.Is(err, inner) || !strings.Contains(err.Error(), `store "s" (V)`) {
		t.Errorf("storeErr = %v; want the store, the variable and the wrapped error", err)
	}
}

// The credentials an object store carries in its query (Azure's key and
// SAS token, a client secret) are redacted like a userinfo password, raw
// and decoded, wherever a driver error repeats them.
func TestStoreErr_RedactsQueryCredentials(t *testing.T) {
	cases := []struct{ dsn, quote string }{
		{"azblob://acct/cont?key=SUPERSECRETKEY", "SUPERSECRETKEY"},
		{"azblob://acct/cont?sas=sv%3D2024%26sig%3DSUPERSECRETSIG", "sv=2024&sig=SUPERSECRETSIG"},
		{"azblob://acct/cont?sas=sv%3D2024%26sig%3DSUPERSECRETSIG", "sv%3D2024%26sig%3DSUPERSECRETSIG"},
		{"azblob://acct/cont?client_secret=SUPERSECRETCS&x=1", "SUPERSECRETCS"},
		{"s3://bucket?access_key=AKIA&secret_key=SUPERSECRETSK", "SUPERSECRETSK"},
	}
	for _, c := range cases {
		inner := fmt.Errorf(`open %q: refused; credential %s rejected`, c.dsn, c.quote)
		err := storeErr("media", "W17_STORE_MEDIA_DSN", c.dsn, inner)
		if strings.Contains(err.Error(), "SUPERSECRET") {
			t.Errorf("%s: the refusal repeats the credential: %v", c.dsn, err)
		}
		if !errors.Is(err, inner) {
			t.Errorf("%s: errors.Is lost the driver's error", c.dsn)
		}
	}
}

// A short secret is not replaced wherever its characters happen to occur:
// the message stays readable, the structured rules (userinfo, keyword=)
// still mask the value itself, and the secret on its own is masked as a
// whole token.
func TestStoreErr_AShortSecretDoesNotGarbleTheMessage(t *testing.T) {
	for _, dsn := range []string{"redis://:e@h:6379", "redis://:6@h:6379", "redis://u:rror@h:6379", "azblob://a/c?key=e"} {
		inner := errors.New("redis DSN: some error here at port 6379; dial " + dsn)
		got := storeErr("cache", "W17_STORE_CACHE_DSN", dsn, inner).Error()
		if !strings.Contains(got, "redis DSN: some error here at port 6379; dial ") {
			t.Errorf("%s: the message was garbled: %s", dsn, got)
		}
		if strings.Contains(got, dsn) {
			t.Errorf("%s: the value was repeated unredacted: %s", dsn, got)
		}
	}
	got := storeErr("cache", "V", "redis://:e@h:6379", errors.New("auth failed: password e (len 1)")).Error()
	if !strings.HasSuffix(got, "auth failed: password xxxxx (len 1)") {
		t.Errorf("a short secret on its own was not masked: %s", got)
	}
}

// A boot whose context is already done fails with the context's error,
// and does not spend the once-per-process warning a later boot that does
// reach the server would need.
func TestOpen_ADoneContextFailsAndKeepsTheWarning(t *testing.T) {
	mr := miniredis.RunT(t)
	cfg := cfgWith(env{"W17_STORE_DONE_CTX_DSN": "redis://" + mr.Addr()}, []StoreSpec{{Name: "done-ctx", Kind: KindKV}},
		[]AliasSpec{{Key: "a", Store: "done-ctx", Path: "a", Access: AccessWrite}})
	l, buf := logBuf()
	cfg.Logger = l
	done, cancel := context.WithCancel(t.Context())
	cancel()
	if r, err := Open(done, cfg); !errors.Is(err, context.Canceled) {
		if r != nil {
			_ = r.Close()
		}
		t.Fatalf("Open(done ctx) = %v; want context.Canceled", err)
	}
	if strings.Contains(buf.String(), "CONFIG GET") {
		t.Errorf("a cancelled boot logged the unread warning:\n%s", buf.String())
	}
	// An object store's driver does not look at the context; Open does.
	obj := cfgWith(env{"W17_STORE_DONE_OBJ_DSN": t.TempDir()}, []StoreSpec{objectStore("done-obj")},
		[]AliasSpec{{Key: "a", Store: "done-obj", Path: "a", Access: AccessWrite}})
	if r, err := Open(done, obj); !errors.Is(err, context.Canceled) || r != nil {
		t.Errorf("Open(done ctx) of an object store = %v, %v; want nil, context.Canceled", r, err)
	}
	r, err := Open(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	_ = r.Close()
	if !strings.Contains(buf.String(), "done-ctx") || !strings.Contains(buf.String(), "CONFIG GET") {
		t.Errorf("the later boot did not warn:\n%s", buf.String())
	}
}

// A cluster whose masters were asked under a done context does not log
// them as silent: the check returns the context's error.
func TestCheckMasters_ADoneContextIsNotSilence(t *testing.T) {
	done, cancel := context.WithCancel(t.Context())
	cancel()
	l, buf := logBuf()
	each := func(ctx context.Context, fn func(context.Context, string, configGetter) error) error {
		return fn(ctx, "m1:6379", ctxConfig{})
	}
	err := checkMasters(done, StoreSpec{Name: "done-cluster", Kind: KindKV}, "V", each, l)
	if !errors.Is(err, context.Canceled) {
		t.Errorf("checkMasters(done ctx) = %v; want context.Canceled", err)
	}
	if buf.Len() != 0 {
		t.Errorf("logged under a done context:\n%s", buf.String())
	}
}

// ctxConfig answers with its context's error, as a client does.
type ctxConfig struct{}

func (ctxConfig) ConfigGet(ctx context.Context, p string) *redis.MapStringStringCmd {
	cmd := redis.NewMapStringStringCmd(ctx, "config", "get", p)
	cmd.SetErr(ctx.Err())
	return cmd
}
