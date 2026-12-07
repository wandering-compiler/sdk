package companion

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	storespb "github.com/wandering-compiler/sdk/go/pb/common/stores"
)

// storesSection is a `companion.stores` section: an object store the
// business tier writes one alias of and reads another, and a KV store.
func storesSection() map[string]any {
	return map[string]any{
		"service":        StoresService,
		"project_stores": []any{"media", "cache", "replay"},
		"stores": []any{
			map[string]any{"name": "media", "kind": "OBJECT", "legacy_env": []any{"NOTES_GATEWAY_UPLOAD_MEDIA_ROOT"}},
			map[string]any{"name": "cache", "kind": "KV", "eviction": "ALLOWED"},
		},
		"aliases": []any{
			map[string]any{"key": "invoices", "store": "media", "path": "billing/invoices", "kind": "OBJECT", "writable": true},
			map[string]any{"key": "avatars", "store": "media", "path": "avatars", "kind": "OBJECT"},
			map[string]any{"key": "rates", "store": "cache", "path": "billing:rates", "kind": "KV", "writable": true, "default_ttl_ms": 900000},
		},
		"placements": []any{
			map[string]any{"field": "notes.billing.Invoice.pdf", "alias": "invoices", "bucket_path": "/billing/invoices/pdf", "expected_objects": 1000, "max_per_bucket": 100, "max_size_bytes": 1024},
		},
	}
}

func withStores(stores any) map[string]any {
	c := companionSection()
	c["stores"] = stores
	return c
}

func TestLoadStores(t *testing.T) {
	cfg, err := Load(writeManifestWith(t, 2, withStores(storesSection()), map[string]any{"requires": []any{"companion", "stores"}}))
	if err != nil {
		t.Fatal(err)
	}
	s := cfg.Companion.Stores
	if s == nil || len(s.Aliases) != 3 || s.Aliases[2].DefaultTTLMs != 900000 || len(s.Placements) != 1 {
		t.Fatalf("stores section = %+v", s)
	}
	for name, tc := range map[string]struct {
		edit     func(map[string]any)
		requires []any
		want     string
	}{
		"no feature":          {func(map[string]any) {}, []any{"companion"}, `needs "stores" in requires`},
		"feature, no section": {nil, []any{"stores"}, `requires "stores" but has no companion.stores section`},
		"wrong service":       {func(s map[string]any) { s["service"] = FilesService }, nil, "stores.service"},
		"store kind":          {func(s map[string]any) { s["stores"].([]any)[0].(map[string]any)["kind"] = "BLOB" }, nil, "want OBJECT or KV"},
		"eviction on object":  {func(s map[string]any) { s["stores"].([]any)[0].(map[string]any)["eviction"] = "ALLOWED" }, nil, "eviction is a KV store's setting"},
		"store twice": {func(s map[string]any) {
			s["stores"] = append(s["stores"].([]any), map[string]any{"name": "media", "kind": "OBJECT"})
		}, nil, "media is listed twice"},
		"alias on unknown store": {func(s map[string]any) { s["aliases"].([]any)[0].(map[string]any)["store"] = "nope" }, nil, "not in stores.stores"},
		"alias kind":             {func(s map[string]any) { s["aliases"].([]any)[0].(map[string]any)["kind"] = "KV" }, nil, `has kind "KV"`},
		"ttl on object":          {func(s map[string]any) { s["aliases"].([]any)[0].(map[string]any)["default_ttl_ms"] = 5 }, nil, "default_ttl_ms is a KV alias's setting"},
		"alias without path":     {func(s map[string]any) { delete(s["aliases"].([]any)[1].(map[string]any), "path") }, nil, "key, store and path are required"},
		"placement on a reader":  {func(s map[string]any) { s["placements"].([]any)[0].(map[string]any)["alias"] = "avatars" }, nil, "not an object alias this tier writes"},
		"placement on KV":        {func(s map[string]any) { s["placements"].([]any)[0].(map[string]any)["alias"] = "rates" }, nil, "not an object alias this tier writes"},
		"placement unknown":      {func(s map[string]any) { s["placements"].([]any)[0].(map[string]any)["alias"] = "nope" }, nil, "not in stores.aliases"},
		"placement outside its alias": {func(s map[string]any) { s["placements"].([]any)[0].(map[string]any)["bucket_path"] = "/avatars/pdf" }, nil,
			`stores.placements: notes.billing.Invoice.pdf has bucket_path "avatars/pdf", which is not under its alias invoices's path billing/invoices`},
		"placement beside its alias": {func(s map[string]any) {
			s["placements"].([]any)[0].(map[string]any)["bucket_path"] = "billing/invoices2"
		}, nil,
			"which is not under its alias invoices's path billing/invoices"},
		"placement path broken": {func(s map[string]any) {
			s["placements"].([]any)[0].(map[string]any)["bucket_path"] = "billing/invoices/../x"
		}, nil,
			`stores.placements: notes.billing.Invoice.pdf has bucket_path "billing/invoices/../x":`},
		"placement without path": {func(s map[string]any) { delete(s["placements"].([]any)[0].(map[string]any), "bucket_path") }, nil,
			`stores.placements: notes.billing.Invoice.pdf has bucket_path "":`},
		"reserved store name": {func(s map[string]any) {
			s["stores"] = append(s["stores"].([]any), map[string]any{"name": "w17-dpop", "kind": "KV"})
		}, nil, "stores.stores: w17-dpop is a reserved name: names starting with w17 are the platform's"},
		"reserved store name, any case": {func(s map[string]any) { s["stores"].([]any)[1].(map[string]any)["name"] = "W17cache" }, nil, "W17cache is a reserved name"},
		"reserved alias key": {func(s map[string]any) { s["aliases"].([]any)[2].(map[string]any)["key"] = "W17x" }, nil,
			"stores.aliases: W17x is a reserved key: keys starting with w17 are the platform's"},
	} {
		var comp map[string]any
		if tc.edit == nil {
			comp = companionSection()
		} else {
			sec := storesSection()
			tc.edit(sec)
			comp = withStores(sec)
		}
		req := tc.requires
		if req == nil {
			req = []any{"stores"}
		}
		_, err := Load(writeManifestWith(t, 2, comp, map[string]any{"requires": req}))
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: got %v, want %q", name, err, tc.want)
		}
	}
}

func TestRegisterServesStores(t *testing.T) {
	setRoots(t)
	mr := miniredis.RunT(t)
	media := t.TempDir()
	if err := os.MkdirAll(filepath.Join(media, "avatars"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(media, "avatars", "a.png"), []byte("png"), 0o600); err != nil {
		t.Fatal(err)
	}
	path := writeManifestWith(t, 2, withStores(storesSection()), map[string]any{"requires": []any{"stores"}})
	// The store's DSN comes through lookup (the secret chain); the media
	// store from its 0.2 variable, the legacy fallback.
	s := serveCompanion(t, path, map[string]string{
		"NOTES_GATEWAY_UPLOAD_MEDIA_ROOT": media,
		"W17_STORE_CACHE_DSN":             "redis://" + mr.Addr(),
	})
	c := storespb.NewW17StoresClient(s.cc)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	put, err := c.Put(ctx)
	if err != nil {
		t.Fatal(err)
	}
	_ = put.Send(&storespb.PutRequest{Part: &storespb.PutRequest_Header{Header: &storespb.PutHeader{Alias: "invoices", Target: &storespb.PutHeader_Field{Field: "notes.billing.Invoice.pdf"}}}})
	_ = put.Send(&storespb.PutRequest{Part: &storespb.PutRequest_Chunk{Chunk: []byte("%PDF")}})
	_ = put.Send(&storespb.PutRequest{Part: &storespb.PutRequest_End{End: &storespb.PutEnd{Size: 4}}})
	resp, err := put.CloseAndRecv()
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(resp.GetHandle(), "billing/invoices/pdf/") {
		t.Errorf("handle %q", resp.GetHandle())
	}
	if _, err := os.Stat(filepath.Join(media, filepath.FromSlash(resp.GetHandle()))); err != nil {
		t.Errorf("not on the media store: %v", err)
	}
	if st, err := c.Stat(ctx, &storespb.StatRequest{Alias: "avatars", Handle: "avatars/a.png"}); err != nil || st.GetSize() != 3 {
		t.Errorf("reader Stat = %v, %v", st, err)
	}
	if _, err := c.Delete(ctx, &storespb.DeleteRequest{Alias: "avatars", Handle: "avatars/a.png"}); status.Code(err) != codes.FailedPrecondition {
		t.Errorf("Delete on a reader alias = %v", err)
	}
	if _, err := c.KvSet(ctx, &storespb.KvSetRequest{Alias: "rates", Key: "eur", Value: []byte("1")}); err != nil {
		t.Fatal(err)
	}
	if ttl := mr.TTL("billing:rates:eur"); ttl != 15*time.Minute {
		t.Errorf("default ttl from default_ttl_ms = %s", ttl)
	}
}

func TestRegisterRefusesAnUnconfiguredStore(t *testing.T) {
	cfg, err := Load(writeManifestWith(t, 2, withStores(storesSection()), map[string]any{"requires": []any{"stores"}}))
	if err != nil {
		t.Fatal(err)
	}
	setRoots(t)
	_, err = Register(context.Background(), grpc.NewServer(), cfg, func(string) (string, bool) { return "", false })
	if err == nil || !strings.Contains(err.Error(), "W17_STORE_") || !strings.Contains(err.Error(), "not configured") {
		t.Errorf("an unset store = %v", err)
	}
}

// The dev switch of a DevOptional store is read through lookup, the secret
// chain, like every other variable of the section.
func TestStoresDevIsReadThroughLookup(t *testing.T) {
	t.Setenv("W17_ENV", "")
	s := &StoreSection{}
	if !s.registry(func(k string) (string, bool) { return map[string]string{"W17_ENV": " dev "}[k], k == "W17_ENV" }).Dev {
		t.Error("W17_ENV=dev from lookup was not read")
	}
	t.Setenv("W17_ENV", "dev")
	if s.registry(func(string) (string, bool) { return "", false }).Dev {
		t.Error("W17_ENV was read from the process environment, not from lookup")
	}
}

// A placement whose bucket path IS its alias's path is accepted, as one
// beneath it is.
func TestLoadStores_PlacementAtTheAliasPath(t *testing.T) {
	sec := storesSection()
	sec["placements"].([]any)[0].(map[string]any)["bucket_path"] = " /billing/invoices/ "
	if _, err := Load(writeManifestWith(t, 2, withStores(sec), map[string]any{"requires": []any{"stores"}})); err != nil {
		t.Errorf("a placement at the alias path: %v", err)
	}
}

// A Put by name is capped: W17_STORES_MAX_PUT_BYTES (read through lookup)
// or storagegrpc.DefaultMaxPutBytes; a value that is not a positive byte
// count refuses the boot naming the variable.
func TestRegisterCapsPutByName(t *testing.T) {
	setRoots(t)
	mr := miniredis.RunT(t)
	media := t.TempDir()
	path := writeManifestWith(t, 2, withStores(storesSection()), map[string]any{"requires": []any{"stores"}})
	env := map[string]string{
		"W17_STORE_MEDIA_DSN":      media,
		"W17_STORE_CACHE_DSN":      "redis://" + mr.Addr(),
		"W17_STORES_MAX_PUT_BYTES": "3",
	}
	s := serveCompanion(t, path, env)
	c := storespb.NewW17StoresClient(s.cc)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	put, err := c.Put(ctx)
	if err != nil {
		t.Fatal(err)
	}
	_ = put.Send(&storespb.PutRequest{Part: &storespb.PutRequest_Header{Header: &storespb.PutHeader{Alias: "invoices", Target: &storespb.PutHeader_Name{Name: "x.bin"}}}})
	_ = put.Send(&storespb.PutRequest{Part: &storespb.PutRequest_Chunk{Chunk: []byte("1234")}})
	_ = put.Send(&storespb.PutRequest{Part: &storespb.PutRequest_End{End: &storespb.PutEnd{Size: 4}}})
	if _, err := put.CloseAndRecv(); status.Code(err) != codes.InvalidArgument || !strings.Contains(err.Error(), "larger than") {
		t.Errorf("a name Put past W17_STORES_MAX_PUT_BYTES = %v; want TOO_LARGE", err)
	}

	cfg, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, bad := range []string{"0", "-1", "64MB", "1e6"} {
		env["W17_STORES_MAX_PUT_BYTES"] = bad
		lookup := func(k string) (string, bool) { v, ok := env[k]; return v, ok }
		closer, err := Register(context.Background(), grpc.NewServer(), cfg, lookup)
		if closer != nil {
			_ = closer(context.Background())
		}
		if err == nil || !strings.Contains(err.Error(), "W17_STORES_MAX_PUT_BYTES") {
			t.Errorf("W17_STORES_MAX_PUT_BYTES=%q: %v; want a refusal naming it", bad, err)
		}
	}
}
