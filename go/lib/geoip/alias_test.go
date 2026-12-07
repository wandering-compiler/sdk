package geoip

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/wandering-compiler/sdk/go/lib/kvfs"
	"github.com/wandering-compiler/sdk/go/lib/kvfs/memory"
)

type fakeAlias struct {
	d    kvfs.Driver
	path string
	err  error
}

func (a fakeAlias) Objects() (kvfs.Driver, string, error) { return a.d, a.path, a.err }

// With a GeoIP alias the last good database lives on the store, at
// `<path>/<source>.mmdb`, and a new process (a new container) starts from it
// before any download; CACHE_DIR is not used.
func TestAliasCacheIsOnTheStoreUnderTheSourcesKey(t *testing.T) {
	var hits int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits++
		if strings.HasSuffix(r.URL.Path, "dbip-country-lite-2026-10.mmdb.gz") {
			_, _ = w.Write(gz(buildMMDB(testDB)))
			return
		}
		http.NotFound(w, r)
	}))
	defer srv.Close()
	t.Setenv("GA_GEOIP_SOURCE", "dbip")
	dir := t.TempDir()
	t.Setenv("GA_GEOIP_CACHE_DIR", dir)
	store := memory.New()
	_, u, line, err := FromEnvAlias("GA", fakeAlias{d: store, path: "geo"})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(line, "store alias") {
		t.Errorf("start-up line does not say where the cache is: %q", line)
	}
	if u.CacheDir != "" || u.ObjectName != "dbip" {
		t.Fatalf("updater: CacheDir=%q ObjectName=%q; want no directory and the dbip key", u.CacheDir, u.ObjectName)
	}
	u.Source = &DBIP{BaseURL: srv.URL, now: func() time.Time { return time.Date(2026, 11, 1, 3, 0, 0, 0, time.UTC) }}
	ctx := context.Background()
	if err := u.Once(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Stat(ctx, "geo/dbip.mmdb"); err != nil {
		t.Fatalf("database not cached at geo/dbip.mmdb: %v", err)
	}
	if _, err := store.Stat(ctx, "geo/dbip.id"); err != nil {
		t.Fatalf("identity not cached at geo/dbip.id: %v", err)
	}
	u2 := &Updater{DB: &DB{}, Source: u.Source, Objects: store, ObjectPath: "geo", ObjectName: "dbip"}
	u2.loadCache(ctx)
	if c, _ := u2.DB.Country(netip.MustParseAddr("203.0.113.9")); c != "CZ" || !strings.HasSuffix(u2.have, "2026-10.mmdb.gz") {
		t.Errorf("a new process did not start from the store's cache: country=%q have=%q", c, u2.have)
	}
	// Another source on the same alias keeps its own object.
	u3 := &Updater{DB: &DB{}, Source: u.Source, Objects: store, ObjectPath: "geo", ObjectName: "maxmind"}
	u3.loadCache(ctx)
	if u3.DB.Ready() {
		t.Error("a maxmind gateway read the dbip database")
	}
}

func TestFromEnvAliasRefusesAnAliasThatIsNotAnObjectStore(t *testing.T) {
	t.Setenv("GB_GEOIP_SOURCE", "dbip")
	if _, _, _, err := FromEnvAlias("GB", fakeAlias{err: errors.New("on KV store cache, not an object store")}); err == nil {
		t.Fatal("an alias that cannot give objects was accepted")
	}
	if _, _, _, err := FromEnvAlias("GB", nil); err == nil {
		t.Fatal("a nil alias was accepted")
	}
}

// Each source caches under its own name, whichever variable names it.
func TestFromEnvAliasNamesTheCacheBySource(t *testing.T) {
	for src, want := range map[string]string{"": "dbip", "dbip": "dbip", "maxmind": "maxmind", "file:/x.mmdb": "file"} {
		t.Setenv("GC_GEOIP_SOURCE", src)
		t.Setenv("GC_GEOIP_MAXMIND_ACCOUNT_ID", "1")
		t.Setenv("GC_GEOIP_MAXMIND_LICENSE_KEY", "lk")
		_, u, _, err := FromEnvAlias("GC", fakeAlias{d: memory.New(), path: "geo"})
		if err != nil {
			t.Fatalf("%q: %v", src, err)
		}
		if u.ObjectName != want {
			t.Errorf("source %q caches as %q, want %q", src, u.ObjectName, want)
		}
	}
}
