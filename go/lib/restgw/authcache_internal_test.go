package restgw

import (
	"testing"
	"time"

	"github.com/wandering-compiler/sdk/go/lib/reqmeta"
)

// TestAuthCacheGet pins the auth-cache read arms: a missing key misses, a
// live (future-expiry) entry hits, and a stale (past-expiry) entry is
// evicted on read and misses.
func TestAuthCacheGet(t *testing.T) {
	var c authCache
	if _, ok := c.get(testCacheKey("absent")); ok {
		t.Error("missing key must miss")
	}
	c.m.Store(testCacheKey("live"), authEntry{principal: reqmeta.PrincipalFromBytes([]byte("ok")), expiry: time.Now().Add(time.Hour)})
	if v, ok := c.get(testCacheKey("live")); !ok || v.Raw() != "ok" {
		t.Errorf("live entry = (%q,%v), want (ok,true)", v.Raw(), ok)
	}
	c.m.Store(testCacheKey("stale"), authEntry{principal: reqmeta.PrincipalFromBytes([]byte("old")), expiry: time.Now().Add(-time.Hour)})
	if _, ok := c.get(testCacheKey("stale")); ok {
		t.Error("stale entry must miss (and be evicted)")
	}
	if _, present := c.m.Load(testCacheKey("stale")); present {
		t.Error("stale entry must be deleted from the map on read")
	}
}

// testCacheKey is a cache key told apart from every other by name alone.
func testCacheKey(name string) authCacheKey {
	return authCacheKey{namespace: name}
}
