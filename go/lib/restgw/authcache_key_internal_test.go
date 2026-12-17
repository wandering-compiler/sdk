package restgw

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"fmt"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/wandering-compiler/sdk/go/lib/reqmeta"
)

// The auth cache's key used to be one string: the base64 of the credential
// headers' SHA-256, behind a length-prefixed namespace, client address and
// host. It is a struct now (authCacheKey). These tests hold the two to the
// same answers: two requests share a cache entry under the struct exactly
// when they shared one under the string.

// stringKeyHashHeadersExcept is hashHeadersExcept as it was, with the
// string it answered.
func stringKeyHashHeadersExcept(h http.Header, keyHeaders map[string]struct{}, sortedNames []string, except string) (string, bool) {
	for name := range h {
		canon := http.CanonicalHeaderKey(name)
		if except != "" && canon == except {
			continue
		}
		if _, ok := keyHeaders[canon]; ok {
			continue
		}
		if _, ok := authCacheKnownNonCredHeaders[canon]; ok {
			continue
		}
		return "", false
	}
	hasher := sha256.New()
	any := false
	for _, k := range sortedNames {
		vals := h.Values(k)
		if len(vals) == 0 {
			continue
		}
		any = true
		_, _ = hasher.Write([]byte(k))
		_, _ = hasher.Write([]byte{0})
		for i, v := range vals {
			if i > 0 {
				_, _ = hasher.Write([]byte{0})
			}
			_, _ = hasher.Write([]byte(v))
		}
		_, _ = hasher.Write([]byte{0, 0})
	}
	if !any {
		return "", false
	}
	return base64.RawStdEncoding.EncodeToString(hasher.Sum(nil)), true
}

// stringKey is the whole string key as CachedAuthFuncWithDecision built it
// (namespace "" is CachedAuthFuncWithKeyHeaders' and AuthLookupCache's).
func stringKey(r *http.Request, keyHeaders map[string]struct{}, sorted []string, except, namespace string) (string, bool) {
	key, ok := stringKeyHashHeadersExcept(r.Header, keyHeaders, sorted, except)
	if !ok {
		return "", false
	}
	if namespace != "" {
		key = strconv.Itoa(len(namespace)) + ":" + namespace + ":" + key
	}
	if addr := ClientAddrFrom(r.Context()); addr != "" {
		key = "@" + strconv.Itoa(len(addr)) + ":" + addr + ":" + key
	}
	if host := RequestHostFrom(r.Context()); host != "" {
		key = "#" + strconv.Itoa(len(host)) + ":" + host + ":" + key
	}
	return key, true
}

// structKey is the key the cache builds now.
func structKey(r *http.Request, keyHeaders map[string]struct{}, sorted []string, except, namespace, subject string) (authCacheKey, bool) {
	sum, ok := hashHeadersExcept(r.Header, keyHeaders, sorted, except)
	if !ok {
		return authCacheKey{}, false
	}
	return addrKeyed(r, authCacheKey{namespace: namespace, subject: subject, sum: sum}), true
}

// keyCase is one request and what keys it apart: the string key's namespace
// and the struct key's namespace and subject for the same decision.
type keyCase struct {
	r                 *http.Request
	except            string
	oldNS             string
	newNS, newSubject string
	describe          string
}

// Pools the random requests draw from: few enough values that keys collide
// often, and the values the string key's prefixes had to keep apart — ':'
// inside an address, a namespace or a host, digits and '@' / '#' that look
// like a prefix, an IPv4 address and its IPv4-mapped form, zones.
var (
	keyPoolValues  = []string{"a", "b", "Bearer t1", "DPoP t1", "a\x00b", "", "1:a", "@3:x:", "#1:y"}
	keyPoolHeaders = []string{"Authorization", "Cookie", "X-Api-Key", CredentialHeader, "X-Session-Token", "Accept", "User-Agent", "Dpop", "X-Custom", "authorization"}
	keyPoolRemote  = []string{"203.0.113.7:1", "203.0.113.70:1", "[::ffff:203.0.113.7]:1", "[2001:db8::1]:1", "[2001:db8::1:0]:1", "[fe80::1%eth0]:1", "[fe80::1%eth1]:1", "10.0.0.1:1", "not-an-address", "[::1]:1"}
	keyPoolXFF     = []string{"", "198.51.100.1", "2001:db8::1", "::ffff:198.51.100.1", "garbage"}
	keyPoolHost    = []string{"", "gw.example", "gw.example:8443", "GW.example.", "[::1]:80", "a:b", "x@y", "3:z", "#1:q"}
	keyPoolNS      = []string{"", "dpop", "dpop:k1", "k1", "1:k1", "dpop:", ":", "7:dpop:k1"}
	keyPoolThumb   = []string{"k1", "k2", "k1:", ":k1", "1:k1", "dpop:k1"}
	keyPoolCtxAddr = []string{"", "203.0.113.7", "2001:db8::1", "2001:DB8::1", "2001:db8:0::1", "::ffff:203.0.113.7", "fe80::1%eth0", "invalid IP", "a:b"}
)

func pick[T any](rng *rand.Rand, s []T) T { return s[rng.IntN(len(s))] }

// randomKeyCase draws one request. dpopMode draws the decisions dpopgw
// makes (none, or the verified key under "dpop"); otherwise a decision is
// any namespace, as a caller of CachedAuthFuncWithDecision may give one.
func randomKeyCase(t *testing.T, rng *rand.Rand, dpopMode bool) keyCase {
	t.Helper()
	r := httptest.NewRequest(http.MethodGet, "http://gw.example/x", nil)
	r.Header = http.Header{}
	for n := rng.IntN(5); n > 0; n-- {
		name := pick(rng, keyPoolHeaders)
		for m := 1 + rng.IntN(2); m > 0; m-- {
			r.Header[name] = append(r.Header[name], pick(rng, keyPoolValues))
		}
	}
	r.RemoteAddr = pick(rng, keyPoolRemote)
	if xff := pick(rng, keyPoolXFF); xff != "" {
		r.Header.Set("X-Forwarded-For", xff)
	}
	r.Host = pick(rng, keyPoolHost)
	if rng.IntN(4) == 0 {
		r.Header.Set("X-Forwarded-Host", pick(rng, keyPoolHost))
	}
	trusted := []netip.Prefix{netip.MustParsePrefix("10.0.0.0/8")}
	// Mostly the state's address; sometimes a second ClientAddrMiddleware
	// (its text as a context value), or a text put there by hand.
	switch rng.IntN(6) {
	case 0:
		r = throughClientAddr(throughClientAddr(r, nil), trusted)
	case 1:
		r = throughClientAddr(r, trusted)
		r = r.WithContext(context.WithValue(r.Context(), clientAddrCtxKey{}, pick(rng, keyPoolCtxAddr)))
	case 2:
		// No ClientAddrMiddleware at all: no address, no host.
	default:
		r = throughClientAddr(r, trusted)
	}
	c := keyCase{r: r}
	if rng.IntN(2) == 0 {
		c.except = "Dpop"
	}
	if dpopMode {
		if rng.IntN(3) > 0 {
			thumb := pick(rng, keyPoolThumb)
			c.oldNS, c.newNS, c.newSubject = "dpop:"+thumb, "dpop", thumb
		}
	} else {
		c.oldNS = pick(rng, keyPoolNS)
		c.newNS = c.oldNS
	}
	c.describe = fmt.Sprintf("headers %q remote %q host %q ctx addr %q except %q ns %q/%q/%q",
		r.Header, r.RemoteAddr, r.Host, ClientAddrFrom(r.Context()), c.except, c.oldNS, c.newNS, c.newSubject)
	return c
}

func throughClientAddr(r *http.Request, trusted []netip.Prefix) *http.Request {
	var out *http.Request
	ClientAddrMiddleware(trusted)(http.HandlerFunc(func(_ http.ResponseWriter, in *http.Request) {
		out = in
	})).ServeHTTP(httptest.NewRecorder(), r)
	return out
}

// TestAuthCacheKey_StructMatchesString runs the same random requests through
// a string-keyed store and the cache itself: cacheable or not, hit or miss,
// and which earlier request's entry a hit answers — the same for every
// request, so no two requests collide that did not, and none are kept apart
// that shared an entry.
func TestAuthCacheKey_StructMatchesString(t *testing.T) {
	keyHeaders := canonicalHeaderSet(defaultAuthCacheKeyHeaders, []string{"X-Session-Token"})
	sorted := sortedSetKeys(keyHeaders)
	for _, dpopMode := range []bool{false, true} {
		for seed := uint64(1); seed <= 8; seed++ {
			rng := rand.New(rand.NewPCG(seed, 0x10a))
			oldStore := map[string]string{}
			c := &authCache{ttl: time.Hour}
			hits := 0
			for i := 0; i < 4000; i++ {
				kc := randomKeyCase(t, rng, dpopMode)
				oldKey, ok := stringKey(kc.r, keyHeaders, sorted, kc.except, kc.oldNS)
				newKey, okNew := structKey(kc.r, keyHeaders, sorted, kc.except, kc.newNS, kc.newSubject)
				if ok != okNew {
					t.Fatalf("dpop %v seed %d #%d: cacheable %v under the string key, %v under the struct: %s", dpopMode, seed, i, ok, okNew, kc.describe)
				}
				if !ok {
					continue
				}
				want, oldHit := oldStore[oldKey]
				got, newHit := c.get(newKey)
				if oldHit != newHit || got.Raw() != want {
					t.Fatalf("dpop %v seed %d #%d: string key hit %v (%q), struct key hit %v (%q): %s", dpopMode, seed, i, oldHit, want, newHit, got.Raw(), kc.describe)
				}
				if oldHit {
					hits++
					continue
				}
				oldStore[oldKey] = strconv.Itoa(i)
				c.put(newKey, reqmeta.PrincipalFromBytes([]byte(strconv.Itoa(i))))
			}
			if hits == 0 || len(oldStore) < 100 {
				t.Fatalf("dpop %v seed %d: %d hits over %d entries — the pools no longer exercise sharing", dpopMode, seed, hits, len(oldStore))
			}
		}
	}
}

// The requests the string key's length prefixes kept apart stay apart, and
// the ones it joined stay joined, by name.
func TestAuthCacheKey_PrefixCases(t *testing.T) {
	keyHeaders := canonicalHeaderSet(defaultAuthCacheKeyHeaders, nil)
	sorted := sortedSetKeys(keyHeaders)
	req := func(remote, host string, ctxAddr *string) *http.Request {
		r := httptest.NewRequest(http.MethodGet, "http://gw.example/x", nil)
		r.Header = http.Header{"Authorization": {"Bearer t"}}
		r.RemoteAddr, r.Host = remote, host
		r = throughClientAddr(r, nil)
		if ctxAddr != nil {
			r = r.WithContext(context.WithValue(r.Context(), clientAddrCtxKey{}, *ctxAddr))
		}
		return r
	}
	text := func(s string) *string { return &s }
	for _, tc := range []struct {
		name       string
		a, b       *http.Request
		nsA, nsB   string
		subA, subB string
		oldA, oldB string // the string key's namespaces
	}{
		{name: "an IPv6 address vs another host", a: req("[2001:db8::1]:1", "h", nil), b: req("[2001:db8::]:1", "h", nil)},
		{name: "an address with ':' vs its text by hand", a: req("[2001:db8::1]:1", "h", nil), b: req("[2001:db8::1]:1", "h", text("2001:db8::1"))},
		{name: "a non-canonical address text", a: req("[2001:db8::1]:1", "h", nil), b: req("[2001:db8::1]:1", "h", text("2001:DB8::1"))},
		{name: "a mapped address vs the IPv4 one", a: req("[::ffff:203.0.113.7]:1", "h", nil), b: req("203.0.113.7:1", "h", nil)},
		{name: "the mapped text by hand vs the IPv4 one", a: req("203.0.113.7:1", "h", text("::ffff:203.0.113.7")), b: req("203.0.113.7:1", "h", nil)},
		{name: "zones", a: req("[fe80::1%eth0]:1", "h", nil), b: req("[fe80::1%eth1]:1", "h", nil)},
		{name: "a zone by hand", a: req("[fe80::1]:1", "h", text("fe80::1%eth0")), b: req("[fe80::1]:1", "h", nil)},
		{name: "no address vs an empty text", a: req("not-an-address", "h", nil), b: req("203.0.113.7:1", "h", text(""))},
		{name: "a host with ':' vs a namespace", a: req("203.0.113.7:1", "a:b", nil), b: req("203.0.113.7:1", "a", nil), nsB: "b"},
		{name: "a namespace holding a prefix", nsA: "1:k", nsB: "k", a: req("203.0.113.7:1", "h", nil), b: req("203.0.113.7:1", "h", nil)},
		{name: "namespace and subject vs the joined namespace", a: req("203.0.113.7:1", "h", nil), b: req("203.0.113.7:1", "h", nil), nsA: "dpop", subA: "k", oldA: "dpop:k", nsB: "dpop", subB: "k", oldB: "dpop:k"},
		{name: "subjects with ':'", a: req("203.0.113.7:1", "h", nil), b: req("203.0.113.7:1", "h", nil), nsA: "dpop", subA: "k:", oldA: "dpop:k:", nsB: "dpop", subB: ":k", oldB: "dpop::k"},
		{name: "a subject vs none", a: req("203.0.113.7:1", "h", nil), b: req("203.0.113.7:1", "h", nil), nsA: "dpop", subA: "k", oldA: "dpop:k"},
		{name: "the same request", a: req("203.0.113.7:1", "GW.example.:443", nil), b: req("203.0.113.7:9", "gw.example", nil)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			oldA, oldB := tc.oldA, tc.oldB
			if oldA == "" && tc.subA == "" {
				oldA = tc.nsA
			}
			if oldB == "" && tc.subB == "" {
				oldB = tc.nsB
			}
			sa, _ := stringKey(tc.a, keyHeaders, sorted, "", oldA)
			sb, _ := stringKey(tc.b, keyHeaders, sorted, "", oldB)
			ka, _ := structKey(tc.a, keyHeaders, sorted, "", tc.nsA, tc.subA)
			kb, _ := structKey(tc.b, keyHeaders, sorted, "", tc.nsB, tc.subB)
			if (sa == sb) != (ka == kb) {
				t.Errorf("string keys equal %v (%q, %q), struct keys equal %v (%+v, %+v)", sa == sb, sa, sb, ka == kb, ka, kb)
			}
		})
	}
}

// The header sum is the SHA-256 of the bytes the string key hashed, for
// headers past the stack buffer too.
func TestHashHeadersExcept_SameBytes(t *testing.T) {
	keyHeaders := canonicalHeaderSet(defaultAuthCacheKeyHeaders, nil)
	sorted := sortedSetKeys(keyHeaders)
	for _, h := range []http.Header{
		{"Authorization": {"Bearer t"}},
		{"Authorization": {"Bearer t", "Basic u"}, "Cookie": {"a=1", "b=2"}, "Accept": {"*/*"}},
		{"Cookie": {strings.Repeat("c", authKeyBufSize)}},
		{"Authorization": {strings.Repeat("a", authKeyBufSize-len("Authorization")-3)}},
		{"Authorization": {strings.Repeat("a", authKeyBufSize-len("Authorization")-2)}},
	} {
		old, okOld := stringKeyHashHeadersExcept(h, keyHeaders, sorted, "")
		sum, ok := hashHeadersExcept(h, keyHeaders, sorted, "")
		if ok != okOld || base64.RawStdEncoding.EncodeToString(sum[:]) != old {
			t.Errorf("%q: sum %x (%v), want the string key's %q (%v)", h, sum, ok, old, okOld)
		}
	}
}

// Building a key allocates nothing for headers within the stack buffer, and
// a cache hit nothing at all: the principal it hands out is immutable, so it
// is the cached value itself.
func TestAuthCacheKey_Allocs(t *testing.T) {
	if raceEnabled {
		t.Skip("the race detector's instrumentation allocates")
	}
	keyHeaders := canonicalHeaderSet(defaultAuthCacheKeyHeaders, nil)
	sorted := sortedSetKeys(keyHeaders)
	r := httptest.NewRequest(http.MethodGet, "http://gw.example/x", nil)
	r.RemoteAddr = "[2001:db8::1]:41000"
	r.Header = http.Header{
		"Authorization": {"Bearer eyJhbGciOiJFUzI1NiJ9." + strings.Repeat("p", 200) + ".sig"},
		"Cookie":        {"a=1", "b=2"},
		"Dpop":          {"proof"},
		"Accept":        {"application/json"},
		"User-Agent":    {"allocs/1"},
	}
	r = throughClientAddr(r, nil)
	plainBearer := httptest.NewRequest(http.MethodGet, "http://gw.example/x", nil)
	plainBearer.Header.Set("Authorization", "BEARER t")
	pin := func(what string, want float64, f func()) {
		t.Helper()
		if got := testing.AllocsPerRun(500, f); got != want {
			t.Errorf("%s: %v allocations, want %v", what, got, want)
		}
	}
	pin("hashHeadersExcept", 0, func() {
		if _, ok := hashHeadersExcept(r.Header, keyHeaders, sorted, "Dpop"); !ok {
			t.Fatal("not cacheable")
		}
	})
	pin("AuthSchemeIs and ClassifyAuthScheme", 0, func() {
		if !AuthSchemeIs("DPoP", "dpop") || AuthSchemeIs("BEARER", "basic") || ClassifyAuthScheme(plainBearer) != AuthSchemeBearer {
			t.Fatal("wrong answer")
		}
	})
	pin("addrKeyed", 0, func() { _ = addrKeyed(r, authCacheKey{namespace: "dpop", subject: "k"}) })
	big := http.Header{"Cookie": {strings.Repeat("c", 2*authKeyBufSize)}}
	pin("hashHeadersExcept past the stack buffer", 1, func() {
		if _, ok := hashHeadersExcept(big, keyHeaders, sorted, ""); !ok {
			t.Fatal("not cacheable")
		}
	})

	answer := reqmeta.PrincipalFromBytes([]byte("principal"))
	inner := func(context.Context, *http.Request) (reqmeta.Principal, error) { return answer, nil }
	plain := CachedAuthFuncWithKeyHeaders(inner, time.Hour, nil)
	decided := CachedAuthFuncWithDecision(inner, time.Hour, nil, func(context.Context, *http.Request) AuthCacheDecision {
		return AuthCacheDecision{Namespace: "dpop", Subject: "k", IgnoreHeader: "Dpop"}
	})
	ctx := r.Context()
	plainReq := r.Clone(ctx)
	delete(plainReq.Header, "Dpop")
	for name, fn := range map[string]func() (reqmeta.Principal, error){
		"CachedAuthFuncWithKeyHeaders hit": func() (reqmeta.Principal, error) { return plain(ctx, plainReq) },
		"CachedAuthFuncWithDecision hit":   func() (reqmeta.Principal, error) { return decided(ctx, r) },
	} {
		if _, err := fn(); err != nil {
			t.Fatal(err)
		}
		// The hit hands out the cached principal itself: an immutable value,
		// no copy (it was one allocation, the clone, while the cache held
		// a []byte).
		pin(name, 0, func() {
			if _, err := fn(); err != nil {
				t.Fatal(err)
			}
		})
	}
}
