package restgw_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wandering-compiler/sdk/go/lib/reqmeta"
	"github.com/wandering-compiler/sdk/go/lib/restgw"
)

// The decision hook: Bypass never reads nor fills, a Namespace keeps entries
// apart (and apart from un-namespaced ones), IgnoreHeader neither keys nor
// defeats the cache, and the zero decision is CachedAuthFuncWithKeyHeaders.
func TestCachedAuthFuncWithDecision(t *testing.T) {
	var calls atomic.Int32
	inner := func(_ context.Context, r *http.Request) (reqmeta.Principal, error) {
		calls.Add(1)
		return reqmeta.PrincipalFromBytes([]byte("for:" + r.Header.Get("X-Ns"))), nil
	}
	decide := func(_ context.Context, r *http.Request) restgw.AuthCacheDecision {
		return restgw.AuthCacheDecision{
			Bypass:       r.Header.Get("X-Bypass") != "",
			Namespace:    r.Header.Get("X-Ns"),
			IgnoreHeader: "x-volatile",
		}
	}
	cached := restgw.CachedAuthFuncWithDecision(inner, time.Minute, []string{"X-Ns", "X-Bypass"}, decide)
	req := func(ns, volatile string, bypass bool) *http.Request {
		r := httptest.NewRequest(http.MethodGet, "/", nil)
		r.Header.Set("Authorization", "Bearer tok")
		if ns != "" {
			r.Header.Set("X-Ns", ns)
		}
		if volatile != "" {
			r.Header.Set("X-Volatile", volatile)
		}
		if bypass {
			r.Header.Set("X-Bypass", "1")
		}
		return r
	}
	call := func(r *http.Request) string {
		t.Helper()
		data, err := cached(r.Context(), r)
		if err != nil {
			t.Fatal(err)
		}
		return data.Raw()
	}

	call(req("a", "1", false))
	call(req("a", "2", false)) // ignored header: still a hit
	if calls.Load() != 1 {
		t.Fatalf("IgnoreHeader defeated the cache: %d inner calls", calls.Load())
	}
	if got := call(req("b", "1", false)); got != "for:b" {
		t.Errorf("namespace b answered %q", got)
	}
	before := calls.Load()
	call(req("a", "", true))
	call(req("a", "", true))
	if calls.Load() != before+2 {
		t.Error("Bypass was answered from the cache")
	}
	off := restgw.CachedAuthFuncWithDecision(inner, 0, nil, decide)
	before = calls.Load()
	r := req("a", "", false)
	_, _ = off(r.Context(), r)
	_, _ = off(r.Context(), r)
	if calls.Load() != before+2 {
		t.Error("ttl 0 still cached")
	}
	plain := restgw.CachedAuthFuncWithDecision(inner, time.Minute, nil, nil)
	before = calls.Load()
	pr := httptest.NewRequest(http.MethodGet, "/", nil)
	pr.Header.Set("Authorization", "Bearer tok")
	_, _ = plain(pr.Context(), pr)
	_, _ = plain(pr.Context(), pr)
	if calls.Load() != before+1 {
		t.Error("nil decide does not cache like CachedAuthFuncWithKeyHeaders")
	}
}

// WithFreshAuth asks the auth method again past a cached answer, and keeps
// the fresh one for the calls after it.
func TestCachedAuth_WithFreshAuthAsksAgain(t *testing.T) {
	n := 0
	inner := func(context.Context, *http.Request) (reqmeta.Principal, error) {
		n++
		return reqmeta.PrincipalFromBytes([]byte(strconv.Itoa(n))), nil
	}
	for name, cached := range map[string]restgw.AuthFunc{
		"key headers": restgw.CachedAuthFunc(inner, time.Minute),
		"decision":    restgw.CachedAuthFuncWithDecision(inner, time.Minute, nil, func(context.Context, *http.Request) restgw.AuthCacheDecision { return restgw.AuthCacheDecision{} }),
	} {
		n = 0
		r := httptest.NewRequest(http.MethodGet, "/", nil)
		r.Header.Set("Authorization", "Bearer t")
		first, _ := cached(context.Background(), r)
		again, _ := cached(context.Background(), r)
		fresh, _ := cached(restgw.WithFreshAuth(context.Background()), r)
		after, _ := cached(context.Background(), r)
		if first.Raw() != "1" || again.Raw() != "1" || fresh.Raw() != "2" || after.Raw() != "2" {
			t.Errorf("%s: answers %s %s %s %s, want 1 1 2 2", name, first.Raw(), again.Raw(), fresh.Raw(), after.Raw())
		}
	}
}
