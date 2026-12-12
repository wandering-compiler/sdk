package dpopclient_test

import (
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wandering-compiler/sdk/go/lib/dpop"
	"github.com/wandering-compiler/sdk/go/lib/dpop/dpopclient"
)

// A client that keeps calling never meets a stale nonce, however short the
// bucket: every successful response carries the current nonce (DPoP-Nonce,
// as the generated gateway sends it) and the transport adopts it. Only a
// client idle for longer than the nonce lifetime (two buckets) pays one
// use_dpop_nonce refusal, retried once. Here the bucket is 2 minutes, the
// generated 0.3 gateway's default.
func TestTransport_ShortBucketCostsOnlyIdleClientsOneRetry(t *testing.T) {
	const bucket = 2 * time.Minute
	var (
		mu  sync.Mutex
		now = time.Date(2026, 12, 12, 10, 0, 0, 0, time.UTC)
	)
	clock := func() time.Time { mu.Lock(); defer mu.Unlock(); return now }
	advance := func(d time.Duration) { mu.Lock(); now = now.Add(d); mu.Unlock() }

	nonces, err := dpop.NewHMACNonces(nonceKey, dpop.WithNonceBucket(bucket), dpop.WithNonceClock(clock))
	if err != nil {
		t.Fatal(err)
	}
	if nonces.Lifetime() != 2*bucket {
		t.Fatalf("lifetime %s, want two buckets", nonces.Lifetime())
	}
	k := mustKey(t)
	var attempts, refusals atomic.Int32
	var v *dpop.Verifier
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		attempts.Add(1)
		tok, _ := dpop.AccessToken(r.Header.Get("Authorization"))
		tp, err := v.Verify(r.Context(), dpop.Request{Method: r.Method, Path: r.URL.EscapedPath(), Proofs: r.Header.Values("DPoP"), AccessToken: tok, Binding: k.Thumbprint()})
		if err != nil {
			refusals.Add(1)
			dpop.SetChallenge(w.Header(), err)
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if n, err := v.Nonce(tp); err == nil {
			w.Header().Set(dpop.HeaderNonce, n)
		}
		_, _ = io.WriteString(w, "ok")
	}))
	defer srv.Close()
	v, err = dpop.NewVerifier(dpop.Config{Origin: srv.URL, Nonces: nonces, Now: clock, ReuseWindow: -1})
	if err != nil {
		t.Fatal(err)
	}
	c := &http.Client{Transport: &dpopclient.Transport{Signer: k, Token: token("tok"), Origins: []string{srv.URL}}}
	call := func(what string, wantAttempts, wantRefusals int32) {
		t.Helper()
		attempts.Store(0)
		refusals.Store(0)
		resp := do(t, c, http.MethodGet, srv.URL+"/things", "")
		readAll(t, resp)
		if resp.StatusCode != http.StatusOK || attempts.Load() != wantAttempts || refusals.Load() != wantRefusals {
			t.Fatalf("%s: status %d after %d attempts (%d refused), want 200 after %d (%d refused)",
				what, resp.StatusCode, attempts.Load(), refusals.Load(), wantAttempts, wantRefusals)
		}
	}

	call("first call, no nonce yet", 2, 1)
	// A call a little under every bucket for ten minutes: each response
	// hands over the current nonce, so none is refused.
	for i := range 6 {
		advance(bucket - 10*time.Second)
		call("steady call "+string(rune('1'+i)), 1, 0)
	}
	// Idle for just under the nonce's shortest life (one full bucket after
	// the one it was issued in): still accepted.
	advance(bucket - time.Second)
	call("after a short idle", 1, 0)
	// Idle for longer than the lifetime: one refusal and one retry.
	advance(2*bucket + time.Second)
	call("after a long idle", 2, 1)
	call("right after", 1, 0)
}
