package dpope2e_test

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wandering-compiler/sdk/go/lib/dpop"
	"github.com/wandering-compiler/sdk/go/lib/restgw/dpopgw"
	"github.com/wandering-compiler/sdk/go/tooling/e2e/dpope2e"
	"github.com/wandering-compiler/sdk/go/tooling/e2e/runner"
)

// The gateway's gate (lib/restgw/dpopgw) sends DPoP-Nonce on a verified
// response only when the proof's nonce is not the current one. The stress
// engine's signer (Signer.Do) keeps the nonce it holds when a response carries
// none, so a run of requests across nonce-bucket rotations is challenged only
// for its first proof, and learns each new nonce from the first response of
// its bucket.
func TestDo_NonceSentOnlyOnChange_AcrossRotations(t *testing.T) {
	const bucket = time.Minute
	var now atomic.Int64
	now.Store(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC).UnixNano())
	nonces, err := dpop.NewHMACNonces([]byte(strings.Repeat("n", 32)),
		dpop.WithNonceBucket(bucket), dpop.WithNonceClock(func() time.Time { return time.Unix(0, now.Load()) }))
	if err != nil {
		t.Fatal(err)
	}

	var (
		mu       sync.Mutex
		bound    = map[string]string{} // token → thumbprint
		statuses []int
		sent     []string // the DPoP-Nonce of every answer, "" for none
		handler  http.Handler
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, r)
		mu.Lock()
		statuses = append(statuses, rec.Code)
		sent = append(sent, rec.Header().Get(dpop.HeaderNonce))
		mu.Unlock()
		for k, v := range rec.Header() {
			w.Header()[k] = v
		}
		w.WriteHeader(rec.Code)
	}))
	defer srv.Close()
	v, err := dpop.NewVerifier(dpop.Config{Origin: srv.URL, Nonces: nonces})
	if err != nil {
		t.Fatal(err)
	}
	gate, err := dpopgw.NewGate(v, dpopgw.WithBinding(func(_ context.Context, token string) (string, error) {
		mu.Lock()
		defer mu.Unlock()
		return bound[token], nil
	}))
	if err != nil {
		t.Fatal(err)
	}
	// POST /signin (a mint: an unbound proof) binds tok-1 to the proof's
	// key; any other path answers 200 to a verified bound proof.
	handler = gate.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		vf, ok := dpopgw.FromContext(r.Context())
		if !ok {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if r.URL.Path == "/signin" {
			mu.Lock()
			bound["tok-1"] = vf.Thumbprint
			mu.Unlock()
		}
		w.WriteHeader(http.StatusOK)
	}))

	signer := dpope2e.New()
	dev := runner.NewDevices().DeviceFor("tok-1")
	send := func(method, path string) func(http.Header) (int, http.Header, []byte, error) {
		return func(h http.Header) (int, http.Header, []byte, error) {
			req, err := http.NewRequest(method, srv.URL+path, nil)
			if err != nil {
				return -1, nil, nil, err
			}
			req.Header = h
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				return -1, nil, nil, err
			}
			body, _ := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			return resp.StatusCode, resp.Header, body, nil
		}
	}
	do := func(step int, method, path, token string, mint bool) {
		t.Helper()
		status, err := signer.Do(dev, method, srv.URL+path, token, mint, send(method, path))
		if err != nil || status != http.StatusOK {
			t.Fatalf("request %d %s %s: status %d, err %v", step, method, path, status, err)
		}
	}

	do(0, http.MethodPost, "/signin", "", true)
	// Fifteen bound requests a third of a bucket apart: five buckets, four
	// rotations.
	for i := range 15 {
		do(i+1, http.MethodGet, "/me", "tok-1", false)
		now.Add(int64(bucket / 3))
	}

	mu.Lock()
	defer mu.Unlock()
	// The mint's first proof carries no nonce: challenged, then retried.
	if len(statuses) != 17 || statuses[0] != http.StatusUnauthorized || sent[0] == "" {
		t.Fatalf("statuses %v: want the first proof challenged and every request then served", statuses)
	}
	var changes []string
	last := sent[0]
	for i, s := range statuses[1:] {
		if s != http.StatusOK {
			t.Fatalf("answer %d: status %d, want 200 (no challenge after the first)", i+1, s)
		}
		if n := sent[i+1]; n != "" {
			if n == last {
				t.Errorf("answer %d sent the nonce the signer already holds again", i+1)
			}
			last = n
			changes = append(changes, n)
		}
	}
	if len(changes) != 4 {
		t.Errorf("DPoP-Nonce on %d verified answers, want 4: the first of each later bucket", len(changes))
	}
}
