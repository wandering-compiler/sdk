package restgw

import (
	"bufio"
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/wandering-compiler/sdk/go/lib/ratelimit"
	"github.com/wandering-compiler/sdk/go/lib/reqmeta"
)

// principalStreamServer serves an authenticated SSE stream at /sse the way a
// generated handler does: the caller is the user the X-Test-User header
// names (the auth method's answer), its per-principal budget is charged
// (AdmitPrincipal), then its open streams are capped (AdmitPrincipalStream).
func principalStreamServer(t *testing.T, l *ratelimit.Limiter) string {
	t.Helper()
	mux := http.NewServeMux()
	mux.HandleFunc("/sse", func(w http.ResponseWriter, r *http.Request) {
		p := reqmeta.PrincipalFromBytes(authResp(r.Header.Get("X-Test-User")))
		if !AdmitPrincipal(l, w, r, p, 1) {
			return
		}
		if !AdmitPrincipalStream(l, w, r, p) {
			return
		}
		flusher, _ := WriteSSEHeaders(w)
		_, _ = w.Write([]byte(": open\n\n"))
		flusher.Flush()
		<-r.Context().Done()
	})
	return serveMux(t, mux)
}

// A signed-in client cannot hold more streams open than the cap, by default
// (the per-principal rate off, nothing stated): the pentest's W17-ABUSE-03
// held 64 authenticated SSE streams open on a gateway whose anonymous
// streams were capped. The next is refused 429, a closed one frees its slot.
func TestAdmitPrincipalStream_CapsASignedInClient(t *testing.T) {
	t.Setenv("PSC_PRINCIPAL_RATELIMIT_MAX_STREAMS", "3")
	base := principalStreamServer(t, ratelimit.NewPrincipal("PSC", "REST", 0, 0))
	var closes []func()
	for i := range 3 {
		status, closeFn := openSSEAs(t, base, "u-1")
		if status != http.StatusOK {
			t.Fatalf("stream %d: %d, want 200", i, status)
		}
		closes = append(closes, closeFn)
	}
	if status, closeFn := openSSEAs(t, base, "u-1"); status != http.StatusTooManyRequests {
		closeFn()
		t.Fatalf("stream 4 of one principal: %d, want 429", status)
	}
	// Another account from the same address (an office) has a cap of its own;
	// the address's, over all of them, is ratelimit's to test.
	status, closeOther := openSSEAs(t, base, "u-2")
	if status != http.StatusOK {
		t.Fatalf("a second account on the same address: %d, want 200", status)
	}
	closeOther()
	closes[0]()
	waitStreamsReleased(t, func() bool {
		status, closeFn := openSSEAs(t, base, "u-1")
		defer closeFn()
		return status == http.StatusOK
	})
	for _, c := range closes[1:] {
		c()
	}
}

// The default cap is the anonymous one.
func TestAdmitPrincipalStream_DefaultCap(t *testing.T) {
	base := principalStreamServer(t, ratelimit.NewPrincipal("PSD", "REST", 0, 0))
	var closes []func()
	defer func() {
		for _, c := range closes {
			c()
		}
	}()
	for i := range ratelimit.DefaultMaxStreams {
		status, closeFn := openSSEAs(t, base, "u-1")
		closes = append(closes, closeFn)
		if status != http.StatusOK {
			t.Fatalf("stream %d: %d, want 200", i, status)
		}
	}
	status, closeFn := openSSEAs(t, base, "u-1")
	closes = append(closes, closeFn)
	if status != http.StatusTooManyRequests {
		t.Fatalf("stream %d: %d, want 429 (the default cap %d)", ratelimit.DefaultMaxStreams+1, status, ratelimit.DefaultMaxStreams)
	}
}

func serveMux(t *testing.T, mux *http.ServeMux) string {
	t.Helper()
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv.URL
}

// openSSEAs opens a stream as user and returns its status and a close func.
func openSSEAs(t *testing.T, base, user string) (int, func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, base+"/sse", nil)
	req.Header.Set("X-Test-User", user)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	if resp.StatusCode == http.StatusOK {
		_, _ = bufio.NewReader(resp.Body).ReadString('\n')
	}
	closeIt := func() { cancel(); _ = resp.Body.Close() }
	t.Cleanup(closeIt)
	return resp.StatusCode, closeIt
}

// waitStreamsReleased retries ok until it holds: a closed stream stops
// counting once its handler has returned.
func waitStreamsReleased(t *testing.T, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !ok() {
		if time.Now().After(deadline) {
			t.Fatal("a closed stream's slot was never freed")
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// A nil limiter admits every stream.
func TestAdmitPrincipalStream_NilAdmits(t *testing.T) {
	if !AdmitPrincipalStream(nil, nil, nil, reqmeta.PrincipalFromBytes(authResp("u"))) {
		t.Fatal("nil limiter refused")
	}
}
