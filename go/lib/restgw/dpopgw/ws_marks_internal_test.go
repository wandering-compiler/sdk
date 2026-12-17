//go:build !race

package dpopgw

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/wandering-compiler/sdk/go/internal/reqstate"
	"github.com/wandering-compiler/sdk/go/lib/reqmeta"
)

type probeKey struct{}

// The marks an accepted stream request carries live in its per-request
// state, under the wrapper's identity: no header is written, a client's
// header is never read, another wrapper never trusts them, a request
// without the state is never marked — and marking allocates nothing (four
// allocations when the marks were headers: the thumbprint's list and the
// header map's growth).
func TestWSAuth_MarksInTheRequestState(t *testing.T) {
	a := &WSAuth{cfg: WSAuthConfig{}}
	answer := reqmeta.PrincipalFromBytes([]byte("ok"))
	a.cfg.Inner = func(context.Context, *http.Request) (reqmeta.Principal, error) { return answer, nil }
	_, r := reqstate.Of(httptest.NewRequest(http.MethodGet, "/ws", nil))
	ctx := r.Context()
	nHeaders := len(r.Header)
	if _, err := a.innerThenMark(ctx, r, "jkt-1"); err != nil {
		t.Fatal(err)
	}
	if th, ok := a.Thumbprint(r); !ok || th != "jkt-1" {
		t.Fatalf("Thumbprint = %q, %v", th, ok)
	}
	if len(r.Header) != nHeaders {
		t.Fatalf("marking wrote headers: %v", r.Header)
	}
	// A clone with a context derived from the request's (a stream's
	// re-auth probe) reads the same marks.
	probe := r.Clone(context.WithoutCancel(ctx))
	if th, ok := a.Thumbprint(probe.WithContext(context.WithValue(probe.Context(), probeKey{}, 1))); !ok || th != "jkt-1" {
		t.Fatalf("probe Thumbprint = %q, %v", th, ok)
	}
	// Another wrapper does not trust this one's mark.
	other := &WSAuth{cfg: a.cfg}
	if _, ok := other.mark(r); ok {
		t.Fatal("another wrapper trusted the mark")
	}
	// An unbound acceptance is a mark without a device.
	_, r2 := reqstate.Of(httptest.NewRequest(http.MethodGet, "/ws", nil))
	if _, err := a.innerThenMark(ctx, r2, ""); err != nil {
		t.Fatal(err)
	}
	if _, ok := a.mark(r2); !ok {
		t.Fatal("the unbound acceptance left no mark")
	}
	if _, ok := a.Thumbprint(r2); ok {
		t.Fatal("an unbound acceptance reported a device")
	}
	// No state, no mark — and a client's headers are no mark either.
	bare := httptest.NewRequest(http.MethodGet, "/ws", nil)
	bare.Header.Set(thumbprintHeader, "jkt-forged")
	bare.Header.Set(promotedHeader, "guess")
	if _, err := a.innerThenMark(ctx, bare, "jkt-1"); err != nil {
		t.Fatal(err)
	}
	if _, ok := a.mark(bare); ok {
		t.Fatal("a request without the state was marked")
	}
	got := testing.AllocsPerRun(500, func() {
		_, _ = a.innerThenMark(ctx, r, "jkt-1")
	})
	if got != 0 {
		t.Fatalf("marks: %v allocs, want 0", got)
	}
}
