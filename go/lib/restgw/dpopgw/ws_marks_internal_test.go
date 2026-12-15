//go:build !race

package dpopgw

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
)

// The marks an accepted stream request carries: the thumbprint's list is
// the request's own, the marker's the wrapper's one shared list — assigned
// under the canonical keys, read back through the headers, never written
// into by a later Add.
func TestWSAuth_MarksAllocsAndSharedMarker(t *testing.T) {
	a := &WSAuth{cfg: WSAuthConfig{}, marker: "m-1"}
	a.markerVals = []string{a.marker}[:1:1]
	answer := []byte("ok")
	a.cfg.Inner = func(context.Context, *http.Request) ([]byte, error) { return answer, nil }
	r := httptest.NewRequest(http.MethodGet, "/ws", nil)
	ctx := context.Background()
	if _, err := a.innerThenMark(ctx, r, "jkt-1"); err != nil {
		t.Fatal(err)
	}
	if th, ok := a.Thumbprint(r); !ok || th != "jkt-1" {
		t.Fatalf("Thumbprint = %q, %v", th, ok)
	}
	if !a.promoted(r) {
		t.Fatal("not promoted")
	}
	// An Add to the marker's header copies: the shared list is untouched.
	r.Header.Add(promotedHeader, "client")
	if len(a.markerVals) != 1 || a.markerVals[0] != "m-1" {
		t.Fatalf("the shared marker list was written: %q", a.markerVals)
	}
	r2 := httptest.NewRequest(http.MethodGet, "/ws", nil)
	if _, err := a.innerThenMark(ctx, r2, "jkt-2"); err != nil || !a.promoted(r2) {
		t.Fatal("the second request is not promoted")
	}
	// Two Header.Set lists before; the thumbprint's alone now.
	got := testing.AllocsPerRun(500, func() {
		delete(r.Header, thumbprintHeader)
		delete(r.Header, promotedHeader)
		_, _ = a.innerThenMark(ctx, r, "jkt-1")
	})
	if got != 1 {
		t.Fatalf("marks: %v allocs, want 1", got)
	}
}
