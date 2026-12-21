package egress_test

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/wandering-compiler/sdk/go/lib/egress"
)

// A destination that resolves to a loopback (or private) address is refused
// at the dial, unless the caller allows its class; a plain http.Client would
// have fetched it.
func TestGuardedHTTPClient_RefusesInternalAddresses(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("internal")) }))
	defer srv.Close()

	if resp, err := http.Get(srv.URL); err != nil {
		t.Fatalf("control: a plain client could not reach the test server: %v", err)
	} else {
		_ = resp.Body.Close()
	}

	c, err := egress.GuardedHTTPClient(5 * time.Second)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := c.Get(srv.URL)
	if err == nil {
		_ = resp.Body.Close()
		t.Fatal("the guarded client fetched a loopback address")
	}
	if !egress.IsRefusedAddress(err) {
		t.Fatalf("err = %v, want a refused address", err)
	}

	allowed, err := egress.GuardedHTTPClient(5*time.Second, "loopback")
	if err != nil {
		t.Fatal(err)
	}
	resp, err = allowed.Get(srv.URL)
	if err != nil {
		t.Fatalf("loopback allowed, still refused: %v", err)
	}
	_ = resp.Body.Close()
}

// A redirect is the upstream's answer, never a second request.
func TestGuardedHTTPClient_DoesNotFollowRedirects(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/next" {
			t.Error("the redirect was followed")
		}
		http.Redirect(w, r, "/next", http.StatusFound)
	}))
	defer srv.Close()
	c, err := egress.GuardedHTTPClient(5*time.Second, "loopback")
	if err != nil {
		t.Fatal(err)
	}
	resp, err := c.Get(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusFound {
		t.Fatalf("status %d, want the 302 itself", resp.StatusCode)
	}
}

func TestGuardedHTTPClient_RefusesAnUnknownClass(t *testing.T) {
	for _, c := range []string{"public", "multicast", "unspecified", "privat"} {
		if _, err := egress.GuardedHTTPClient(time.Second, c); err == nil {
			t.Errorf("class %q accepted", c)
		}
	}
}
