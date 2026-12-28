package geoip

import (
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"sync/atomic"
	"testing"

	"github.com/wandering-compiler/sdk/go/lib/replicaswitch"
)

// switchServer is the replica's switch endpoint on localhost (a one-label
// host, the shape replicaswitch accepts), with geo down while down is set.
func switchServer(t *testing.T, down *atomic.Bool) {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/deps/"+replicaswitch.Geo && down.Load() {
			_, _ = w.Write([]byte("down"))
			return
		}
		_, _ = w.Write([]byte("up"))
	}))
	_, port, _ := net.SplitHostPort(srv.Listener.Addr().String())
	t.Setenv(replicaswitch.EnvVar, "http://localhost:"+port+"/deps")
	replicaswitch.Reload()
	t.Cleanup(func() {
		srv.Close()
		t.Setenv(replicaswitch.EnvVar, "")
		replicaswitch.Reload()
	})
}

// The replica's switch takes the loaded database down to what its outage
// is: unavailable, decided by the policy's refuse_unavailable — and nothing
// else changes: up again, the database answers as before.
func TestPolicy_ReplicaSwitchTakesTheDatabaseDown(t *testing.T) {
	d := loadedDB(t)
	var down atomic.Bool
	switchServer(t, &down)
	lax := MustPolicy([]string{"CZ"}, nil, false, false)
	strict := MustPolicy([]string{"CZ"}, nil, false, true)
	ip := netip.MustParseAddr("203.0.113.9")
	if v := strict.Check(d, ip); !v.Allowed || v.Reason != "allowed" {
		t.Fatalf("up: %+v", v)
	}
	down.Store(true)
	if v := strict.Check(d, ip); v.Allowed || v.Reason != "unavailable" {
		t.Errorf("down, refuse_unavailable: %+v", v)
	}
	if v := lax.Check(d, ip); !v.Allowed || v.Reason != "unavailable" {
		t.Errorf("down, admits by declaration: %+v", v)
	}
	// A private caller stays admitted: the switch adds no refusal of its own.
	if v := strict.Check(d, netip.MustParseAddr("10.0.0.1")); !v.Allowed {
		t.Errorf("private caller refused: %+v", v)
	}
	down.Store(false)
	if v := strict.Check(d, netip.MustParseAddr("198.51.100.1")); v.Allowed || v.Reason != "country" {
		t.Errorf("up again: %+v", v)
	}
}
