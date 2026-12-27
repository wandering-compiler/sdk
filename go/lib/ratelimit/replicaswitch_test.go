package ratelimit

import (
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wandering-compiler/sdk/go/lib/replicaswitch"
)

// The replica's switch taking the limiter's state down loses every bucket
// once (as a restart would); the limiter goes on limiting from fresh ones.
// Without the switch's variable nothing of this runs.
func TestLimiter_ReplicaSwitchLosesTheBucketsOnce(t *testing.T) {
	var down atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/deps/"+replicaswitch.RateLimit && down.Load() {
			_, _ = w.Write([]byte("down"))
			return
		}
		_, _ = w.Write([]byte("up"))
	}))
	defer srv.Close()
	_, port, _ := net.SplitHostPort(srv.Listener.Addr().String())
	t.Setenv(replicaswitch.EnvVar, "http://localhost:"+port+"/deps")
	replicaswitch.Reload()
	t.Cleanup(func() {
		t.Setenv(replicaswitch.EnvVar, "")
		replicaswitch.Reload()
	})

	l := New(Config{PerMinute: 60, Burst: 2})
	frozen := time.Now()
	l.now = func() time.Time { return frozen }
	spend := func() (admitted int) {
		for i := 0; i < 4; i++ {
			if l.allowKey("a") {
				admitted++
			}
		}
		return admitted
	}
	if n := spend(); n != 2 {
		t.Fatalf("up: %d admitted of 4, burst 2", n)
	}
	down.Store(true)
	if n := spend(); n != 2 {
		t.Errorf("down: the state was lost once and the burst limited again — %d admitted of 4", n)
	}
	if n := spend(); n != 0 {
		t.Errorf("still down: the buckets are lost only once, %d admitted", n)
	}
	down.Store(false)
	if n := spend(); n != 0 {
		t.Errorf("up again: %d admitted", n)
	}
}

// Every way of spending a token follows the switch, not Allow alone: a public
// unary method (sign-in) is admitted by ReserveRequest.
func TestLimiter_ReplicaSwitchReachesEveryEntry(t *testing.T) {
	var down atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if down.Load() {
			_, _ = w.Write([]byte("down"))
			return
		}
		_, _ = w.Write([]byte("up"))
	}))
	defer srv.Close()
	_, port, _ := net.SplitHostPort(srv.Listener.Addr().String())
	t.Setenv(replicaswitch.EnvVar, "http://localhost:"+port+"/deps")
	replicaswitch.Reload()
	t.Cleanup(func() {
		t.Setenv(replicaswitch.EnvVar, "")
		replicaswitch.Reload()
	})
	r := httptest.NewRequest(http.MethodPost, "/sign-in", nil)
	for name, spend := range map[string]func(*Limiter) bool{
		"ReserveRequest":         func(l *Limiter) bool { ok, _ := l.ReserveRequest(r); return ok },
		"AllowChargeableRequest": func(l *Limiter) bool { ok, _ := l.AllowChargeableRequest(r); return ok },
		"AllowPrincipal":         func(l *Limiter) bool { ok, _ := l.AllowPrincipal("u", 1); return ok },
	} {
		down.Store(false)
		l := New(Config{PerMinute: 60, Burst: 1})
		frozen := time.Now()
		l.now = func() time.Time { return frozen }
		if !spend(l) || spend(l) {
			t.Fatalf("%s up: want one admitted, then a refusal", name)
		}
		down.Store(true)
		if !spend(l) {
			t.Errorf("%s down: the buckets were not lost", name)
		}
	}
}

func TestLimiter_NoSwitchWithoutTheVariable(t *testing.T) {
	t.Setenv(replicaswitch.EnvVar, "")
	replicaswitch.Reload()
	if replicaswitch.Enabled() {
		t.Fatal("the switch is on without its variable")
	}
}
