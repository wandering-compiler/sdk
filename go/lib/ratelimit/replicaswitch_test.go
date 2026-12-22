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

func TestLimiter_NoSwitchWithoutTheVariable(t *testing.T) {
	t.Setenv(replicaswitch.EnvVar, "")
	replicaswitch.Reload()
	if replicaswitch.Enabled() {
		t.Fatal("the switch is on without its variable")
	}
}
