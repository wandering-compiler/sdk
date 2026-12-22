package replicaswitch

import (
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
)

func TestParse_OnlyTheReplicaShape(t *testing.T) {
	if got, err := parse("http://w17-standins:8084/deps/"); err != nil || got != "http://w17-standins:8084/deps" {
		t.Fatalf("parse = %q, %v", got, err)
	}
	for _, bad := range []string{
		"https://w17-standins:8084/deps",       // not the replica's plain http
		"http://switch.example.com/deps",       // a name beyond the replica's network
		"http://203.0.113.7:8084/deps",         // an address
		"http://[::1]:8084/deps",               // an address
		"http://u:p@w17-standins:8084/deps",    // credentials
		"http://w17-standins:8084/deps?x=1",    // a query
		"ftp://w17-standins/deps",
	} {
		if _, err := parse(bad); err == nil {
			t.Errorf("%q was accepted", bad)
		}
	}
}

func reset(base string) {
	state.once = sync.Once{}
	state.once.Do(func() {})
	state.base = base
	state.client = http.DefaultClient
}

func TestDown_FollowsTheSwitch(t *testing.T) {
	downs := map[string]bool{"geo": true}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if downs[r.URL.Path[len("/deps/"):]] {
			_, _ = w.Write([]byte("down\n"))
			return
		}
		_, _ = w.Write([]byte("up\n"))
	}))
	defer srv.Close()
	reset(srv.URL + "/deps")
	t.Cleanup(func() { reset("") })
	if !Enabled() || !Down(Geo) || Down(RateLimit) {
		t.Fatalf("enabled %v geo %v ratelimit %v", Enabled(), Down(Geo), Down(RateLimit))
	}
	srv.Close()
	// A switch that cannot be read leaves the guard up.
	if Down(Geo) {
		t.Error("an unreachable switch put a guard down")
	}
}

func TestDown_OffWithoutTheVariable(t *testing.T) {
	reset("")
	t.Setenv(EnvVar, "")
	if Enabled() || Down(Geo) {
		t.Fatal("the switch is on without its variable")
	}
}
