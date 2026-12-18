package runner

import (
	"encoding/base64"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync"
	"testing"

	"github.com/wandering-compiler/sdk/go/lib/envgate"
)

// resetGate makes the next gateValue read BasicAuthEnv again, and puts the
// default transport back when the test ends.
func resetGate(t *testing.T) {
	t.Helper()
	before := http.DefaultTransport
	gate.once = sync.Once{}
	gate.value, gate.hosts = "", nil
	t.Cleanup(func() {
		http.DefaultTransport = before
		gate.once = sync.Once{}
		gate.value, gate.hosts = "", nil
	})
}

func TestGate_GoesOnlyToTheRunnersHosts(t *testing.T) {
	resetGate(t)
	t.Setenv(BasicAuthEnv, "ops:s3cret")
	saw := map[string]string{}
	var mu sync.Mutex
	handler := func(name string) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			saw[name] = r.Header.Get(envgate.Header) + "|" + r.Header.Get("Authorization")
			mu.Unlock()
		}
	}
	target := httptest.NewServer(handler("target"))
	defer target.Close()
	other := httptest.NewServer(handler("other"))
	defer other.Close()

	NewRESTCaller(target.URL, nil)
	for _, u := range []string{target.URL + "/api", other.URL + "/x"} {
		req, _ := http.NewRequest("GET", u, nil)
		req.Header.Set("Authorization", "Bearer tok")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		if req.Header.Get(envgate.Header) != "" {
			t.Error("the caller's request was changed")
		}
	}
	want := base64.StdEncoding.EncodeToString([]byte("ops:s3cret")) + "|Bearer tok"
	if saw["target"] != want {
		t.Errorf("target saw %q, want %q", saw["target"], want)
	}
	if saw["other"] != "|Bearer tok" {
		t.Errorf("another host saw %q", saw["other"])
	}
	u, _ := url.Parse(target.URL)
	if n, v := GateHeader(u.Host); n != envgate.Header || v == "" {
		t.Errorf("GateHeader: %q %q", n, v)
	}
	if len(gateDialOptions("rpc.example:443")) != 2 {
		t.Error("a gRPC target gets no interceptors")
	}
}

func TestGate_Unset(t *testing.T) {
	resetGate(t)
	t.Setenv(BasicAuthEnv, "")
	before := http.DefaultTransport
	NewRESTCaller("http://example.test", nil)
	if http.DefaultTransport != before {
		t.Error("the default transport was wrapped without credentials")
	}
	if n, _ := GateHeader("example.test"); n != "" || gateDialOptions("example.test:1") != nil {
		t.Error("a credential without BasicAuthEnv")
	}
}
