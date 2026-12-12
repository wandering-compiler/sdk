package egress

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wandering-compiler/sdk/go/lib/adaptive"
	"github.com/wandering-compiler/sdk/go/lib/egress/wire"
)

// limitCaller is the shop client's caller and its DeleteOrder method, for
// an upstream at h behind dsnQuery.
func limitCaller(t *testing.T, dsnQuery string, h http.Handler) (*caller, *method, string) {
	t.Helper()
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	dsn, err := ParseDSN(srv.URL + "/v2?" + dsnQuery)
	if err != nil {
		t.Fatal(err)
	}
	md := svc.Methods().ByName("DeleteOrder")
	m := &method{client: "feature_shop", name: "DeleteOrder", call: wire.Call(md)}
	u, _ := url.Parse(srv.URL)
	return newCaller("feature_shop", dsn, nil, nil), m, u.Host
}

func deleteOrder(t *testing.T, c *caller, m *method) error {
	return c.do(context.Background(), m, msg(t, "DeleteOrderRequest", `{"orderId":"o1"}`), out("DeleteOrder"))
}

func TestLimit_AttemptsInFlightStayUnderMaxParallel(t *testing.T) {
	var inflight, peak atomic.Int32
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := inflight.Add(1)
		for {
			p := peak.Load()
			if n <= p || peak.CompareAndSwap(p, n) {
				break
			}
		}
		time.Sleep(30 * time.Millisecond)
		inflight.Add(-1)
		w.WriteHeader(http.StatusNoContent)
	})
	c, m, _ := limitCaller(t, "max_parallel=4", h)
	var wg sync.WaitGroup
	errs := make(chan error, 16)
	for range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs <- deleteOrder(t, c, m)
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("call failed: %v", err)
		}
	}
	if p := peak.Load(); p > 4 || p < 1 {
		t.Fatalf("peak attempts in flight = %d, want 1..4 under max_parallel=4", p)
	}
}

func TestLimit_UpstreamOverloadLowersTheLimit(t *testing.T) {
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	})
	c, m, host := limitCaller(t, "max_parallel=4", h)
	for range 10 {
		if err := deleteOrder(t, c, m); err == nil {
			t.Fatal("a 503 call succeeded")
		}
	}
	if l := c.limits.forHost(host).Limit(); l >= 4 {
		t.Fatalf("limit = %d after 503s, want below the ceiling 4", l)
	}
}

func TestLimit_ClientErrorsDoNotLowerTheLimit(t *testing.T) {
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNotFound)
	})
	c, m, host := limitCaller(t, "max_parallel=4", h)
	for range 20 {
		_ = deleteOrder(t, c, m)
	}
	if l := c.limits.forHost(host).Limit(); l != 4 {
		t.Fatalf("limit = %d after 404s, want the ceiling 4 (a 4xx says nothing about load)", l)
	}
}

func TestLimit_MaxParallelZeroTurnsItOff(t *testing.T) {
	c, m, _ := limitCaller(t, "max_parallel=0", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	if c.limits != nil {
		t.Fatal("max_parallel=0 built limiters")
	}
	if err := deleteOrder(t, c, m); err != nil {
		t.Fatal(err)
	}
	d, err := ParseDSN("https://api.example.com")
	if err != nil {
		t.Fatal(err)
	}
	if l := newLimiters("x", d); l == nil || l.max != DefaultMaxParallel {
		t.Fatalf("default limiters = %+v, want a ceiling of %d", l, DefaultMaxParallel)
	}
}

func TestLimit_BadMaxParallelIsRefused(t *testing.T) {
	for _, v := range []string{"-1", "x", "1.5", ""} {
		q := "max_parallel=" + v
		_, err := ParseDSN("https://api.example.com?" + q)
		if v == "" {
			if err != nil {
				t.Errorf("%s: %v", q, err)
			}
			continue
		}
		if err == nil || !strings.Contains(err.Error(), "max_parallel=") {
			t.Errorf("%s: err = %v, want a max_parallel refusal", q, err)
		}
	}
	for _, s := range []string{"https://api.example.com?max_parallel=8&load_service=billing", "dynamic?max_parallel=8&load_service=billing"} {
		d, err := ParseDSN(s)
		if err != nil {
			t.Fatalf("%s: %v", s, err)
		}
		if d.MaxParallel != 8 || d.Unlimited || d.LoadService != "billing" {
			t.Errorf("%s: MaxParallel=%d Unlimited=%v LoadService=%q", s, d.MaxParallel, d.Unlimited, d.LoadService)
		}
	}
}

func TestLimit_LoadServicePressureHoldsTheLimit(t *testing.T) {
	adaptive.SetPressureSource(func(service string) float64 {
		if service == "billing" {
			return 0.95
		}
		return 0
	})
	t.Cleanup(func() { adaptive.SetPressureSource(nil) })
	ok := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	c, m, host := limitCaller(t, "max_parallel=4&load_service=billing", ok)
	for range 12 {
		if err := deleteOrder(t, c, m); err != nil {
			t.Fatal(err)
		}
	}
	if l := c.limits.forHost(host).Limit(); l >= 4 {
		t.Fatalf("limit = %d with billing at 0.95, want below the ceiling 4", l)
	}
}
