package cloud

import (
	"context"
	"math"
	"testing"
	"time"

	"github.com/wandering-compiler/sdk/go/lib/loadstat"
)

// near reports whether a and b agree to float noise.
func near(a, b float64) bool { return math.Abs(a-b) < 1e-9 }

// find is the sample of service/instance in got, or fails the test.
func find(t *testing.T, got []loadstat.Sample, service, instance string) loadstat.Sample {
	t.Helper()
	for _, s := range got {
		if s.Service == service && s.Instance == instance {
			return s
		}
	}
	t.Fatalf("no sample of %s/%s in %+v", service, instance, got)
	return loadstat.Sample{}
}

// roundTrip runs the scenario every store passes: a fresh sample with an
// unknown memory share, a stale sample, and a watch named app-postgres.
func roundTrip(t *testing.T, store loadstat.Store, watchInstance string) {
	t.Helper()
	ctx := context.Background()
	now := time.Now().Truncate(time.Second)
	if err := store.Put(ctx, loadstat.Sample{Service: "app-api", Instance: "i-1", CPU: 0.25, Memory: -1, Disk: 0.5, At: now.Add(-30 * time.Second)}); err != nil {
		t.Fatalf("put: %v", err)
	}
	if err := store.Put(ctx, loadstat.Sample{Service: "app-api", Instance: "i-old", CPU: 0.9, Memory: 0.9, Disk: 0.9, At: now.Add(-10 * time.Minute)}); err != nil {
		t.Fatalf("put stale: %v", err)
	}
	got, err := store.All(ctx)
	if err != nil {
		t.Fatalf("all: %v", err)
	}
	s := find(t, got, "app-api", "i-1")
	if !near(s.CPU, 0.25) || s.Memory != -1 || !near(s.Disk, 0.5) || !s.At.Equal(now.Add(-30*time.Second)) {
		t.Fatalf("app-api/i-1 = %+v", s)
	}
	for _, s := range got {
		if s.Instance == "i-old" {
			t.Fatalf("stale sample returned: %+v", s)
		}
	}
	w := find(t, got, "app-postgres", watchInstance)
	if !near(w.CPU, 0.8) || w.Memory != -1 || w.Disk != -1 {
		t.Fatalf("watch sample = %+v", w)
	}
	if len(got) != 2 {
		t.Fatalf("want 2 samples, got %+v", got)
	}
	if ttl := store.(interface{ TTL() time.Duration }).TTL(); ttl != MinTTL {
		t.Fatalf("TTL = %v, want %v", ttl, MinTTL)
	}
}

func TestDueThinsAndKeepsTheBusiest(t *testing.T) {
	b := &base{putEvery: time.Minute, lastPut: map[string]time.Time{}, pending: map[string]loadstat.Sample{}}
	t0 := time.Now()
	s := loadstat.Sample{Service: "a", Instance: "1", CPU: 0.1, Memory: -1, Disk: 0.2}
	if _, ok := b.due(s, t0); !ok {
		t.Fatal("first point not due")
	}
	s.CPU, s.Memory = 0.7, 0.3
	if _, ok := b.due(s, t0.Add(time.Second)); ok {
		t.Fatal("second point due within put_every")
	}
	s.CPU, s.Memory = 0.2, -1
	got, ok := b.due(s, t0.Add(time.Minute))
	if !ok || got.CPU != 0.7 || got.Memory != 0.3 || got.Disk != 0.2 {
		t.Fatalf("due = %+v %v, want the busiest of the window", got, ok)
	}
}

// sampleNow is a fresh sample with one known share.
func sampleNow() loadstat.Sample {
	return loadstat.Sample{Service: "a", Instance: "1", CPU: 0.5, Memory: -1, Disk: -1, At: time.Now()}
}
