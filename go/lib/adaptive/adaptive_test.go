package adaptive_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/wandering-compiler/sdk/go/lib/adaptive"
)

// call runs n calls through l with the given concurrency; the limiter sees
// each take rtt and end with err. It returns the most calls ever in flight.
//
// The latency is injected (adaptive.DoneTook), not measured: on a loaded
// machine a 1 ms sleep runs for tens of milliseconds, and the latency rule
// then reads a healthy run as an overloaded one. Each call still holds its
// slot for a moment of real time, so the calls overlap as they would.
func call(t *testing.T, l *adaptive.Limiter, n, workers int, rtt func(int) time.Duration, err func(int) error) int {
	t.Helper()
	var inflight, peak atomic.Int64
	var wg sync.WaitGroup
	next := atomic.Int64{}
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				i := int(next.Add(1)) - 1
				if i >= n {
					return
				}
				tok, e := l.Acquire(context.Background())
				if e != nil {
					t.Error(e)
					return
				}
				cur := inflight.Add(1)
				for {
					p := peak.Load()
					if cur <= p || peak.CompareAndSwap(p, cur) {
						break
					}
				}
				time.Sleep(hold)
				inflight.Add(-1)
				adaptive.DoneTook(tok, rtt(i), err(i))
			}
		}()
	}
	wg.Wait()
	return int(peak.Load())
}

// hold is how long each call keeps its slot in real time: long enough that
// the workers overlap, and irrelevant to what the limiter measures.
const hold = 100 * time.Microsecond

func fixed(d time.Duration) func(int) time.Duration { return func(int) time.Duration { return d } }
func ok(int) error                                  { return nil }

// The limit is never exceeded, never leaves [Min, Max], and starts at Max.
func TestLimiter_Bounds(t *testing.T) {
	l := adaptive.New(adaptive.Config{Name: "t", Min: 2, Max: 6})
	if l.Limit() != 6 {
		t.Fatalf("starts at %d, want Max 6", l.Limit())
	}
	if peak := call(t, l, 300, 20, fixed(time.Millisecond), ok); peak > 6 {
		t.Fatalf("%d calls in flight under a limit of at most 6", peak)
	}
	if lim := l.Limit(); lim < 2 || lim > 6 {
		t.Fatalf("limit %d left [2, 6]", lim)
	}
}

// Healthy calls with the limit in use raise it, one step per round — with
// the latency rule on, as a limit runs by default: the calls' latency is
// injected, so a loaded machine cannot make them look slow.
func TestLimiter_IncreasesWhileHealthy(t *testing.T) {
	l := adaptive.New(adaptive.Config{Name: "t", Min: 1, Max: 16, Initial: 2})
	call(t, l, 400, 32, fixed(time.Millisecond), ok)
	if l.Limit() <= 2 {
		t.Fatalf("limit stayed at %d after 400 healthy saturated calls", l.Limit())
	}
}

// Overload errors back the limit off; the call's own errors do not.
func TestLimiter_BacksOffOnOverload(t *testing.T) {
	l := adaptive.New(adaptive.Config{Name: "t", Min: 1, Max: 32})
	call(t, l, 300, 32, fixed(time.Millisecond), func(int) error { return status.Error(codes.Unavailable, "db down") })
	if l.Limit() >= 16 {
		t.Fatalf("limit %d after a run of UNAVAILABLE calls, want it backed off", l.Limit())
	}

	l2 := adaptive.New(adaptive.Config{Name: "t", Min: 1, Max: 32})
	call(t, l2, 300, 32, fixed(time.Millisecond), func(int) error { return status.Error(codes.InvalidArgument, "bad row") })
	if l2.Limit() != 32 {
		t.Fatalf("limit %d after the calls' own errors, want it untouched at 32", l2.Limit())
	}
}

// Calls far slower than the recent fastest back the limit off.
func TestLimiter_BacksOffOnLatency(t *testing.T) {
	l := adaptive.New(adaptive.Config{Name: "t", Min: 1, Max: 32, Tolerance: 3})
	call(t, l, 64, 8, fixed(time.Millisecond), ok)
	before := l.Limit()
	if before != 32 {
		t.Fatalf("limit %d after a baseline of equal calls, want it untouched at 32", before)
	}
	call(t, l, 200, 32, fixed(15*time.Millisecond), ok)
	if l.Limit() >= before {
		t.Fatalf("limit %d → %d while calls ran 15× slower than the baseline", before, l.Limit())
	}
}

// With the latency rule off, slow calls leave the limit alone; an overload
// error still backs it off.
func TestLimiter_IgnoreLatency(t *testing.T) {
	l := adaptive.New(adaptive.Config{Name: "t", Min: 1, Max: 32, IgnoreLatency: true})
	call(t, l, 64, 8, fixed(time.Millisecond), ok)
	call(t, l, 200, 32, fixed(15*time.Millisecond), ok)
	if l.Limit() != 32 {
		t.Fatalf("limit %d after slow healthy calls with the latency rule off, want 32", l.Limit())
	}
	call(t, l, 100, 32, fixed(time.Millisecond), func(int) error { return status.Error(codes.Unavailable, "down") })
	if l.Limit() >= 32 {
		t.Fatalf("limit %d after UNAVAILABLE calls, want it backed off", l.Limit())
	}
}

// TryAcquire admits while there is room and answers nil when full.
func TestLimiter_TryAcquire(t *testing.T) {
	l := adaptive.New(adaptive.Config{Name: "t", Max: 2})
	a, b := l.TryAcquire(), l.TryAcquire()
	if a == nil || b == nil {
		t.Fatal("TryAcquire refused with room under the limit")
	}
	if l.TryAcquire() != nil {
		t.Fatal("TryAcquire admitted past the limit")
	}
	a.Done(nil)
	if c := l.TryAcquire(); c == nil {
		t.Fatal("TryAcquire refused after a slot was released")
	} else {
		c.Done(nil)
	}
	b.Done(nil)
}

// External pressure holds and lowers the limit.
func TestLimiter_Pressure(t *testing.T) {
	var p atomic.Value
	p.Store(0.95)
	l := adaptive.New(adaptive.Config{Name: "t", Min: 1, Max: 32, Pressure: func() float64 { return p.Load().(float64) }})
	call(t, l, 300, 32, fixed(time.Millisecond), ok)
	if l.Limit() >= 32 {
		t.Fatalf("limit %d under pressure 0.95", l.Limit())
	}
}

// A limit with a Target reads that service's pressure from the process's
// source, installed after the limit was made, and asks for its own target.
func TestLimiter_TargetPressure(t *testing.T) {
	t.Cleanup(func() { adaptive.SetPressureSource(nil) })
	busy := adaptive.New(adaptive.Config{Name: "t", Min: 1, Max: 32, Target: "db"})
	var asked sync.Map
	adaptive.SetPressureSource(func(service string) float64 {
		asked.Store(service, true)
		if service == "db" {
			return 0.95
		}
		return 0
	})
	call(t, busy, 300, 32, fixed(time.Millisecond), ok)
	if busy.Limit() >= 32 {
		t.Fatalf("limit %d with its target at 0.95", busy.Limit())
	}
	if _, ok := asked.Load("db"); !ok {
		t.Fatal("the source was not asked for the limit's target")
	}
}

// A waiting Acquire ends with its context.
func TestLimiter_AcquireHonoursContext(t *testing.T) {
	l := adaptive.New(adaptive.Config{Name: "t", Max: 1})
	tok, err := l.Acquire(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	if _, err := l.Acquire(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("got %v, want DeadlineExceeded", err)
	}
	tok.Done(nil)
	tok.Done(nil) // a second Done is ignored
	if _, err := l.Acquire(context.Background()); err != nil {
		t.Fatalf("after release: %v", err)
	}
}

func TestOverload(t *testing.T) {
	for _, c := range []struct {
		err  error
		want bool
	}{
		{nil, false},
		{context.DeadlineExceeded, true},
		{status.Error(codes.ResourceExhausted, "x"), true},
		{status.Error(codes.NotFound, "x"), false},
		{errors.New("constraint"), false},
	} {
		if got := adaptive.Overload(c.err); got != c.want {
			t.Errorf("Overload(%v) = %v, want %v", c.err, got, c.want)
		}
	}
}

// A resource keeps the name it was given; an unnamed one has none.
func TestNameTarget(t *testing.T) {
	type pool struct{ n int }
	a, b := &pool{1}, &pool{2}
	adaptive.NameTarget(a, "app-postgres")
	adaptive.NameTarget(b, "")
	if got := adaptive.TargetOf(a); got != "app-postgres" {
		t.Fatalf("TargetOf(a) = %q", got)
	}
	if got := adaptive.TargetOf(b); got != "" {
		t.Fatalf("TargetOf(b) = %q", got)
	}
	if got := adaptive.TargetOf(nil); got != "" {
		t.Fatalf("TargetOf(nil) = %q", got)
	}
	found := false
	adaptive.EachTarget(func(r any, target string) bool {
		if r == any(b) {
			t.Errorf("EachTarget lists %v, which was never named", r)
		}
		if r == any(a) && target == "app-postgres" {
			found = true
		}
		return true
	})
	if !found {
		t.Fatal("EachTarget does not list the named resource")
	}
}
