package backendlimit_test

import (
	"context"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	"github.com/wandering-compiler/sdk/go/lib/backendlimit"
	"github.com/wandering-compiler/sdk/go/lib/restgw"
)

// backend is a gRPC service whose answers can be made slow or refused.
type backend struct {
	healthpb.UnimplementedHealthServer
	delay    atomic.Int64 // ns
	jitter   atomic.Int64 // ns: every other call takes this much longer
	calls    atomic.Int64
	code     atomic.Int32
	inflight atomic.Int32
	peak     atomic.Int32
}

func (b *backend) Check(ctx context.Context, _ *healthpb.HealthCheckRequest) (*healthpb.HealthCheckResponse, error) {
	n := b.inflight.Add(1)
	defer b.inflight.Add(-1)
	for {
		p := b.peak.Load()
		if n <= p || b.peak.CompareAndSwap(p, n) {
			break
		}
	}
	d := time.Duration(b.delay.Load())
	if b.calls.Add(1)%2 == 0 {
		d += time.Duration(b.jitter.Load())
	}
	if d > 0 {
		select {
		case <-time.After(d):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if c := codes.Code(b.code.Load()); c != codes.OK {
		return nil, status.Error(c, "refused")
	}
	return &healthpb.HealthCheckResponse{Status: healthpb.HealthCheckResponse_SERVING}, nil
}

const checkMethod = "/grpc.health.v1.Health/Check"

func dial(t *testing.T, b *backend, opts ...grpc.DialOption) healthpb.HealthClient {
	t.Helper()
	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer()
	healthpb.RegisterHealthServer(srv, b)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	opts = append([]grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
	}, opts...)
	cc, err := grpc.NewClient("passthrough:///backend", opts...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cc.Close() })
	return healthpb.NewHealthClient(cc)
}

// hammer runs callers goroutines calling, each call under deadline, until
// stop closes, and counts the outcomes by code.
func hammer(c healthpb.HealthClient, callers int, deadline time.Duration, stop <-chan struct{}) map[codes.Code]int {
	var mu sync.Mutex
	out := map[codes.Code]int{}
	var wg sync.WaitGroup
	for range callers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				ctx, cancel := context.WithTimeout(context.Background(), deadline)
				_, err := c.Check(ctx, &healthpb.HealthCheckRequest{})
				cancel()
				mu.Lock()
				out[status.Code(err)]++
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	return out
}

// A healthy backend sees exactly what it saw without the limit: every call
// admitted at once, none refused, the concurrency the callers make, the
// limit at its ceiling — also when its answers vary (a fast call, then one
// twenty times slower), which the latency rule would have read as overload.
func TestHealthyBackendIsUntouched(t *testing.T) {
	b := &backend{}
	b.delay.Store(int64(time.Millisecond))
	b.jitter.Store(int64(20 * time.Millisecond))
	lim := backendlimit.New(backendlimit.Config{Name: "storage", Max: 64, MaxWait: 5 * time.Millisecond})
	c := dial(t, b, grpc.WithChainUnaryInterceptor(lim.UnaryClientInterceptor))
	stop := make(chan struct{})
	time.AfterFunc(700*time.Millisecond, func() { close(stop) })
	got := hammer(c, 24, 5*time.Second, stop)
	if len(got) != 1 || got[codes.OK] == 0 {
		t.Fatalf("outcomes %v, want only OK", got)
	}
	if l := lim.Limit(checkMethod); l != 64 {
		t.Errorf("limit %d, want the ceiling 64 while healthy", l)
	}
	if p := b.peak.Load(); p != 24 {
		t.Errorf("backend peak concurrency %d, want all 24 callers at once", p)
	}
}

// watchLowest records lim's lowest limit for method until stop closes.
func watchLowest(lim *backendlimit.Limits, start int, stop <-chan struct{}) func() int {
	lowest := start
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			select {
			case <-stop:
				return
			case <-time.After(2 * time.Millisecond):
				lowest = min(lowest, lim.Limit(checkMethod))
			}
		}
	}()
	return func() int { <-done; return lowest }
}

// A backend that stops answering within its callers' deadlines is handed
// fewer calls at once, and the calls beyond the limit that wait longer than
// MaxWait are refused with RESOURCE_EXHAUSTED — 429 on the REST surface —
// instead of piling onto it.
func TestSlowBackendIsRelieved(t *testing.T) {
	b := &backend{}
	b.delay.Store(int64(time.Millisecond))
	lim := backendlimit.New(backendlimit.Config{Name: "business", Max: 16, MaxWait: 20 * time.Millisecond})
	c := dial(t, b, grpc.WithChainUnaryInterceptor(lim.UnaryClientInterceptor))

	warm := make(chan struct{})
	time.AfterFunc(200*time.Millisecond, func() { close(warm) })
	if got := hammer(c, 12, 60*time.Millisecond, warm); len(got) != 1 {
		t.Fatalf("warm-up outcomes %v, want only OK", got)
	}

	b.delay.Store(int64(200 * time.Millisecond))
	stop := make(chan struct{})
	lowest := watchLowest(lim, 16, stop)
	time.AfterFunc(1500*time.Millisecond, func() { close(stop) })
	got := hammer(c, 12, 60*time.Millisecond, stop)
	if l := lowest(); l >= 12 {
		t.Errorf("lowest limit %d, want it below the 12 callers once the backend missed their deadlines", l)
	}
	if got[codes.ResourceExhausted] == 0 {
		t.Errorf("outcomes %v, want calls refused with RESOURCE_EXHAUSTED", got)
	}
	for code := range got {
		if code != codes.DeadlineExceeded && code != codes.ResourceExhausted {
			t.Errorf("outcomes %v: unexpected %v", got, code)
		}
	}
	if s := restgw.HTTPStatusFromGRPCCode(codes.ResourceExhausted); s != http.StatusTooManyRequests {
		t.Errorf("RESOURCE_EXHAUSTED → HTTP %d, want 429", s)
	}
}

// With a Tolerance the latency rule is on: a backend that slows down is
// relieved before its callers' deadlines pass.
func TestLatencyRuleWhenConfigured(t *testing.T) {
	b := &backend{}
	b.delay.Store(int64(time.Millisecond))
	lim := backendlimit.New(backendlimit.Config{Name: "business", Max: 16, MaxWait: 30 * time.Millisecond, Tolerance: 3})
	c := dial(t, b, grpc.WithChainUnaryInterceptor(lim.UnaryClientInterceptor))
	warm := make(chan struct{})
	time.AfterFunc(200*time.Millisecond, func() { close(warm) })
	hammer(c, 12, 5*time.Second, warm)

	b.delay.Store(int64(80 * time.Millisecond))
	stop := make(chan struct{})
	lowest := watchLowest(lim, 16, stop)
	time.AfterFunc(1500*time.Millisecond, func() { close(stop) })
	got := hammer(c, 12, 5*time.Second, stop)
	if l := lowest(); l >= 12 {
		t.Errorf("lowest limit %d, want it below the 12 callers once calls ran 80× slower", l)
	}
	for code := range got {
		if code != codes.OK && code != codes.ResourceExhausted {
			t.Errorf("outcomes %v: unexpected %v", got, code)
		}
	}
}

// A backend refusing with UNAVAILABLE lowers the limit; its answers about
// the call (NOT_FOUND, a conflict's ABORTED, a quota's RESOURCE_EXHAUSTED)
// do not.
func TestOverloadCodesLowerTheLimit(t *testing.T) {
	for _, tc := range []struct {
		code  codes.Code
		lower bool
	}{{codes.Unavailable, true}, {codes.NotFound, false}, {codes.Aborted, false}, {codes.ResourceExhausted, false}} {
		b := &backend{}
		b.code.Store(int32(tc.code))
		lim := backendlimit.New(backendlimit.Config{Name: "storage", Max: 8})
		c := dial(t, b, grpc.WithChainUnaryInterceptor(lim.UnaryClientInterceptor))
		for range 40 {
			_, _ = c.Check(context.Background(), &healthpb.HealthCheckRequest{})
		}
		if l := lim.Limit(checkMethod); (l < 8) != tc.lower {
			t.Errorf("%v: limit %d after 40 refusals, lowered=%v want %v", tc.code, l, l < 8, tc.lower)
		}
	}
}

// A caller that gives up while waiting for a slot gets its own ending, not
// an overload refusal.
func TestCallerEndingWhileWaiting(t *testing.T) {
	b := &backend{}
	b.delay.Store(int64(300 * time.Millisecond))
	lim := backendlimit.New(backendlimit.Config{Name: "storage", Max: 1, MaxWait: 5 * time.Second})
	c := dial(t, b, grpc.WithChainUnaryInterceptor(lim.UnaryClientInterceptor))
	go func() { _, _ = c.Check(context.Background(), &healthpb.HealthCheckRequest{}) }()
	time.Sleep(50 * time.Millisecond) // the slot is taken
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	_, err := c.Check(ctx, &healthpb.HealthCheckRequest{})
	if status.Code(err) != codes.DeadlineExceeded {
		t.Fatalf("err %v, want the caller's DEADLINE_EXCEEDED", err)
	}
}

func TestFromEnv(t *testing.T) {
	env := func(m map[string]string) func(string) string { return func(k string) string { return m[k] } }

	cfg, err := backendlimit.FromEnv("APP", "STORAGE", "app-storage:50051", env(nil))
	if err != nil || cfg.Max != backendlimit.DefaultMax || cfg.MaxWait != backendlimit.DefaultMaxWait || cfg.Target != "app-storage" || cfg.Off || cfg.Name != "storage" {
		t.Fatalf("defaults %+v, %v", cfg, err)
	}
	if o, _ := backendlimit.DialOptionsFromEnv("APP", "STORAGE", "app-storage:50051", env(nil)); len(o) != 1 {
		t.Errorf("default dial options %d, want the interceptor", len(o))
	}

	cfg, err = backendlimit.FromEnv("APP", "BUSINESS", "10.0.0.4:50052", env(map[string]string{
		"APP_BACKEND_MAX_PARALLEL":      "32",
		"APP_BACKEND_MAX_WAIT":          "250ms",
		"APP_BUSINESS_LOAD_SERVICE":     "app-business",
		"APP_STORAGE_LOAD_SERVICE":      "not-mine",
		"OTHER_BACKEND_MAX_PARALLEL":    "1",
		"APP_BACKEND_LATENCY_TOLERANCE": "4",
	}))
	if err != nil || cfg.Max != 32 || cfg.MaxWait != 250*time.Millisecond || cfg.Target != "app-business" || cfg.Tolerance != 4 {
		t.Fatalf("configured %+v, %v", cfg, err)
	}

	if cfg, _ := backendlimit.FromEnv("APP", "STORAGE", "127.0.0.1:1", env(nil)); cfg.Target != "" {
		t.Errorf("an IP address read as a service name: %q", cfg.Target)
	}

	o, err := backendlimit.DialOptionsFromEnv("APP", "STORAGE", "x:1", env(map[string]string{"APP_BACKEND_MAX_PARALLEL": "0"}))
	if err != nil || o != nil {
		t.Errorf("MAX_PARALLEL=0: %d dial options, %v; want none (off)", len(o), err)
	}

	for k, v := range map[string]string{
		"APP_BACKEND_MAX_PARALLEL":      "lots",
		"APP_BACKEND_MAX_WAIT":          "1",
		"APP_BACKEND_LATENCY_TOLERANCE": "1",
	} {
		_, err := backendlimit.FromEnv("APP", "STORAGE", "x:1", env(map[string]string{k: v}))
		if err == nil || !strings.Contains(err.Error(), k) {
			t.Errorf("%s=%q: err %v, want a refusal naming the variable", k, v, err)
		}
	}
	if _, err := backendlimit.FromEnv("APP", "STORAGE", "x:1", env(map[string]string{"APP_BACKEND_MAX_PARALLEL": "-1"})); err == nil {
		t.Error("a negative ceiling accepted")
	}
}
