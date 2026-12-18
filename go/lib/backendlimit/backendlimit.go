// Package backendlimit puts a gateway's calls to its backends (the storage
// and business tiers it dials over gRPC) under an adaptive concurrency
// limit (package adaptive): while the backend answers, the limit sits at its
// ceiling and a call never waits — a healthy backend sees exactly the calls
// it saw without it. When the backend stops answering in time (UNAVAILABLE,
// DEADLINE_EXCEEDED) or reports a saturated load (loadstat, through the
// limit's Target), the limit falls and the calls beyond it wait for a slot —
// at most MaxWait, after which the call is refused with RESOURCE_EXHAUSTED
// (HTTP 429 on the REST surface), as the gateway's other overload refusals
// are. A backend that is already drowning is not handed more work than it
// is finishing.
//
// Only those two codes count as overload. A backend's ABORTED (a conflict)
// or RESOURCE_EXHAUSTED (a quota of its own) is an answer about the call,
// not about the backend's load. The latency rule (a call slower than
// Tolerance × the recent fastest) is off unless Tolerance is set: a
// healthy backend's calls vary — a cold cache, a GC pause — and with the
// rule on, that noise alone held healthy calls back.
//
// One limit per (backend, method): calls of one kind share a latency
// baseline when the rule is on, and one slow method does not hold back the
// others.
//
// Unary calls only. A stream (a subscription, a server-sent feed) lives as
// long as its client: its lifetime is not a latency and holding a slot for
// it would starve the unary calls; it passes through.
//
// # Compatibility
//
// Runtime support for generated code, with no compatibility promise (see
// "What carries a compatibility promise" in the SDK's go/README.md).
package backendlimit

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/wandering-compiler/sdk/go/lib/adaptive"
	"github.com/wandering-compiler/sdk/go/lib/metrics"
)

// DefaultMax is a method's ceiling when the environment sets none: far
// above what one gateway instance runs at once against one method, so a
// healthy backend never meets it.
const DefaultMax = 256

// DefaultMaxWait is how long a call waits for a slot before it is refused.
const DefaultMaxWait = time.Second

// The environment, read with the gateway's prefix (`<PREFIX>_…`):
const (
	// EnvMaxParallel is each method's ceiling; 0 turns the limit off.
	EnvMaxParallel = "_BACKEND_MAX_PARALLEL"
	// EnvMaxWait is how long a call waits for a slot (a Go duration).
	EnvMaxWait = "_BACKEND_MAX_WAIT"
	// EnvLatencyTolerance turns the latency rule on: a call this many
	// times slower than its method's recent fastest lowers the limit (a
	// number > 1). Unset: off.
	EnvLatencyTolerance = "_BACKEND_LATENCY_TOLERANCE"
	// EnvLoadService (after `_<TIER>`) names the backend as the load store
	// knows it; default the host of its address (the service's name on
	// swarm and compose).
	EnvLoadService = "_LOAD_SERVICE"
)

// Config is one backend's limits.
type Config struct {
	// Name labels the limits' metrics: `gateway <name> <method>`.
	Name string
	// Max is each method's ceiling (default DefaultMax).
	Max int
	// MaxWait is how long a call waits for a slot before it is refused.
	MaxWait time.Duration
	// Target names the backend for its load (adaptive.Config.Target).
	Target string
	// Tolerance > 1 turns the latency rule on (adaptive.Config.Tolerance);
	// 0 leaves it off.
	Tolerance float64
	// Off: no limit (EnvMaxParallel=0).
	Off bool
}

// FromEnv is the configuration of the backend tier (STORAGE, BUSINESS) the
// gateway dials at addr, read from the gateway's environment. A value that
// does not parse is an error: a typo must not quietly mean a default.
func FromEnv(prefix, tier, addr string, lookup func(string) string) (Config, error) {
	cfg := Config{Name: strings.ToLower(tier), Max: DefaultMax, MaxWait: DefaultMaxWait, Target: hostOf(addr)}
	if v := strings.TrimSpace(lookup(prefix + EnvMaxParallel)); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 0 {
			return Config{}, fmt.Errorf("%s%s=%q: want a whole number ≥ 0 (0 turns the backend limit off)", prefix, EnvMaxParallel, v)
		}
		cfg.Max, cfg.Off = n, n == 0
	}
	if v := strings.TrimSpace(lookup(prefix + EnvMaxWait)); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil || d <= 0 {
			return Config{}, fmt.Errorf("%s%s=%q: want a positive duration (e.g. 1s, 250ms)", prefix, EnvMaxWait, v)
		}
		cfg.MaxWait = d
	}
	if v := strings.TrimSpace(lookup(prefix + EnvLatencyTolerance)); v != "" {
		f, err := strconv.ParseFloat(v, 64)
		if err != nil || f <= 1 {
			return Config{}, fmt.Errorf("%s%s=%q: want a number > 1 (how many times slower than the recent fastest call is overload)", prefix, EnvLatencyTolerance, v)
		}
		cfg.Tolerance = f
	}
	if v := strings.TrimSpace(lookup(prefix + "_" + strings.ToUpper(tier) + EnvLoadService)); v != "" {
		cfg.Target = v
	}
	return cfg, nil
}

// DialOptionsFromEnv is FromEnv's configuration as dial options.
func DialOptionsFromEnv(prefix, tier, addr string, lookup func(string) string) ([]grpc.DialOption, error) {
	cfg, err := FromEnv(prefix, tier, addr, lookup)
	if err != nil {
		return nil, err
	}
	return DialOptions(cfg), nil
}

// hostOf is addr's host when it is a name (not an IP address), "" else.
func hostOf(addr string) string {
	if i := strings.Index(addr, "://"); i >= 0 {
		addr = addr[i+3:]
	}
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		host = addr
	}
	if host == "" || net.ParseIP(host) != nil || host == "localhost" {
		return ""
	}
	return host
}

// DialOptions put the connection's unary calls under cfg's limits; none when
// cfg is off.
func DialOptions(cfg Config) []grpc.DialOption {
	if cfg.Off || cfg.Max <= 0 {
		return nil
	}
	return []grpc.DialOption{grpc.WithChainUnaryInterceptor(New(cfg).UnaryClientInterceptor)}
}

// Limits is one backend's per-method limits.
type Limits struct {
	cfg     Config
	methods sync.Map // full method → *adaptive.Limiter
	refused *metrics.BoundCounter
}

// refusedC is w17.gateway.backend_refused {backend}: calls refused because
// the backend's limit stayed full for MaxWait.
var refusedC = metrics.Default.Counter("w17.gateway.backend_refused", "{call}",
	"Gateway calls to a backend refused because its adaptive limit stayed full.",
	metrics.Scope("github.com/wandering-compiler/sdk/go/lib/backendlimit"))

// New is cfg's limits, the defaults filled in.
func New(cfg Config) *Limits {
	if cfg.Max <= 0 {
		cfg.Max = DefaultMax
	}
	if cfg.MaxWait <= 0 {
		cfg.MaxWait = DefaultMaxWait
	}
	return &Limits{cfg: cfg, refused: refusedC.With(metrics.A("backend", cfg.Name))}
}

// forMethod is method's limit, made on its first call.
func (b *Limits) forMethod(method string) *adaptive.Limiter {
	if l, ok := b.methods.Load(method); ok {
		return l.(*adaptive.Limiter)
	}
	l, _ := b.methods.LoadOrStore(method, adaptive.New(adaptive.Config{
		Name:          "gateway " + b.cfg.Name + " " + method,
		Max:           b.cfg.Max,
		Target:        b.cfg.Target,
		Tolerance:     b.cfg.Tolerance,
		IgnoreLatency: b.cfg.Tolerance <= 1,
	}))
	return l.(*adaptive.Limiter)
}

// errOwn is a call's failure that says nothing about the backend's load.
var errOwn = errors.New("backendlimit: the call's own failure")

// outcome is what a call reports to its limit: nil when answered, err for
// UNAVAILABLE and DEADLINE_EXCEEDED (overload), errOwn for any other error.
func outcome(err error) error {
	if err == nil {
		return nil
	}
	switch status.Code(err) {
	case codes.Unavailable, codes.DeadlineExceeded:
		return err
	}
	return errOwn
}

// Limit is method's current limit (DefaultMax-ish until it has been called).
func (b *Limits) Limit(method string) int { return b.forMethod(method).Limit() }

// UnaryClientInterceptor admits each call under its method's limit, waits at
// most MaxWait for a slot, and feeds the call's latency and outcome back.
func (b *Limits) UnaryClientInterceptor(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
	lim := b.forMethod(method)
	tok := lim.TryAcquire()
	if tok == nil {
		wctx, cancel := context.WithTimeout(ctx, b.cfg.MaxWait)
		var err error
		tok, err = lim.Acquire(wctx)
		cancel()
		if err != nil {
			if cerr := ctx.Err(); cerr != nil {
				// The caller gave up (or its deadline passed) first: its
				// own ending, as the call itself would have reported it.
				return status.FromContextError(cerr).Err()
			}
			b.refused.Add(1)
			return status.Errorf(codes.ResourceExhausted,
				"the %s backend is overloaded: no slot under its adaptive limit (%d) within %s", b.cfg.Name, lim.Limit(), b.cfg.MaxWait)
		}
	}
	err := invoker(ctx, method, req, reply, cc, opts...)
	tok.Done(outcome(err))
	return err
}
