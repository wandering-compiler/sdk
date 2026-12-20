// Package adaptive is an adaptive concurrency limit: how many calls of one
// kind (a batch writer's statements, a fan-out's fetches, a client's calls
// to a vendor) may run at once, found from the calls themselves instead of
// fixed in advance.
//
// The limit moves between Min and Max by AIMD:
//   - additive increase: after Limit consecutive healthy calls made while
//     the limit was in use (at least half of it in flight), it rises by one;
//   - multiplicative decrease: a call that failed with an overload error
//     (deadline, unavailable, resource exhausted, a lost connection), or
//     that took more than Tolerance × the recent fastest call, lowers it to
//     Backoff × its value — at most once per round of Limit calls, so one
//     burst of slow calls is one step down, not many.
//
// The latency baseline is the fastest call of a sliding window of recent
// calls, so it follows a database that became durably slower instead of
// remembering the best it ever did. An optional Pressure input (the load
// the loadstat package reads for a service) holds the limit and lowers it
// while the pressure is above Saturated: other services' load is an extra
// signal, never a requirement.
//
// The declared figure of the caller (a method's `writers`, a fan-out's
// `max_parallel`) is Max: the limit never exceeds what the author allowed,
// and starts there unless Initial says otherwise.
package adaptive

import (
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/wandering-compiler/sdk/go/lib/metrics"
)

// Config configures a Limiter.
type Config struct {
	// Name labels the limiter's metric (`w17.adaptive.limit` {name}).
	Name string
	// Min and Max bound the limit; Min ≥ 1 (default 1), Max ≥ Min
	// (default Min).
	Min, Max int
	// Initial is the starting limit; zero starts at Max.
	Initial int
	// Tolerance is how many times slower than the recent fastest call a
	// call may be before it counts as a sign of overload. Default 3.
	Tolerance float64
	// IgnoreLatency turns the latency rule off: only overload errors and
	// Pressure lower the limit. For calls of very different durations
	// behind one limit, or where a healthy caller must never be held back
	// by a slow-looking call (a gateway's backend calls).
	IgnoreLatency bool
	// Backoff is the factor a decrease multiplies the limit by. Default 0.75.
	Backoff float64
	// Window is how many recent calls the latency baseline is the fastest
	// of. Default 100.
	Window int
	// Pressure, when set, reads an external load in [0, 1] (the target
	// service's CPU, for example); above Saturated the limit does not
	// rise, and each round lowers it.
	Pressure func() float64
	// Saturated is the Pressure above which the limit backs off. Default 0.9.
	Saturated float64
	// Target names the service the calls go to (a database, another
	// binary, a vendor) as the load store knows it. With Pressure unset, the
	// limit reads that service's pressure from the process's pressure
	// source (SetPressureSource; loadstat.Start installs one when the
	// binary reports its load), so the calls back off a target that is
	// saturated before its answers slow down. Empty: no external input.
	Target string
}

// pressureSource answers a service's pressure in [0, 1]; nil until a load
// store is opened (loadstat.Start).
var pressureSource struct {
	sync.RWMutex
	fn func(service string) float64
}

// SetPressureSource installs how this process reads another service's
// pressure: every limit with a Target and no Pressure of its own consults
// it on each decision. nil removes it. Installed once per process, by
// loadstat.Start; a limit created before it reads it too.
func SetPressureSource(fn func(service string) float64) {
	pressureSource.Lock()
	pressureSource.fn = fn
	pressureSource.Unlock()
}

// targets names resources (a database pool) as the load store knows them.
var targets sync.Map // resource → string

// NameTarget names resource (a *sql.DB, say) as the load store knows the
// service behind it — the connection's name. The limits on that resource
// (batched writers, materialized fan-outs) read the name with TargetOf when
// they are made, so name it before their first use. An empty target or a
// nil resource is ignored.
func NameTarget(resource any, target string) {
	if resource != nil && target != "" {
		targets.Store(resource, target)
	}
}

// TargetOf is the name NameTarget gave resource, "" when none.
func TargetOf(resource any) string {
	if resource == nil {
		return ""
	}
	t, _ := targets.Load(resource)
	s, _ := t.(string)
	return s
}

// EachTarget calls fn with every resource NameTarget named and its name, in
// no particular order, until fn returns false. The load reporter uses it to
// find the databases this process writes to (loadstat: a storage binary on
// swarm reports its database's load under the connection's name).
func EachTarget(fn func(resource any, target string) bool) {
	targets.Range(func(k, v any) bool {
		s, _ := v.(string)
		return fn(k, s)
	})
}

// targetPressure is target's pressure from the installed source, 0 when
// none is installed or nothing is known.
func targetPressure(target string) float64 {
	pressureSource.RLock()
	fn := pressureSource.fn
	pressureSource.RUnlock()
	if fn == nil {
		return 0
	}
	return fn(target)
}

// Limiter is an adaptive concurrency limit. Safe for concurrent use.
type Limiter struct {
	cfg Config

	mu       sync.Mutex
	cond     *sync.Cond
	limit    int
	inflight int
	healthy  int // consecutive healthy calls made with the limit in use
	sinceCut int // calls since the last decrease
	window   []time.Duration
	next     int
	gauge    *metrics.BoundGauge
}

// limitG is w17.adaptive.limit, on the process registry (metrics.Default),
// carrying the limiter's `name`.
var limitG = metrics.Default.Gauge("w17.adaptive.limit", "{call}", "The current adaptive concurrency limit.",
	metrics.Scope("github.com/wandering-compiler/sdk/go/lib/adaptive"))

// New returns a Limiter for cfg, with the defaults filled in.
func New(cfg Config) *Limiter {
	if cfg.Min < 1 {
		cfg.Min = 1
	}
	if cfg.Max < cfg.Min {
		cfg.Max = cfg.Min
	}
	if cfg.Initial <= 0 || cfg.Initial > cfg.Max {
		cfg.Initial = cfg.Max
	}
	if cfg.Initial < cfg.Min {
		cfg.Initial = cfg.Min
	}
	if cfg.Tolerance <= 1 {
		cfg.Tolerance = 3
	}
	if cfg.Backoff <= 0 || cfg.Backoff >= 1 {
		cfg.Backoff = 0.75
	}
	if cfg.Window <= 0 {
		cfg.Window = 100
	}
	if cfg.Saturated <= 0 || cfg.Saturated > 1 {
		cfg.Saturated = 0.9
	}
	if cfg.Pressure == nil && cfg.Target != "" {
		target := cfg.Target
		cfg.Pressure = func() float64 { return targetPressure(target) }
	}
	l := &Limiter{cfg: cfg, limit: cfg.Initial, gauge: limitG.With(metrics.A("name", cfg.Name))}
	l.cond = sync.NewCond(&l.mu)
	l.record()
	return l
}

// Limit is the current limit.
func (l *Limiter) Limit() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.limit
}

// Token is one admitted call; Done reports how it went.
type Token struct {
	l       *Limiter
	start   time.Time
	inUse   bool // at least half of the limit was in flight when admitted
	settled bool
}

// Acquire waits until a call may start under the limit, or ctx ends.
func (l *Limiter) Acquire(ctx context.Context) (*Token, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	stop := context.AfterFunc(ctx, func() {
		l.mu.Lock()
		l.cond.Broadcast()
		l.mu.Unlock()
	})
	defer stop()
	l.mu.Lock()
	defer l.mu.Unlock()
	for l.inflight >= l.limit {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		l.cond.Wait()
	}
	l.inflight++
	return &Token{l: l, start: time.Now(), inUse: 2*l.inflight >= l.limit}, nil
}

// TryAcquire admits a call when the limit has room now, nil when it is
// full: the caller decides how long to wait (Acquire) or whether to refuse.
func (l *Limiter) TryAcquire() *Token {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.inflight >= l.limit {
		return nil
	}
	l.inflight++
	return &Token{l: l, start: time.Now(), inUse: 2*l.inflight >= l.limit}
}

// Done releases the call and feeds its latency and outcome to the limit.
// A second Done is ignored. err is the call's own error; nil is success.
func (t *Token) Done(err error) {
	if t == nil || t.settled {
		return
	}
	t.settled = true
	t.l.done(time.Since(t.start), err, t.inUse)
}

func (l *Limiter) done(rtt time.Duration, err error, inUse bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.inflight--
	defer l.cond.Signal()

	overload := Overload(err)
	if err != nil && !overload {
		// The call's own failure (a constraint, a bad request) says nothing
		// about load: neither healthy nor overloaded.
		return
	}
	base := l.baseline()
	l.observe(rtt)
	slow := !l.cfg.IgnoreLatency && base > 0 && float64(rtt) > l.cfg.Tolerance*float64(base)
	pressured := l.cfg.Pressure != nil && l.cfg.Pressure() > l.cfg.Saturated
	l.sinceCut++
	if overload || slow || pressured {
		l.healthy = 0
		if l.sinceCut >= l.limit {
			l.sinceCut = 0
			next := int(float64(l.limit) * l.cfg.Backoff)
			if next < l.cfg.Min {
				next = l.cfg.Min
			}
			if next != l.limit {
				l.limit = next
				l.record()
			}
		}
		return
	}
	if !inUse {
		return
	}
	l.healthy++
	if l.healthy >= l.limit && l.limit < l.cfg.Max {
		l.healthy = 0
		l.limit++
		l.record()
		l.cond.Broadcast()
	}
}

// observe puts rtt in the sliding window.
func (l *Limiter) observe(rtt time.Duration) {
	if len(l.window) < l.cfg.Window {
		l.window = append(l.window, rtt)
		return
	}
	l.window[l.next] = rtt
	l.next = (l.next + 1) % l.cfg.Window
}

// baseline is the fastest call of the window; zero before the first.
func (l *Limiter) baseline() time.Duration {
	var fastest time.Duration
	for _, d := range l.window {
		if fastest == 0 || d < fastest {
			fastest = d
		}
	}
	return fastest
}

func (l *Limiter) record() {
	l.gauge.Set(int64(l.limit))
}

// Overload reports an error that means "too much load", not "this call is
// wrong": a deadline, a cancellation by the server, UNAVAILABLE,
// RESOURCE_EXHAUSTED, ABORTED, a network error, an unexpected EOF.
func Overload(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, io.ErrUnexpectedEOF) {
		return true
	}
	var ne net.Error
	if errors.As(err, &ne) {
		return true
	}
	if st, ok := status.FromError(err); ok {
		switch st.Code() {
		case codes.Unavailable, codes.ResourceExhausted, codes.DeadlineExceeded, codes.Aborted:
			return true
		}
	}
	return false
}
