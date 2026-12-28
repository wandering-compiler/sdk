package ratelimit

import (
	"context"
	"log"
	"math"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

// DefaultPrincipalBurst is the burst of a per-principal limit the deployment
// switches on (`<PREFIX>_PRINCIPAL_RATELIMIT_PER_MINUTE`) for a surface that
// declares no `principal_rate`.
const DefaultPrincipalBurst = 60

// NewPrincipal builds the per-principal limit of one transport of a surface:
// one token bucket per AUTHENTICATED caller (the auth method's user_id), for
// the whole surface. It is the authenticated twin of the per-address limit
// on the methods that take no credential ([NewMethods]): that bounds
// guesses, this bounds what one token holder may ask of the backend.
//
// perMinute and burst are what the surface declares (`principal_rate`);
// zero means it declares none. Resolved most specific first:
//
//  1. `<PREFIX>_PRINCIPAL_RATELIMIT_<TRANSPORT>_PER_MINUTE` / `_BURST`;
//  2. `<PREFIX>_PRINCIPAL_RATELIMIT_PER_MINUTE` / `_BURST`;
//  3. the declared rate.
//
// `<= 0` switches it off, a positive value switches it on — on a surface that
// declares nothing too, at that rate and [DefaultPrincipalBurst]. Nothing
// declared and nothing set is OFF, unlike the per-address limit: a principal
// limit is a statement about what a caller is entitled to, which only the
// project or the deployment can make.
//
// The STREAM cap is not: like the anonymous one ([Methods.Streams]) it is an
// overload bound, on by default whatever the rate. A signed-in caller holds
// at most [DefaultMaxStreams] streams open at once, and one client address a
// multiple of it over all its callers ([Limiter.OpenPrincipalStream]), unless
// `<PREFIX>_PRINCIPAL_RATELIMIT_<TRANSPORT>_MAX_STREAMS` or
// `<PREFIX>_PRINCIPAL_RATELIMIT_MAX_STREAMS` states another value (`0`
// switches it off; an unreadable value leaves the cap standing). The client
// address is resolved behind the proxies `<PREFIX>_PUBLIC_RATELIMIT_TRUSTED_PROXIES`
// names, as the gateway resolves it for everything else.
//
// The result is nil (admits everything) when both the rate and the stream
// cap are off; with the rate off and the cap on it spends no token and caps
// streams only.
func NewPrincipal(prefix, transport string, perMinute float64, burst int) *Limiter {
	base := prefix + "_PRINCIPAL_RATELIMIT"
	cfg := Config{PerMinute: perMinute, Burst: burst, TTL: DefaultTTL, MaxKeys: DefaultMaxKeys, MaxStreams: DefaultMaxStreams}
	declared := perMinute > 0
	from := ""
	for _, name := range []string{base, base + "_" + transport} {
		if transport == "" && name != base {
			continue
		}
		if f, ok := parsePerMinute(strings.TrimSpace(os.Getenv(name + "_PER_MINUTE"))); ok {
			cfg.PerMinute, from = f, name+"_PER_MINUTE"
		}
		if n, ok := parseBurst(strings.TrimSpace(os.Getenv(name + "_BURST"))); ok {
			cfg.Burst = n
		}
		if v := strings.TrimSpace(os.Getenv(name + "_MAX_STREAMS")); v != "" {
			if n, err := strconv.Atoi(v); err == nil && n >= 0 {
				cfg.MaxStreams = n
			} else if _, warned := legacyWarned.LoadOrStore("bad:"+name+"_MAX_STREAMS="+v, true); !warned {
				// Unreadable: the cap stands — a typo never lifts a bound.
				log.Printf("ratelimit: %s_MAX_STREAMS: %q is not a whole number >= 0 — ignored, the stream cap stands", name, v) //nolint:gosec // G706: an env name and its value, no outside input
			}
		}
	}
	if cfg.MaxStreams > 0 {
		cfg.TrustedProxies = FromEnvScope(prefix, "PUBLIC", transport).TrustedProxies
	}
	if cfg.PerMinute <= 0 {
		if declared {
			name := base
			if transport != "" {
				name += "_" + transport
			}
			if _, logged := offLogged.LoadOrStore(name, true); !logged {
				// name and from are env names, PerMinute a parsed number:
				// nothing an outside caller writes reaches this line.
				log.Printf("ratelimit: %s is OFF (%s=%v) — authenticated callers are not limited per principal", name, from, cfg.PerMinute) //nolint:gosec // G706: no outside input, see above
			}
		}
		cfg.PerMinute = 0
		return New(cfg) // nil without a stream cap; else streams only
	}
	if cfg.Burst <= 0 {
		cfg.Burst = DefaultPrincipalBurst
	}
	return New(cfg)
}

// OpenPrincipalStream counts one more stream open for an authenticated
// caller against [Config.MaxStreams], twice: under the principal (the auth
// method's user_id), and under the client address of r at sharedAddressStreams
// times the cap — an office or a proxy is many callers on one address. It
// reports false, counting nothing, when either already holds its cap — so
// neither accounts without end on one address nor one account on many
// addresses gets a fresh allowance; otherwise release must be called once the stream ends (later
// calls do nothing). It spends no token.
//
// The address half is skipped where the address is not a client's: a
// trusted terminator that forwarded no usable one (every client would share
// its key — the deployment fault [Limiter.resolve] warns about), or a request
// without an address. An empty principal is counted by address alone. A nil
// limiter, or one without a cap, admits every stream.
func (l *Limiter) OpenPrincipalStream(principal string, r *http.Request) (ok bool, release func()) {
	if l == nil || l.cfg.MaxStreams <= 0 {
		return true, func() {}
	}
	var addr string
	var st keyState
	if r != nil {
		addr, st = l.requestKey(r)
	}
	return l.openPrincipal(principal, addr, st, r != nil)
}

// OpenPrincipalStreamCtx is [Limiter.OpenPrincipalStream] for a gRPC stream:
// the client address is the call's peer (and, from a trusted proxy, its
// x-forwarded-for metadata), as [Limiter.Allow] reads it.
func (l *Limiter) OpenPrincipalStreamCtx(ctx context.Context, principal string) (ok bool, release func()) {
	if l == nil || l.cfg.MaxStreams <= 0 {
		return true, func() {}
	}
	addr, st := l.clientKey(ctx)
	return l.openPrincipal(principal, addr, st, true)
}

// openPrincipal counts one stream under the principal and the address key
// (skipped when there is none, or it is a collapsed terminator's).
func (l *Limiter) openPrincipal(principal, addr string, st keyState, hasAddr bool) (bool, func()) {
	keys := make([]streamKey, 0, 2)
	if principal != "" {
		keys = append(keys, streamKey{"p:" + principal, l.cfg.MaxStreams})
	}
	if hasAddr {
		addr = l.resolve(addr, st)
		if st != keyCollapsed && addr != "" {
			keys = append(keys, streamKey{"a:" + addr, l.cfg.MaxStreams * sharedAddressStreams})
		}
	}
	return l.openKeys(keys...)
}

// OpenStreamCtx is [Limiter.OpenStream] for a gRPC stream: it counts one
// more stream open for the call's client address against
// [Config.MaxStreams].
func (l *Limiter) OpenStreamCtx(ctx context.Context) (ok bool, release func()) {
	if l == nil || l.cfg.MaxStreams <= 0 {
		return true, func() {}
	}
	key, st := l.clientKey(ctx)
	return l.openKeys(streamKey{l.resolve(key, st), l.streamCap(st)})
}

// streamKey is a key open streams are counted under, and its cap.
type streamKey struct {
	key string
	cap int
}

// openKeys admits a stream when every key is below its cap, counting it
// under each; release undoes that once.
func (l *Limiter) openKeys(keys ...streamKey) (bool, func()) {
	if len(keys) == 0 {
		return true, func() {}
	}
	l.streamsMu.Lock()
	defer l.streamsMu.Unlock()
	if l.streams == nil {
		l.streams = make(map[string]int)
	}
	for _, k := range keys {
		if l.streams[k.key] >= k.cap {
			return false, func() {}
		}
	}
	for _, k := range keys {
		l.streams[k.key]++
	}
	var once sync.Once
	return true, func() {
		once.Do(func() {
			l.streamsMu.Lock()
			defer l.streamsMu.Unlock()
			for _, k := range keys {
				if l.streams[k.key]--; l.streams[k.key] <= 0 {
					delete(l.streams, k.key)
				}
			}
		})
	}
}

// AllowPrincipal reports whether the authenticated caller principal may make
// a call costing cost tokens, spending them when it may. When it may not,
// retryAfter is how long until the bucket holds cost tokens again.
//
// A nil limiter, an empty principal (a caller the auth method answered
// without an id) and a cost <= 0 (an exempt method) are admitted without
// spending. A cost above the burst could never be paid; it is charged as the
// whole burst instead, and said once, so a deployment that lowered the burst
// below a method's declared cost slows that method rather than refusing it
// for ever.
func (l *Limiter) AllowPrincipal(principal string, cost int) (ok bool, retryAfter time.Duration) {
	if l.rateOff() || principal == "" || cost <= 0 {
		return true, 0
	}
	if cost > l.cfg.Burst {
		if _, logged := offLogged.LoadOrStore("principal-cost-over-burst", true); !logged {
			log.Printf("ratelimit: a method costs %d tokens, above the per-principal burst %d — it is charged the burst", cost, l.cfg.Burst)
		}
		cost = l.cfg.Burst
	}
	return l.bucketFor("p:"+principal).takeN(l.now(), l.perSec, l.cfg.Burst, float64(cost))
}

// takeN spends n tokens if they are there, atomically; otherwise it reports
// how long until they will be.
func (b *bucket) takeN(now time.Time, perSec float64, burst int, n float64) (bool, time.Duration) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.refillLocked(now, perSec, burst)
	if b.tokens < n {
		wait := (n - b.tokens) / perSec
		return false, time.Duration(math.Ceil(wait)) * time.Second
	}
	b.tokens -= n
	return true, 0
}
