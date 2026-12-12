package egress

import (
	"context"
	"errors"
	"net/http"
	"sync"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/wandering-compiler/sdk/go/lib/adaptive"
)

// DefaultMaxParallel is the ceiling of a destination's adaptive concurrency
// limit when the DSN sets no `max_parallel=`.
const DefaultMaxParallel = 64

// limiters holds one adaptive concurrency limit per destination host of a
// client: every HTTP attempt waits for a slot under its host's limit, and
// its outcome moves the limit (adaptive.Limiter). A dynamic client meets
// many hosts; at most maxTracked are held, and a new one beyond that drops
// another (its calls in flight finish on the limiter they hold; the next
// call to that host starts a fresh one).
type limiters struct {
	client string
	max    int
	target string

	mu    sync.Mutex
	hosts map[string]*adaptive.Limiter
}

// newLimiters is the client's limits for dsn, nil when `max_parallel=0`
// turns them off.
func newLimiters(client string, dsn *DSN) *limiters {
	if dsn.Unlimited {
		return nil
	}
	m := dsn.MaxParallel
	if m <= 0 {
		m = DefaultMaxParallel
	}
	return &limiters{client: client, max: m, target: dsn.LoadService, hosts: map[string]*adaptive.Limiter{}}
}

// forHost is host's limiter, created on first use.
func (l *limiters) forHost(host string) *adaptive.Limiter {
	l.mu.Lock()
	defer l.mu.Unlock()
	if lim := l.hosts[host]; lim != nil {
		return lim
	}
	if len(l.hosts) >= maxTracked {
		for h := range l.hosts {
			delete(l.hosts, h)
			break
		}
	}
	lim := adaptive.New(adaptive.Config{
		Name:   "egress " + l.client + " " + host,
		Max:    l.max,
		Target: l.target,
	})
	l.hosts[host] = lim
	return lim
}

var (
	// errOverloaded is what an attempt reports to its limit when the
	// upstream could not take it: unreachable, timed out, or 429/502/503/504.
	errOverloaded = status.Error(codes.Unavailable, "egress: upstream overloaded")
	// errOwnFailure is an attempt that failed for its own reasons (a 4xx,
	// a refusal before sending, an undecodable answer, the caller going
	// away): it says nothing about the upstream's load.
	errOwnFailure = errors.New("egress: the call's own failure")
)

// limitOutcome is the error an attempt reports to its limit (Token.Done):
// nil for an answer the upstream gave healthily, errOverloaded for a sign of
// overload, errOwnFailure for anything that says nothing about load.
func limitOutcome(code int, err error) error {
	var stopped stopError
	switch {
	case errors.As(err, &stopped):
		return errOwnFailure
	case err != nil && errors.Is(err, context.Canceled):
		return errOwnFailure
	case err != nil:
		if _, ok := status.FromError(err); ok {
			// Already a status (a response header that does not decode):
			// adaptive reads its code.
			return err
		}
		// A transport failure: a refused or reset connection, the
		// attempt's timeout.
		return errOverloaded
	case retryStatus(code):
		return errOverloaded
	case code < http.StatusBadRequest:
		return nil
	default:
		return errOwnFailure
	}
}
