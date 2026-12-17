package reqstate

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"
)

type otherKey struct{}

// The state is the context node that carries it: its own key answers the
// state, every other key, the deadline, Done and Err are its parent's.
func TestStateIsItsContextNode(t *testing.T) {
	parent := context.WithValue(context.Background(), otherKey{}, "v")
	st := New(parent)
	var ctx context.Context = st
	if From(ctx) != st {
		t.Fatal("From does not find the state")
	}
	if got := ctx.Value(otherKey{}); got != "v" {
		t.Fatalf("Value fall-through = %v", got)
	}
	if ctx.Value("missing") != nil {
		t.Fatal("a missing key answered")
	}
	if _, ok := ctx.Deadline(); ok || ctx.Done() != nil || ctx.Err() != nil {
		t.Fatal("a background parent's deadline/done/err not passed through")
	}
	if s := st.String(); !strings.Contains(s, "WithValue(reqstate.State)") || !strings.HasPrefix(s, "context.Background.WithValue") {
		t.Fatalf("String = %q", s)
	}
	// A nested state is found first; the outer one stays reachable through
	// nothing but its own chain.
	inner := New(ctx)
	if From(inner) != inner || From(st) != st {
		t.Fatal("nested states")
	}
}

// Cancellation and deadlines pass through the state both ways: a parent's
// cancel reaches a context derived from the state, a child's cancel stays
// in the child, and AfterFunc fires on the parent's cancel.
func TestStateCancellationAndDeadline(t *testing.T) {
	parent, cancel := context.WithCancelCause(context.Background())
	st := New(parent)
	child, childCancel := context.WithCancel(st)
	defer childCancel()
	timed, timedCancel := context.WithTimeout(st, time.Hour)
	defer timedCancel()
	if dl, ok := timed.Deadline(); !ok || time.Until(dl) < 59*time.Minute {
		t.Fatalf("WithTimeout over the state: deadline %v %v", dl, ok)
	}
	fired := make(chan struct{})
	stop := context.AfterFunc(st, func() { close(fired) })
	defer stop()

	// A child's own cancel does not reach the state or its parent.
	grand, grandCancel := context.WithCancel(child)
	grandCancel()
	<-grand.Done()
	if st.Err() != nil || child.Err() != nil {
		t.Fatal("a child's cancel reached its parent")
	}

	cause := errors.New("client went away")
	cancel(cause)
	for _, c := range []context.Context{st, child, timed} {
		select {
		case <-c.Done():
		case <-time.After(5 * time.Second):
			t.Fatalf("%v not cancelled with its parent", c)
		}
		if !errors.Is(c.Err(), context.Canceled) {
			t.Fatalf("%v: Err = %v", c, c.Err())
		}
		if got := context.Cause(c); got != cause {
			t.Fatalf("%v: Cause = %v", c, got)
		}
	}
	select {
	case <-fired:
	case <-time.After(5 * time.Second):
		t.Fatal("AfterFunc did not fire")
	}
	if From(child) != st || From(timed) != st {
		t.Fatal("a derived context lost the state")
	}
}

// A parent with a deadline: the state reports it, and a context derived
// from the state expires with it.
func TestStateParentDeadline(t *testing.T) {
	parent, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	st := New(parent)
	want, _ := parent.Deadline()
	if dl, ok := st.Deadline(); !ok || !dl.Equal(want) {
		t.Fatalf("Deadline = %v %v, want %v", dl, ok, want)
	}
	child, childCancel := context.WithCancel(st)
	defer childCancel()
	select {
	case <-child.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("the parent's deadline did not reach the child")
	}
	if !errors.Is(child.Err(), context.DeadlineExceeded) {
		t.Fatalf("Err = %v", child.Err())
	}
}

// With installs a state once: a state already in a chain is carried by a
// value node, never re-parented (no loop, the first chain intact).
func TestWithInstallsOnce(t *testing.T) {
	st := &State{}
	a := With(context.Background(), st)
	if a != context.Context(st) || From(a) != st {
		t.Fatal("With did not make the state its node")
	}
	b := With(context.WithValue(context.Background(), otherKey{}, 1), st)
	if b == context.Context(st) || From(b) != st || b.Value(otherKey{}) != 1 {
		t.Fatal("a second With re-parented the state")
	}
	if st.Value(otherKey{}) != nil {
		t.Fatal("the state's chain changed")
	}
	var zero State
	if zero.Value(otherKey{}) != nil || zero.Done() != nil || zero.Err() != nil || zero.Value(key{}) != &zero {
		t.Fatal("the zero state as a context")
	}
	for _, f := range []func(){func() { New(nil) }, func() { With(nil, &State{}) }} { //nolint:staticcheck // SA1012: nil is the case under test.
		func() {
			defer func() {
				if recover() == nil {
					t.Error("no panic on a nil parent")
				}
			}()
			f()
		}()
	}
}

// Installing the state is one allocation for the state and one for the
// request copy (a state and a context.WithValue node were two).
func TestOfAllocs(t *testing.T) {
	if raceEnabled {
		t.Skip("the race detector's instrumentation allocates")
	}
	r, _ := http.NewRequest(http.MethodGet, "http://x/", nil)
	if got := testing.AllocsPerRun(200, func() { _, _ = Of(r) }); got != 2 {
		t.Fatalf("Of: %v allocs, want 2", got)
	}
}
