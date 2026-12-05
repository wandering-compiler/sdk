package migrate

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	applyfetchpb "github.com/wandering-compiler/sdk/go/pb/applyfetch"
)

// lostMidBodyFake models a lock held on a connection of its own (MySQL's
// GET_LOCK session) that is lost WHILE a body runs on the pool: the heartbeat
// gave up, the server freed the lock, another run may already hold it. The
// body itself does not notice — it runs on a healthy connection — so the
// only thing that can stop it is the lock saying it is lost.
type lostMidBodyFake struct {
	covFake
	lost     chan struct{}
	once     sync.Once
	bodyCtxs []error
}

func (f *lostMidBodyFake) AcquireRunLock(context.Context) (RunLock, error) {
	return lostMidBodyLock{f}, nil
}

// Apply loses the lock as the first body starts and then runs as a slow
// statement would: until the statement finishes (2 s) or its context ends.
func (f *lostMidBodyFake) Apply(ctx context.Context, m *applyfetchpb.Migration) error {
	f.applied = append(f.applied, m.GetId())
	f.once.Do(func() { close(f.lost) })
	select {
	case <-ctx.Done():
		f.bodyCtxs = append(f.bodyCtxs, ctx.Err())
		return ctx.Err()
	case <-time.After(2 * time.Second):
		f.bodyCtxs = append(f.bodyCtxs, nil)
		return nil
	}
}

type lostMidBodyLock struct{ f *lostMidBodyFake }

func (l lostMidBodyLock) Release(context.Context) error {
	select {
	case <-l.f.lost:
		return fmt.Errorf("%w: the lock session ended mid-run", ErrLockLost)
	default:
		return nil
	}
}

func (l lostMidBodyLock) Check(context.Context) error {
	select {
	case <-l.f.lost:
		return fmt.Errorf("%w: the lock session ended", ErrLockLost)
	default:
		return nil
	}
}

func (l lostMidBodyLock) Lost() <-chan struct{} { return l.f.lost }

// A lock that knows it is lost stops the body IN FLIGHT, not only the next
// migration: the run's context for everything written under the lock ends
// the moment the lock says so. Before, the body ran on to its end while
// another run applied under the lock it had taken over.
func TestRun_ALockThatSignalsLossCancelsTheBodyInFlight(t *testing.T) {
	dir, tg := twoMigrations(t)
	fake := &lostMidBodyFake{lost: make(chan struct{})}
	err := Run(context.Background(), Config{
		Targets: tg, MigrationsDir: dir,
		ApplierFor: func(string) (Applier, error) { return fake, nil },
	})
	if !errors.Is(err, ErrLockLost) {
		t.Fatalf("Run = %v, want an error wrapping ErrLockLost", err)
	}
	if len(fake.bodyCtxs) != 1 || fake.bodyCtxs[0] == nil {
		t.Fatalf("body contexts = %v; the body ran to its end after the lock said it was lost", fake.bodyCtxs)
	}
	if len(fake.applied) != 1 {
		t.Fatalf("applied %v; a migration started after the lock was lost", fake.applied)
	}
}

// The neighbour: a lock that signals loss but never loses it leaves the run
// alone.
func TestRun_ALockThatNeverSignalsLossAppliesEverything(t *testing.T) {
	dir, tg := twoMigrations(t)
	fake := &quietLossFake{lost: make(chan struct{})}
	if err := Run(context.Background(), Config{
		Targets: tg, MigrationsDir: dir,
		ApplierFor: func(string) (Applier, error) { return fake, nil },
	}); err != nil {
		t.Fatalf("Run = %v", err)
	}
	if len(fake.applied) != 2 {
		t.Fatalf("applied %v, want both", fake.applied)
	}
}

type quietLossFake struct {
	covFake
	lost chan struct{}
}

func (f *quietLossFake) AcquireRunLock(context.Context) (RunLock, error) {
	return quietLossLock{f}, nil
}

type quietLossLock struct{ f *quietLossFake }

func (quietLossLock) Release(context.Context) error { return nil }
func (quietLossLock) Check(context.Context) error   { return nil }
func (l quietLossLock) Lost() <-chan struct{}       { return l.f.lost }
