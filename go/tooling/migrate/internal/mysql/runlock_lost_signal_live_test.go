package mysql_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/wandering-compiler/sdk/go/tooling/migrate"
	"github.com/wandering-compiler/sdk/go/tooling/migrate/internal/mysql"
)

// A beat that runs past its bound makes the driver close the lock session,
// and MySQL frees GET_LOCK with it: another applier can take the lock while
// this run's body goes on writing on the pool. The lock must SAY it is lost by
// the time anyone else can hold it, so the orchestrator can end the body
// (it runs everything under the lock on a context that ends with Lost).
func TestRunLock_ALostBeatStopsTheBody_Live(t *testing.T) {
	defer mysql.SetLockSessionTimingForTest(10*time.Minute, 300*time.Millisecond)()
	defer mysql.SetHeartbeatForTest("DO SLEEP(30)", time.Second)()
	dsn, _ := liveMySQL(t)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	a, err := mysql.New(ctx, dsn)
	if err != nil {
		t.Fatalf("New A: %v", err)
	}
	defer func() { _ = a.Close() }()
	b, err := mysql.New(ctx, dsn)
	if err != nil {
		t.Fatalf("New B: %v", err)
	}
	defer func() { _ = b.Close() }()

	rlA, err := a.AcquireRunLock(ctx)
	if err != nil {
		t.Fatalf("A AcquireRunLock: %v", err)
	}
	defer func() { _ = rlA.Release(context.Background()) }()
	took := time.Now()

	var rlB migrate.RunLock
	for rlB == nil {
		l, err := b.AcquireRunLock(ctx)
		switch {
		case err == nil:
			rlB = l
		case errors.Is(err, migrate.ErrLockHeld):
			time.Sleep(100 * time.Millisecond)
		default:
			t.Fatalf("B AcquireRunLock: %v", err)
		}
	}
	defer func() { _ = rlB.Release(context.Background()) }()
	t.Logf("MEASURED: B acquired the run lock %v after A took it; A has not released", time.Since(took))

	ls, ok := rlA.(migrate.LossSignalingRunLock)
	if !ok {
		t.Fatalf("A's lock (%T) cannot say it is lost: B holds the lock and A's body would run on unaware", rlA)
	}
	select {
	case <-ls.Lost():
	case <-time.After(2 * time.Second):
		t.Fatal("B holds the run lock and A's lock has not signalled the loss; A's body would go on writing")
	}
}

// The neighbour: a lock whose beats answer never signals a loss.
func TestRunLock_AHealthyLockNeverSignalsLoss_Live(t *testing.T) {
	defer mysql.SetLockSessionTimingForTest(10*time.Minute, 200*time.Millisecond)()
	dsn, _ := liveMySQL(t)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	a, err := mysql.New(ctx, dsn)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer func() { _ = a.Close() }()
	rl, err := a.AcquireRunLock(ctx)
	if err != nil {
		t.Fatalf("AcquireRunLock: %v", err)
	}
	ls, ok := rl.(migrate.LossSignalingRunLock)
	if !ok {
		t.Fatalf("lock %T cannot signal loss", rl)
	}
	select {
	case <-ls.Lost():
		t.Fatal("a healthy lock signalled a loss")
	case <-time.After(1500 * time.Millisecond):
	}
	if err := rl.Release(ctx); err != nil {
		t.Fatalf("Release: %v", err)
	}
	select {
	case <-ls.Lost():
		t.Fatal("a clean release signalled a loss")
	default:
	}
}
