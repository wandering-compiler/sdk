package mysql_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/wandering-compiler/sdk/go/tooling/migrate"
	"github.com/wandering-compiler/sdk/go/tooling/migrate/internal/mysql"
)

// A Check asked on a context the caller already ended (a run's --timeout
// between migrations, a cancelled run) learns nothing about the lock session:
// it must not say the lock is lost, and Lost must stay open, because the
// session still holds it. The neighbour: the same lock, asked on a live
// context, answers that it holds the lock.
func TestRunLock_CheckOnAnEndedContextIsNotALoss_Live(t *testing.T) {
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
	defer func() { _ = rl.Release(context.Background()) }()
	cl, ok := rl.(migrate.CheckedRunLock)
	if !ok {
		t.Fatalf("the MySQL run lock (%T) has no Check", rl)
	}
	ls, ok := rl.(migrate.LossSignalingRunLock)
	if !ok {
		t.Fatalf("the MySQL run lock (%T) cannot signal a loss", rl)
	}

	ended, endIt := context.WithCancel(ctx)
	endIt()
	err = cl.Check(ended)
	if err == nil {
		t.Fatal("Check on an ended context answered nil")
	}
	if errors.Is(err, migrate.ErrLockLost) {
		t.Errorf("Check on an ended context said the lock is lost: %v", err)
	}
	if !errors.Is(err, context.Canceled) {
		t.Errorf("Check on an ended context = %v, want the caller's context.Canceled", err)
	}
	select {
	case <-ls.Lost():
		t.Fatal("Lost() closed by a Check whose caller had ended; the session still holds the lock")
	case <-time.After(200 * time.Millisecond):
	}

	if err := cl.Check(ctx); err != nil {
		t.Fatalf("Check on a live context: %v", err)
	}
}
