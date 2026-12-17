package sqltx_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"testing"

	"google.golang.org/grpc/metadata"

	"github.com/wandering-compiler/sdk/go/internal/callmeta/callmetatest"
	"github.com/wandering-compiler/sdk/go/service/tx/sqltx"
	"github.com/wandering-compiler/sdk/go/service/tx/txregistry"
)

// method is the frame the storage generator emits around a mutation body
// (generate.wrapMethodBody), with the body passed in: adopt, Begin, the
// body on `conn`, Commit. A panic in the body is recovered here the way the
// generated handler's RecoverPanic does.
func method(ctx context.Context, reg txregistry.Registry, db *sql.DB, level sql.IsolationLevel, mode sqltx.Mode, body func(conn *sqltx.Tx) error) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("panic: %v", r)
		}
	}()
	var tx sqltx.Tx
	if err := tx.Adopt(ctx, reg, "main", level); err != nil {
		return fmt.Errorf("adoption: %w", err)
	}
	defer tx.End()
	if err := tx.Begin(db, mode); err != nil {
		return err
	}
	if err := func() error {
		conn := &tx
		return body(conn)
	}(); err != nil {
		return err
	}
	return tx.Commit()
}

func insert(ctx context.Context, conn *sqltx.Tx, q string) error {
	rows, err := conn.QueryContext(ctx, q)
	if err != nil {
		return err
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
	}
	return rows.Err()
}

func TestMulti_OwnsTheTransaction(t *testing.T) {
	db, r := openRecorder(t)
	ctx := context.Background()
	hooks := 0
	err := method(ctx, nil, db, sql.LevelDefault, sqltx.Multi, func(conn *sqltx.Tx) error {
		conn.OnCommit(func() { hooks++ })
		if err := insert(ctx, conn, "INSERT a"); err != nil {
			return err
		}
		_, err := conn.ExecContext(ctx, "INSERT b")
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	if got, want := r.events(), "begin,tx:INSERT a,tx:INSERT b,commit"; got != want {
		t.Errorf("events = %q, want %q", got, want)
	}
	if hooks != 1 {
		t.Errorf("hook ran %d times, want once after the commit", hooks)
	}
}

func TestMulti_ErrorRollsBackAndRunsNoHook(t *testing.T) {
	db, r := openRecorder(t)
	ctx := context.Background()
	hooks := 0
	err := method(ctx, nil, db, sql.LevelDefault, sqltx.Multi, func(conn *sqltx.Tx) error {
		conn.OnCommit(func() { hooks++ })
		if _, err := conn.ExecContext(ctx, "INSERT a"); err != nil {
			return err
		}
		_, err := conn.ExecContext(ctx, "FAIL b")
		return err
	})
	if err == nil {
		t.Fatal("want the statement's error")
	}
	if got, want := r.events(), "begin,tx:INSERT a,tx:FAIL b,rollback"; got != want {
		t.Errorf("events = %q, want %q", got, want)
	}
	if hooks != 0 {
		t.Errorf("hook ran %d times after a failure", hooks)
	}
}

func TestMulti_PanicRollsBackAndRunsNoHook(t *testing.T) {
	db, r := openRecorder(t)
	ctx := context.Background()
	hooks := 0
	err := method(ctx, nil, db, sql.LevelDefault, sqltx.Multi, func(conn *sqltx.Tx) error {
		conn.OnCommit(func() { hooks++ })
		if _, err := conn.ExecContext(ctx, "INSERT a"); err != nil {
			return err
		}
		panic("boom")
	})
	if err == nil || err.Error() != "panic: boom" {
		t.Fatalf("err = %v, want the recovered panic", err)
	}
	if got, want := r.events(), "begin,tx:INSERT a,rollback"; got != want {
		t.Errorf("events = %q, want %q", got, want)
	}
	if hooks != 0 {
		t.Errorf("hook ran %d times after a panic", hooks)
	}
}

func TestMulti_FailedCommitRunsNoHook(t *testing.T) {
	db, r := openRecorder(t)
	r.failCommit.Store(true)
	ctx := context.Background()
	hooks := 0
	err := method(ctx, nil, db, sql.LevelDefault, sqltx.Multi, func(conn *sqltx.Tx) error {
		conn.OnCommit(func() { hooks++ })
		_, err := conn.ExecContext(ctx, "INSERT a")
		return err
	})
	if err == nil {
		t.Fatal("want the commit's error")
	}
	if got, want := r.events(), "begin,tx:INSERT a,commit-failed"; got != want {
		t.Errorf("events = %q, want %q", got, want)
	}
	if hooks != 0 {
		t.Errorf("hook ran %d times after a failed commit", hooks)
	}
}

func TestSingle_RunsOnThePoolWithoutBeginOrCommit(t *testing.T) {
	db, r := openRecorder(t)
	ctx := context.Background()
	hooks := 0
	err := method(ctx, nil, db, sql.LevelDefault, sqltx.Single, func(conn *sqltx.Tx) error {
		conn.OnCommit(func() { hooks++ })
		return insert(ctx, conn, "INSERT a")
	})
	if err != nil {
		t.Fatal(err)
	}
	if got, want := r.events(), "pool:INSERT a"; got != want {
		t.Errorf("events = %q, want %q", got, want)
	}
	if hooks != 1 {
		t.Errorf("hook ran %d times, want once after the statement", hooks)
	}
}

func TestSingle_EveryStatementKindRunsOnThePool(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name string
		run  func(conn *sqltx.Tx) error
	}{
		{"query", func(conn *sqltx.Tx) error { return insert(ctx, conn, "S") }},
		{"exec", func(conn *sqltx.Tx) error { _, err := conn.ExecContext(ctx, "S"); return err }},
		{"queryrow", func(conn *sqltx.Tx) error { var id int64; return conn.QueryRowContext(ctx, "S").Scan(&id) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, r := openRecorder(t)
			if err := method(ctx, nil, db, sql.LevelDefault, sqltx.Single, tc.run); err != nil {
				t.Fatal(err)
			}
			if got := r.events(); got != "pool:S" {
				t.Errorf("events = %q, want pool:S", got)
			}
		})
	}
}

// The guard: a second statement in Single mode does not run, whichever
// method issues it, and the method cannot commit — even one that ignored
// the refusal.
func TestSingle_RefusesASecondStatement(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name   string
		second func(conn *sqltx.Tx) error
	}{
		{"query", func(conn *sqltx.Tx) error { return insert(ctx, conn, "INSERT b") }},
		{"exec", func(conn *sqltx.Tx) error { _, err := conn.ExecContext(ctx, "INSERT b"); return err }},
		{"queryrow", func(conn *sqltx.Tx) error { var id int64; return conn.QueryRowContext(ctx, "INSERT b").Scan(&id) }},
		{"queryrow-err", func(conn *sqltx.Tx) error { return conn.QueryRowContext(ctx, "INSERT b").Err() }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, r := openRecorder(t)
			hooks := 0
			var refusal error
			err := method(ctx, nil, db, sql.LevelDefault, sqltx.Single, func(conn *sqltx.Tx) error {
				conn.OnCommit(func() { hooks++ })
				if _, err := conn.ExecContext(ctx, "INSERT a"); err != nil {
					return err
				}
				refusal = tc.second(conn)
				return nil // a body that ignores the refusal still cannot commit
			})
			if !errors.Is(refusal, sqltx.ErrSecondStatement) {
				t.Errorf("second statement: err = %v, want ErrSecondStatement", refusal)
			}
			if !errors.Is(err, sqltx.ErrSecondStatement) {
				t.Errorf("method: err = %v, want ErrSecondStatement from Commit", err)
			}
			if got, want := r.events(), "pool:INSERT a"; got != want {
				t.Errorf("events = %q, want %q (the second statement must not run)", got, want)
			}
			if hooks != 0 {
				t.Errorf("hook ran %d times after a refusal", hooks)
			}
		})
	}
}

func TestSingle_FailedStatementRunsNoHook(t *testing.T) {
	db, r := openRecorder(t)
	ctx := context.Background()
	hooks := 0
	err := method(ctx, nil, db, sql.LevelDefault, sqltx.Single, func(conn *sqltx.Tx) error {
		conn.OnCommit(func() { hooks++ })
		_, err := conn.ExecContext(ctx, "FAIL a")
		return err
	})
	if err == nil {
		t.Fatal("want the statement's error")
	}
	if got := r.events(); got != "pool:FAIL a" {
		t.Errorf("events = %q", got)
	}
	if hooks != 0 {
		t.Errorf("hook ran %d times after a failure", hooks)
	}
}

func TestSingle_PanicRunsNoHook(t *testing.T) {
	db, _ := openRecorder(t)
	ctx := context.Background()
	hooks := 0
	err := method(ctx, nil, db, sql.LevelDefault, sqltx.Single, func(conn *sqltx.Tx) error {
		conn.OnCommit(func() { hooks++ })
		panic("boom")
	})
	if err == nil {
		t.Fatal("want the recovered panic")
	}
	if hooks != 0 {
		t.Errorf("hook ran %d times after a panic", hooks)
	}
}

// A declared isolation level is a property of a transaction: an
// autocommitted statement runs at the connection's default, so Single gives
// way to a real transaction.
func TestSingle_DeclaredIsolationKeepsTheTransaction(t *testing.T) {
	db, r := openRecorder(t)
	ctx := context.Background()
	err := method(ctx, nil, db, sql.LevelSerializable, sqltx.Single, func(conn *sqltx.Tx) error {
		return insert(ctx, conn, "INSERT a")
	})
	if err != nil {
		t.Fatal(err)
	}
	if got, want := r.events(), "begin-iso,tx:INSERT a,commit"; got != want {
		t.Errorf("events = %q, want %q", got, want)
	}
}

func adoptedCtx(t *testing.T, db *sql.DB) (*txregistry.Memory, string, context.Context) {
	t.Helper()
	reg := txregistry.NewMemory(map[string]*sql.DB{"main": db})
	id, err := reg.Begin(context.Background(), txregistry.BeginOptions{ConnectionName: "main"})
	if err != nil {
		t.Fatal(err)
	}
	ctx := callmetatest.NewIncomingContext(context.Background(), metadata.Pairs(txregistry.HeaderName, id))
	return reg, id, ctx
}

// An adopted transaction is never shortened: the statement runs in it, the
// method neither commits nor rolls it back, and the hooks wait for the
// owner's commit.
func TestAdopted_RunsInTheCallersTransaction(t *testing.T) {
	for _, mode := range []sqltx.Mode{sqltx.Multi, sqltx.Single} {
		t.Run(fmt.Sprint(mode), func(t *testing.T) {
			db, r := openRecorder(t)
			reg, id, ctx := adoptedCtx(t, db)
			hooks := 0
			err := method(ctx, reg, db, sql.LevelDefault, mode, func(conn *sqltx.Tx) error {
				conn.OnCommit(func() { hooks++ })
				return insert(ctx, conn, "INSERT a")
			})
			if err != nil {
				t.Fatal(err)
			}
			if got, want := r.events(), "begin,tx:INSERT a"; got != want {
				t.Errorf("events = %q, want %q", got, want)
			}
			if hooks != 0 {
				t.Fatalf("hook ran before the owner committed")
			}
			if err := reg.Commit(context.Background(), id); err != nil {
				t.Fatalf("owner Commit: %v (was the lease released?)", err)
			}
			if hooks != 1 {
				t.Errorf("hook ran %d times, want once after the owner's commit", hooks)
			}
		})
	}
}

func TestAdopted_OwnerRollbackRunsNoHook(t *testing.T) {
	db, _ := openRecorder(t)
	reg, id, ctx := adoptedCtx(t, db)
	hooks := 0
	if err := method(ctx, reg, db, sql.LevelDefault, sqltx.Single, func(conn *sqltx.Tx) error {
		conn.OnCommit(func() { hooks++ })
		return insert(ctx, conn, "INSERT a")
	}); err != nil {
		t.Fatal(err)
	}
	if err := reg.Rollback(context.Background(), id); err != nil {
		t.Fatal(err)
	}
	if hooks != 0 {
		t.Errorf("hook ran %d times after the owner rolled back", hooks)
	}
}

func TestAdopted_ErrorLeavesTheTransactionToItsOwner(t *testing.T) {
	db, r := openRecorder(t)
	reg, id, ctx := adoptedCtx(t, db)
	err := method(ctx, reg, db, sql.LevelDefault, sqltx.Multi, func(conn *sqltx.Tx) error {
		_, err := conn.ExecContext(ctx, "FAIL a")
		return err
	})
	if err == nil {
		t.Fatal("want the statement's error")
	}
	if got, want := r.events(), "begin,tx:FAIL a"; got != want {
		t.Errorf("events = %q, want %q (no rollback of a transaction the method does not own)", got, want)
	}
	if err := reg.Rollback(context.Background(), id); err != nil {
		t.Fatal(err)
	}
}

func TestAdopted_SingleStillRefusesASecondStatement(t *testing.T) {
	db, r := openRecorder(t)
	reg, id, ctx := adoptedCtx(t, db)
	err := method(ctx, reg, db, sql.LevelDefault, sqltx.Single, func(conn *sqltx.Tx) error {
		if _, err := conn.ExecContext(ctx, "INSERT a"); err != nil {
			return err
		}
		_, err := conn.ExecContext(ctx, "INSERT b")
		return err
	})
	if !errors.Is(err, sqltx.ErrSecondStatement) {
		t.Fatalf("err = %v, want ErrSecondStatement", err)
	}
	if got, want := r.events(), "begin,tx:INSERT a"; got != want {
		t.Errorf("events = %q, want %q", got, want)
	}
	_ = reg.Rollback(context.Background(), id)
}

func TestAdoption_UnknownIDRunsNothing(t *testing.T) {
	db, r := openRecorder(t)
	reg := txregistry.NewMemory(map[string]*sql.DB{"main": db})
	ctx := callmetatest.NewIncomingContext(context.Background(), metadata.Pairs(txregistry.HeaderName, "no-such-tx"))
	err := method(ctx, reg, db, sql.LevelDefault, sqltx.Single, func(conn *sqltx.Tx) error {
		t.Error("the body ran after a failed adoption")
		return nil
	})
	if !errors.Is(err, txregistry.ErrUnknownTxID) {
		t.Fatalf("err = %v, want ErrUnknownTxID", err)
	}
	if got := r.events(); got != "" {
		t.Errorf("events = %q, want none", got)
	}
}

func TestAdoption_WeakerTransactionIsRefused(t *testing.T) {
	db, _ := openRecorder(t)
	reg, id, ctx := adoptedCtx(t, db) // begun at the default level
	err := method(ctx, reg, db, sql.LevelSerializable, sqltx.Multi, func(conn *sqltx.Tx) error {
		t.Error("the body ran in a weaker transaction")
		return nil
	})
	if !errors.Is(err, txregistry.ErrIsolationTooWeak) {
		t.Fatalf("err = %v, want ErrIsolationTooWeak", err)
	}
	// The lease was released: the owner can still finish.
	if err := reg.Rollback(context.Background(), id); err != nil {
		t.Fatal(err)
	}
}

func TestHooks_APanickingHookDoesNotStopTheRest(t *testing.T) {
	db, _ := openRecorder(t)
	ctx := context.Background()
	var order []int
	err := method(ctx, nil, db, sql.LevelDefault, sqltx.Single, func(conn *sqltx.Tx) error {
		conn.OnCommit(func() { order = append(order, 1) })
		conn.OnCommit(func() { panic("hook") })
		conn.OnCommit(func() { order = append(order, 3) })
		return insert(ctx, conn, "INSERT a")
	})
	if err != nil {
		t.Fatalf("a hook's panic turned a committed write into %v", err)
	}
	if fmt.Sprint(order) != "[1 3]" {
		t.Errorf("hooks ran %v, want [1 3]", order)
	}
}

func TestFrame_Misuse(t *testing.T) {
	db, _ := openRecorder(t)
	ctx := context.Background()
	var tx sqltx.Tx
	if err := tx.Adopt(ctx, nil, "main", sql.LevelDefault); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.ExecContext(ctx, "INSERT a"); err == nil {
		t.Error("a statement before Begin ran")
	}
	if err := tx.Begin(db, sqltx.Multi); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); !errors.Is(err, sql.ErrTxDone) {
		t.Errorf("second Commit: %v, want sql.ErrTxDone", err)
	}
	if _, err := tx.ExecContext(ctx, "INSERT a"); !errors.Is(err, sql.ErrTxDone) {
		t.Errorf("statement after Commit: %v, want sql.ErrTxDone", err)
	}
	tx.End()
	tx.End()
}
