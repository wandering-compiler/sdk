//go:build !race

package sqltx_test

import (
	"context"
	"database/sql"
	"fmt"
	"runtime"
	"testing"

	"github.com/wandering-compiler/sdk/go/lib/pgdriver"
	"github.com/wandering-compiler/sdk/go/service/tx/sqltx"
	"github.com/wandering-compiler/sdk/go/service/tx/txregistry"
)

// legacyCreate is the frame the generator emitted before this package: adopt
// or BeginTx, the statement on the *sql.Tx, Commit, a deferred Rollback.
func legacyCreate(ctx context.Context, reg txregistry.Registry, db *sql.DB) error {
	var tx *sql.Tx
	var ownsTx bool
	adopted, didAdopt, release, err := txregistry.AdoptTx(ctx, reg, "main")
	if err != nil {
		return err
	}
	defer release()
	if didAdopt {
		tx = adopted
	} else {
		fresh, err := db.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		tx = fresh
		ownsTx = true
	}
	defer func() {
		if ownsTx {
			_ = tx.Rollback()
		}
	}()
	if err := func() error {
		conn := tx
		rows, err := conn.QueryContext(ctx, "INSERT a")
		if err != nil {
			return err
		}
		defer func() { _ = rows.Close() }()
		var id int64
		if !rows.Next() {
			return sql.ErrNoRows
		}
		if err := rows.Scan(&id); err != nil {
			return err
		}
		return rows.Err()
	}(); err != nil {
		return err
	}
	if ownsTx {
		return tx.Commit()
	}
	return nil
}

// create is the same method on the generated frame of this package.
func create(ctx context.Context, reg txregistry.Registry, db *sql.DB, mode sqltx.Mode) error {
	var tx sqltx.Tx
	if err := tx.Adopt(ctx, reg, "main", sql.LevelDefault); err != nil {
		return err
	}
	defer tx.End()
	if err := tx.Begin(db, mode); err != nil {
		return err
	}
	if err := func() error {
		conn := &tx
		rows, err := conn.QueryContext(ctx, "INSERT a")
		if err != nil {
			return err
		}
		defer func() { _ = rows.Close() }()
		var id int64
		if !rows.Next() {
			return sql.ErrNoRows
		}
		if err := rows.Scan(&id); err != nil {
			return err
		}
		return rows.Err()
	}(); err != nil {
		return err
	}
	return tx.Commit()
}

// allocsPerCreate is testing.AllocsPerRun over f, each run ending only when
// the goroutines it started have exited.
//
// database/sql starts a goroutine per transaction (Tx.awaitDone) and per
// Rows read inside one (Rows.awaitDone); a driver may start its own (pgx's
// context watcher). Each exits only after Commit or Rollback cancels the
// context it waits on, and then has to be scheduled. `go` takes a dead
// goroutine from the runtime's free list when there is one and allocates a
// new g otherwise, and whether a watcher reached its wait before the
// cancellation decides whether the context's Done channel was made at all.
// Both followed the scheduler, not the code: the legacy and Multi frames
// swung between 17, 19 and 22, which made "Multi allocates no more than
// legacy" fail at random. Waiting for
// them makes every run start from the same free list; AllocsPerRun holds
// GOMAXPROCS at 1, so Gosched hands the processor to exactly those
// watchers. What is measured is unchanged: the frame and the driver, every
// allocation of theirs counted; only the scheduler's timing is out.
func allocsPerCreate(t *testing.T, f func() error) float64 {
	t.Helper()
	base := runtime.NumGoroutine()
	return testing.AllocsPerRun(200, func() {
		if err := f(); err != nil {
			t.Fatal(err)
		}
		for i := 0; runtime.NumGoroutine() > base; i++ {
			if i == 100_000 {
				t.Fatalf("%d goroutines still running after a create, %d before", runtime.NumGoroutine(), base)
			}
			runtime.Gosched()
		}
	})
}

// Single drops BEGIN / COMMIT from a one-row INSERT … RETURNING, and with
// them database/sql's per-transaction allocations (the *sql.Tx, its
// cancellation watcher, the driver tx). The frame itself allocates nothing
// over the legacy one.
//
// Measured over the recording driver (its own allocations are in every
// number): legacy 18, Multi 18, Single 8 — the ceilings below.
func TestAllocs_SingleCreate(t *testing.T) {
	db, r := openRecorder(t)
	r.quiet.Store(true)
	ctx := context.Background()
	legacy := allocsPerCreate(t, func() error { return legacyCreate(ctx, nil, db) })
	multi := allocsPerCreate(t, func() error { return create(ctx, nil, db, sqltx.Multi) })
	single := allocsPerCreate(t, func() error { return create(ctx, nil, db, sqltx.Single) })
	t.Logf("allocs per create: legacy %v, Multi %v, Single %v", legacy, multi, single)
	if multi > legacy {
		t.Errorf("the Multi frame allocates %v, the legacy frame %v: the library must cost nothing", multi, legacy)
	}
	const multiCeiling, singleCeiling = 18, 8
	if multi > multiCeiling {
		t.Errorf("a Multi create allocates %v, ceiling %d", multi, multiCeiling)
	}
	if single > singleCeiling {
		t.Errorf("a Single create allocates %v, ceiling %d", single, singleCeiling)
	}
	if single >= legacy {
		t.Errorf("Single (%v) saves nothing over the legacy frame (%v)", single, legacy)
	}
}

// The same comparison on a real PostgreSQL through the SDK driver
// (lib/pgdriver, over pgx): what a Single create saves in a deployment. Logged for the record; asserted only as
// "Single allocates less", because the driver's own count is not this
// package's to pin.
func TestAllocs_SingleCreate_LivePostgres(t *testing.T) {
	l := openPostgres(t, pgdriver.DriverName)
	ctx := context.Background()
	n := 0
	measure := func(mode string) float64 {
		return allocsPerCreate(t, func() error {
			n++
			name := fmt.Sprint(mode, n)
			switch mode {
			case "legacy":
				return legacyCreateLive(ctx, l, name)
			case "single":
				return method(ctx, nil, l.db, sql.LevelDefault, sqltx.Single, func(conn *sqltx.Tx) error { return l.create(ctx, conn, name) })
			default:
				return method(ctx, nil, l.db, sql.LevelDefault, sqltx.Multi, func(conn *sqltx.Tx) error { return l.create(ctx, conn, name) })
			}
		})
	}
	legacy, multi, single := measure("legacy"), measure("multi"), measure("single")
	t.Logf("allocs per create on PostgreSQL: legacy %v, Multi %v, Single %v", legacy, multi, single)
	if single >= legacy {
		t.Errorf("Single (%v) saves nothing over the legacy frame (%v)", single, legacy)
	}
}

func legacyCreateLive(ctx context.Context, l liveDB, name string) error {
	tx, err := l.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if err := func() error {
		rows, err := tx.QueryContext(ctx, l.insert, name)
		if err != nil {
			return err
		}
		defer func() { _ = rows.Close() }()
		var id int64
		for rows.Next() {
			if err := rows.Scan(&id); err != nil {
				return err
			}
		}
		return rows.Err()
	}(); err != nil {
		return err
	}
	return tx.Commit()
}
