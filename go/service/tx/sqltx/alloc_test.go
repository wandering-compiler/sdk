//go:build !race

package sqltx_test

import (
	"context"
	"database/sql"
	"fmt"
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

// Single drops BEGIN / COMMIT from a one-row INSERT … RETURNING, and with
// them database/sql's per-transaction allocations (the *sql.Tx, its
// cancellation watcher, the driver tx). The frame itself allocates nothing
// over the legacy one.
//
// Measured over the recording driver (its own allocations are in every
// number): legacy 19, Multi 19, Single 8 — the ceilings below.
func TestAllocs_SingleCreate(t *testing.T) {
	db, r := openRecorder(t)
	r.quiet.Store(true)
	ctx := context.Background()
	measure := func(f func() error) float64 {
		return testing.AllocsPerRun(200, func() {
			if err := f(); err != nil {
				t.Fatal(err)
			}
		})
	}
	legacy := measure(func() error { return legacyCreate(ctx, nil, db) })
	multi := measure(func() error { return create(ctx, nil, db, sqltx.Multi) })
	single := measure(func() error { return create(ctx, nil, db, sqltx.Single) })
	t.Logf("allocs per create: legacy %v, Multi %v, Single %v", legacy, multi, single)
	if multi > legacy {
		t.Errorf("the Multi frame allocates %v, the legacy frame %v: the library must cost nothing", multi, legacy)
	}
	const singleCeiling = 8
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
		return testing.AllocsPerRun(200, func() {
			n++
			name := fmt.Sprint(mode, n)
			var err error
			switch mode {
			case "legacy":
				err = legacyCreateLive(ctx, l, name)
			case "single":
				err = method(ctx, nil, l.db, sql.LevelDefault, sqltx.Single, func(conn *sqltx.Tx) error { return l.create(ctx, conn, name) })
			default:
				err = method(ctx, nil, l.db, sql.LevelDefault, sqltx.Multi, func(conn *sqltx.Tx) error { return l.create(ctx, conn, name) })
			}
			if err != nil {
				t.Fatal(err)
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
