package sqltx_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/metadata"
	_ "modernc.org/sqlite"

	"github.com/wandering-compiler/sdk/go/internal/callmeta/callmetatest"
	"github.com/wandering-compiler/sdk/go/lib/pgdriver"
	"github.com/wandering-compiler/sdk/go/service/tx/sqltx"
	"github.com/wandering-compiler/sdk/go/service/tx/txregistry"
)

// liveDB is one real database the frame is proven against: its pool, the
// INSERT … RETURNING the generator would emit for a one-row create, and the
// count of committed rows read on another connection.
type liveDB struct {
	db     *sql.DB
	insert string // one bind value: the row's name; RETURNING its id
}

func (l liveDB) count(t *testing.T) int {
	t.Helper()
	var n int
	if err := l.db.QueryRow("SELECT COUNT(*) FROM sqltx_live").Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func (l liveDB) create(ctx context.Context, conn *sqltx.Tx, name string) error {
	rows, err := conn.QueryContext(ctx, l.insert, name)
	if err != nil {
		return err
	}
	defer func() { _ = rows.Close() }()
	if !rows.Next() {
		if err := rows.Err(); err != nil {
			return err
		}
		return sql.ErrNoRows
	}
	var id int64
	if err := rows.Scan(&id); err != nil {
		return err
	}
	if rows.Next() {
		return errors.New("more than one row")
	}
	return rows.Err()
}

// openPostgres opens the server through driverName: the SDK driver generated
// code uses (lib/pgdriver) and pgx's own.
func openPostgres(t *testing.T, driverName string) liveDB {
	t.Helper()
	dsn := os.Getenv("W17_PG_DSN")
	if dsn == "" {
		if os.Getenv("W17_REQUIRE_LIVE_MIGRATOR") == "1" {
			t.Fatal("W17_REQUIRE_LIVE_MIGRATOR=1 but W17_PG_DSN is not set — refusing to skip-green")
		}
		t.Skip("W17_PG_DSN not set — live test skipped")
	}
	db, err := sql.Open(driverName, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	for _, q := range []string{
		"DROP TABLE IF EXISTS sqltx_live",
		"CREATE TABLE sqltx_live (id BIGSERIAL PRIMARY KEY, name TEXT NOT NULL UNIQUE)",
	} {
		if _, err := db.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() { _, _ = db.Exec("DROP TABLE IF EXISTS sqltx_live") })
	return liveDB{db: db, insert: "INSERT INTO sqltx_live (name) VALUES ($1) RETURNING id"}
}

func openSQLite(t *testing.T) liveDB {
	t.Helper()
	db, err := sql.Open("sqlite", "file:"+filepath.Join(t.TempDir(), "live.db")+"?_pragma=busy_timeout(5000)")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if _, err := db.Exec("CREATE TABLE sqltx_live (id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT NOT NULL UNIQUE)"); err != nil {
		t.Fatal(err)
	}
	return liveDB{db: db, insert: "INSERT INTO sqltx_live (name) VALUES (?) RETURNING id"}
}

func TestLive_Postgres(t *testing.T)    { runLive(t, openPostgres(t, pgdriver.DriverName)) }
func TestLive_PostgresPgx(t *testing.T) { runLive(t, openPostgres(t, "pgx")) }
func TestLive_SQLite(t *testing.T)      { runLive(t, openSQLite(t)) }

func runLive(t *testing.T, l liveDB) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	exec := func(conn *sqltx.Tx, q string) error {
		_, err := conn.ExecContext(ctx, q)
		return err
	}
	clear := func(t *testing.T) {
		t.Helper()
		if _, err := l.db.Exec("DELETE FROM sqltx_live"); err != nil {
			t.Fatal(err)
		}
	}

	t.Run("single create commits on its own", func(t *testing.T) {
		clear(t)
		hooks := 0
		err := method(ctx, nil, l.db, sql.LevelDefault, sqltx.Single, func(conn *sqltx.Tx) error {
			conn.OnCommit(func() { hooks++ })
			return l.create(ctx, conn, "a")
		})
		if err != nil {
			t.Fatal(err)
		}
		if n := l.count(t); n != 1 || hooks != 1 {
			t.Errorf("rows %d, hooks %d; want 1, 1", n, hooks)
		}
	})

	t.Run("single create that the database refuses writes nothing and runs no hook", func(t *testing.T) {
		clear(t)
		if err := method(ctx, nil, l.db, sql.LevelDefault, sqltx.Single, func(conn *sqltx.Tx) error {
			return l.create(ctx, conn, "dup")
		}); err != nil {
			t.Fatal(err)
		}
		hooks := 0
		err := method(ctx, nil, l.db, sql.LevelDefault, sqltx.Single, func(conn *sqltx.Tx) error {
			conn.OnCommit(func() { hooks++ })
			return l.create(ctx, conn, "dup")
		})
		if err == nil || !strings.Contains(strings.ToLower(err.Error()), "unique") {
			t.Fatalf("err = %v, want the unique violation", err)
		}
		if n := l.count(t); n != 1 || hooks != 0 {
			t.Errorf("rows %d, hooks %d; want 1, 0", n, hooks)
		}
	})

	t.Run("multi is atomic: a failing second statement takes the first with it", func(t *testing.T) {
		clear(t)
		err := method(ctx, nil, l.db, sql.LevelDefault, sqltx.Multi, func(conn *sqltx.Tx) error {
			if err := l.create(ctx, conn, "first"); err != nil {
				return err
			}
			if err := l.create(ctx, conn, "second"); err != nil {
				return err
			}
			return l.create(ctx, conn, "first") // unique violation
		})
		if err == nil {
			t.Fatal("want the unique violation")
		}
		if n := l.count(t); n != 0 {
			t.Errorf("%d rows survived a rolled-back method", n)
		}
	})

	t.Run("multi panic rolls back", func(t *testing.T) {
		clear(t)
		err := method(ctx, nil, l.db, sql.LevelDefault, sqltx.Multi, func(conn *sqltx.Tx) error {
			if err := l.create(ctx, conn, "a"); err != nil {
				return err
			}
			panic("boom")
		})
		if err == nil {
			t.Fatal("want the panic")
		}
		if n := l.count(t); n != 0 {
			t.Errorf("%d rows survived a panic", n)
		}
	})

	t.Run("single refuses a second statement and does not run it", func(t *testing.T) {
		clear(t)
		err := method(ctx, nil, l.db, sql.LevelDefault, sqltx.Single, func(conn *sqltx.Tx) error {
			if err := l.create(ctx, conn, "a"); err != nil {
				return err
			}
			return l.create(ctx, conn, "b")
		})
		if !errors.Is(err, sqltx.ErrSecondStatement) {
			t.Fatalf("err = %v, want ErrSecondStatement", err)
		}
		var names []string
		func() {
			rows, err := l.db.Query("SELECT name FROM sqltx_live")
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = rows.Close() }()
			for rows.Next() {
				var n string
				if err := rows.Scan(&n); err != nil {
					t.Fatal(err)
				}
				names = append(names, n)
			}
			if err := rows.Err(); err != nil {
				t.Fatal(err)
			}
		}()
		if fmt.Sprint(names) != "[a]" {
			t.Errorf("rows %v: the refused statement must not have run", names)
		}
	})

	t.Run("adopted: the owner's rollback discards the single statement", func(t *testing.T) {
		clear(t)
		reg := txregistry.NewMemory(map[string]*sql.DB{"main": l.db})
		id, err := reg.Begin(ctx, txregistry.BeginOptions{ConnectionName: "main"})
		if err != nil {
			t.Fatal(err)
		}
		actx := callmetatest.NewIncomingContext(ctx, metadata.Pairs(txregistry.HeaderName, id))
		hooks := 0
		if err := method(actx, reg, l.db, sql.LevelDefault, sqltx.Single, func(conn *sqltx.Tx) error {
			conn.OnCommit(func() { hooks++ })
			return l.create(actx, conn, "a")
		}); err != nil {
			t.Fatal(err)
		}
		if err := reg.Rollback(ctx, id); err != nil {
			t.Fatal(err)
		}
		if n := l.count(t); n != 0 || hooks != 0 {
			t.Errorf("rows %d, hooks %d after the owner's rollback; want 0, 0", n, hooks)
		}
	})

	t.Run("adopted: the owner's commit keeps it and runs the hook", func(t *testing.T) {
		clear(t)
		reg := txregistry.NewMemory(map[string]*sql.DB{"main": l.db})
		id, err := reg.Begin(ctx, txregistry.BeginOptions{ConnectionName: "main"})
		if err != nil {
			t.Fatal(err)
		}
		actx := callmetatest.NewIncomingContext(ctx, metadata.Pairs(txregistry.HeaderName, id))
		hooks := 0
		if err := method(actx, reg, l.db, sql.LevelDefault, sqltx.Single, func(conn *sqltx.Tx) error {
			conn.OnCommit(func() { hooks++ })
			return l.create(actx, conn, "a")
		}); err != nil {
			t.Fatal(err)
		}
		if hooks != 0 {
			t.Fatal("hook ran before the owner committed")
		}
		if err := reg.Commit(ctx, id); err != nil {
			t.Fatal(err)
		}
		if n := l.count(t); n != 1 || hooks != 1 {
			t.Errorf("rows %d, hooks %d after the owner's commit; want 1, 1", n, hooks)
		}
	})

	t.Run("exec in multi", func(t *testing.T) {
		clear(t)
		if err := method(ctx, nil, l.db, sql.LevelDefault, sqltx.Multi, func(conn *sqltx.Tx) error {
			if err := l.create(ctx, conn, "a"); err != nil {
				return err
			}
			return exec(conn, "DELETE FROM sqltx_live")
		}); err != nil {
			t.Fatal(err)
		}
		if n := l.count(t); n != 0 {
			t.Errorf("rows %d, want 0", n)
		}
	})
}
