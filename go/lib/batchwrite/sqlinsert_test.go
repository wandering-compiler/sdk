package batchwrite

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wandering-compiler/sdk/go/lib/pgdriver"
	_ "modernc.org/sqlite"

	"github.com/wandering-compiler/sdk/go/lib/dqlbind"
)

// The SQLInsert flush against a real SQLite, and against PostgreSQL when
// W17_PG_DSN names one: idempotent retries, a conflicting retry answered
// with the database's own unique violation, two rows of one batch with one
// id, and a constraint error isolated to its own caller.

type dialectCase struct {
	name   string
	db     *sql.DB
	insert string
	same   string
	expand func(string, int, int) (string, error)
	unique func(error) bool
}

func sqliteCase(t *testing.T) dialectCase {
	t.Helper()
	db, err := sql.Open("sqlite", "file:"+t.Name()+"?mode=memory&cache=shared")
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = db.Close() })
	if _, err := db.Exec(`CREATE TABLE "readings" ("id" TEXT PRIMARY KEY, "sensor" TEXT NOT NULL, "value" INTEGER NOT NULL CHECK ("value" >= 0))`); err != nil {
		t.Fatal(err)
	}
	return dialectCase{
		name:   "sqlite",
		db:     db,
		insert: `INSERT INTO "readings" ("id", "sensor", "value") VALUES (?, ?, ?)`,
		same:   `SELECT 1 FROM "readings" WHERE "id" IS ? AND "sensor" IS ? AND "value" IS ?`,
		expand: dqlbind.ExpandValuesQMChecked,
		unique: func(err error) bool { return strings.Contains(err.Error(), "UNIQUE") },
	}
}

func pgCase(t *testing.T) (dialectCase, bool) {
	t.Helper()
	dsn := os.Getenv("W17_PG_DSN")
	if dsn == "" {
		return dialectCase{}, false
	}
	db, err := sql.Open(pgdriver.DriverName, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	table := fmt.Sprintf("batchwrite_%d", time.Now().UnixNano())
	if _, err := db.Exec(`CREATE TABLE "` + table + `" ("id" uuid PRIMARY KEY, "sensor" text NOT NULL, "value" bigint NOT NULL CHECK ("value" >= 0))`); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = db.Exec(`DROP TABLE "` + table + `"`) })
	return dialectCase{
		name:   "postgres",
		db:     db,
		insert: `INSERT INTO "` + table + `" ("id", "sensor", "value") VALUES ($1, $2, $3)`,
		same:   `SELECT 1 FROM "` + table + `" WHERE "id" IS NOT DISTINCT FROM $1 AND "sensor" IS NOT DISTINCT FROM $2 AND "value" IS NOT DISTINCT FROM $3`,
		expand: dqlbind.ExpandValuesPGChecked,
		unique: func(err error) bool { return strings.Contains(err.Error(), "23505") },
	}, true
}

func dialects(t *testing.T) []dialectCase {
	out := []dialectCase{sqliteCase(t)}
	if pg, ok := pgCase(t); ok {
		out = append(out, pg)
	}
	return out
}

func id(i int) string { return fmt.Sprintf("00000000-0000-4000-8000-%012d", i) }

func TestSQLInsert(t *testing.T) {
	for _, d := range dialects(t) {
		t.Run(d.name, func(t *testing.T) {
			flush := SQLInsert{DB: d.db, Insert: d.insert, Key: `"id"`, Same: d.same, TupleSize: 3, Expand: d.expand}.Flush
			b := New(Config{Method: "Readings.Record", MaxRows: 50, MaxWait: 20 * time.Millisecond, Writers: 2, TupleSize: 3, Flush: flush})
			defer func() { _ = b.Close(context.Background()) }()
			submit := func(rows ...[]any) []error {
				errs := make([]error, len(rows))
				var wg sync.WaitGroup
				for i, a := range rows {
					wg.Go(func() { errs[i] = b.Submit(context.Background(), Row{Key: a[0].(string), Args: a}) })
				}
				wg.Wait()
				return errs
			}

			// 1. A batch of good rows and one the CHECK refuses: only that
			// caller fails, every other row is written.
			var rows [][]any
			for i := range 40 {
				rows = append(rows, []any{id(i), "s1", int64(i)})
			}
			rows = append(rows, []any{id(99), "s1", int64(-1)})
			errs := submit(rows...)
			for i, err := range errs {
				if i == 40 {
					if err == nil {
						t.Fatal("the negative reading was written")
					}
					continue
				}
				if err != nil {
					t.Fatalf("row %d: %v", i, err)
				}
			}
			count(t, d, 40)

			// 2. Retries of written rows are answered success and write
			// nothing — on PostgreSQL also one spelling its uuid in upper
			// case, which the database returns in lower case.
			retry2 := id(2)
			if d.name == "postgres" {
				retry2 = strings.ToUpper(retry2)
			}
			errs = submit([]any{id(1), "s1", int64(1)}, []any{retry2, "s1", int64(2)})
			for _, err := range errs {
				if err != nil {
					t.Fatalf("identical retry: %v", err)
				}
			}
			count(t, d, 40)

			// 3. A retry with different values is the single-row method's
			// unique violation, and changes nothing.
			errs = submit([]any{id(3), "s1", int64(777)})
			if errs[0] == nil || !d.unique(errs[0]) {
				t.Fatalf("conflicting retry: %v, want the database's unique violation", errs[0])
			}
			var v int64
			if err := d.db.QueryRow(selectValue(d), id(3)).Scan(&v); err != nil || v != 3 {
				t.Fatalf("stored value %d (%v), want the original 3", v, err)
			}

			// 4. Two callers with one new id in one batch: identical values
			// both succeed; different values — exactly one is written.
			errs = submit([]any{id(500), "s2", int64(5)}, []any{id(500), "s2", int64(5)})
			if errs[0] != nil || errs[1] != nil {
				t.Fatalf("identical pair: %v", errs)
			}
			errs = submit([]any{id(501), "s2", int64(5)}, []any{id(501), "s2", int64(6)})
			if (errs[0] == nil) == (errs[1] == nil) {
				t.Fatalf("conflicting pair: %v — exactly one must be written", errs)
			}
			count(t, d, 42)
		})
	}
}

func selectValue(d dialectCase) string {
	table := d.insert[len(`INSERT INTO `):strings.Index(d.insert, " (")]
	if d.name == "postgres" {
		return `SELECT "value" FROM ` + table + ` WHERE "id" = $1`
	}
	return `SELECT "value" FROM ` + table + ` WHERE "id" = ?`
}

func count(t *testing.T, d dialectCase, want int) {
	t.Helper()
	table := d.insert[len(`INSERT INTO `):strings.Index(d.insert, " (")]
	var n int
	if err := d.db.QueryRow(`SELECT COUNT(*) FROM ` + table).Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n != want {
		t.Fatalf("%d rows stored, want %d", n, want)
	}
}
