package dqlbind

import (
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/wandering-compiler/sdk/go/lib/pgdriver"
	"google.golang.org/protobuf/types/known/durationpb"
	_ "modernc.org/sqlite"
)

// The binder and the scanner against the engines the INTERVAL column exists
// on: PostgreSQL (INTERVAL; written through pgx, read back as the server's
// text) and SQLite (TEXT). Every value round-trips; PostgreSQL keeps
// microseconds (its resolution), SQLite the whole value. A cross-op Interval
// round-trips the same way. MySQL has no column to test: its migrator refuses
// a duration column.
func TestDuration_RoundTripLive(t *testing.T) {
	type engine struct {
		name, ddl, ins, sel string
		db                  *sql.DB
		micro               bool
	}
	var engines []engine
	if dsn := os.Getenv("W17_PG_DSN"); dsn != "" {
		db, err := sql.Open(pgdriver.DriverName, dsn)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = db.Close() }()
		engines = append(engines, engine{"postgres", "CREATE TABLE %s (id INT PRIMARY KEY, v INTERVAL)", "INSERT INTO %s VALUES ($1, $2)", "SELECT v FROM %s WHERE id = $1", db, true})
	} else if os.Getenv("W17_REQUIRE_LIVE_MIGRATOR") == "1" {
		t.Fatal("W17_REQUIRE_LIVE_MIGRATOR=1 but W17_PG_DSN is not set")
	}
	lite, err := sql.Open("sqlite", filepath.Join(t.TempDir(), "iv.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = lite.Close() }()
	engines = append(engines, engine{"sqlite", "CREATE TABLE %s (id INTEGER PRIMARY KEY, v TEXT)", "INSERT INTO %s VALUES (?, ?)", "SELECT v FROM %s WHERE id = ?", lite, false})

	values := []*durationpb.Duration{
		nil,
		dur(5400, 0),
		dur(5401, 500_000_000),
		dur(0, 500_000_000),
		dur(0, 0),
		dur(-1, -500_000_000),
		dur(86400*400, 1_000),
		dur(0, 1), // below PostgreSQL's resolution
	}
	const tbl = "w17_dqlbind_interval_live"
	for _, e := range engines {
		t.Run(e.name, func(t *testing.T) {
			q := func(f string) string { return sprintf(f, tbl) }
			_, _ = e.db.Exec("DROP TABLE IF EXISTS " + tbl)
			if _, err := e.db.Exec(q(e.ddl)); err != nil {
				t.Fatal(err)
			}
			defer func() { _, _ = e.db.Exec("DROP TABLE IF EXISTS " + tbl) }()
			for i, v := range values {
				if _, err := e.db.Exec(q(e.ins), i, DurationOrNull(v)); err != nil {
					t.Fatalf("write %v: %v", v, err)
				}
				var got *durationpb.Duration
				if err := e.db.QueryRow(q(e.sel), i).Scan(ScanDuration(&got)); err != nil {
					t.Fatalf("read %v: %v", v, err)
				}
				want := v
				if v != nil && e.micro {
					want = dur(v.GetSeconds(), v.GetNanos()/1000*1000)
				}
				if (want == nil) != (got == nil) || got.GetSeconds() != want.GetSeconds() || got.GetNanos() != want.GetNanos() {
					t.Errorf("wrote %v, read %v (want %v)", v, got, want)
				}
			}
			// A cross-op value: scanned by one op, bound by the next.
			var iv Interval
			if err := e.db.QueryRow(q(e.sel), 2).Scan(&iv); err != nil {
				t.Fatalf("intermediate scan: %v", err)
			}
			if _, err := e.db.Exec(q(e.ins), 100, iv); err != nil {
				t.Fatalf("intermediate bind: %v", err)
			}
			var back *durationpb.Duration
			if err := e.db.QueryRow(q(e.sel), 100).Scan(ScanDuration(&back)); err != nil || back.AsDuration() != 5401*time.Second+500*time.Millisecond {
				t.Errorf("cross-op round trip: %v, %v", back, err)
			}
		})
	}
}

func sprintf(f, tbl string) string { return fmt.Sprintf(f, tbl) }
