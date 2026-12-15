package gen

import (
	"context"
	"database/sql"
	"os"
	"testing"

	"github.com/wandering-compiler/sdk/go/lib/pgdriver"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/wandering-compiler/sdk/go/lib/dbsession"
)

// Live: a pool of one connection reads a column, another handle widens the
// column's type (what a SAFE migration does under a running replica), and the
// pool reads again. The second read fails once with 0A000 — the cached
// statement's result type is stale — and Wrap must answer it as the caller's
// retry, not a 500; the read after it succeeds.
func TestWrap_StaleCachedPlanAfterTypeChange_Live(t *testing.T) {
	dsn := os.Getenv("W17_PG_DSN")
	if dsn == "" {
		if os.Getenv("W17_REQUIRE_LIVE_MIGRATOR") == "1" {
			t.Fatal("W17_REQUIRE_LIVE_MIGRATOR=1 but W17_PG_DSN is not set — refusing to skip-green")
		}
		t.Skip("W17_PG_DSN not set — live test skipped")
	}
	ctx := context.Background()
	pool, err := sql.Open(pgdriver.DriverName, dbsession.ApplyPGDSNParams(dsn))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = pool.Close() }()
	pool.SetMaxOpenConns(1)
	other, err := sql.Open(pgdriver.DriverName, dbsession.ApplyPGDSNParams(dsn))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = other.Close() }()

	const tbl = "w17_grpcerr_cachedplan_live"
	mustExec := func(db *sql.DB, q string) {
		t.Helper()
		if _, err := db.ExecContext(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	mustExec(other, "DROP TABLE IF EXISTS "+tbl)
	mustExec(other, "CREATE TABLE "+tbl+" (id INT PRIMARY KEY, n INT NOT NULL)")
	defer mustExec(other, "DROP TABLE IF EXISTS "+tbl)
	mustExec(other, "INSERT INTO "+tbl+" VALUES (1, 7)")

	read := func() error {
		var n int64
		return pool.QueryRowContext(ctx, "SELECT n FROM "+tbl+" WHERE id = $1", 1).Scan(&n)
	}
	if err := read(); err != nil {
		t.Fatalf("first read: %v", err)
	}
	mustExec(other, "ALTER TABLE "+tbl+" ALTER COLUMN n TYPE BIGINT")

	stale := read()
	if stale == nil {
		t.Skip("the server re-planned without 0A000 — nothing to classify on this version")
	}
	st, _ := status.FromError(Wrap(ctx, "M.G", stale, nil, DialectPostgres))
	if st.Code() != codes.Aborted {
		t.Fatalf("stale cached plan (%v) answered %v, want Aborted", stale, st.Code())
	}
	if err := read(); err != nil {
		t.Fatalf("the retried read must succeed once pgx evicted the plan: %v", err)
	}
}
