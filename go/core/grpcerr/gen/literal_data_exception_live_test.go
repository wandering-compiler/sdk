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

// Live: a value the server cannot read is the caller's fault only when the
// caller sent it. COALESCE(uuid_column, ”) fails on every call, with rows
// or none, because the ” is written in the statement: no request can fix
// it, so it must not answer 400 "a value does not fit the column it was
// written to". The same bad value in a bound parameter stays the caller's.
func TestWrap_DataExceptionInTheStatementIsNotTheCallers_Live(t *testing.T) {
	dsn := os.Getenv("W17_PG_DSN")
	if dsn == "" {
		if os.Getenv("W17_REQUIRE_LIVE_MIGRATOR") == "1" {
			t.Fatal("W17_REQUIRE_LIVE_MIGRATOR=1 but W17_PG_DSN is not set — refusing to skip-green")
		}
		t.Skip("W17_PG_DSN not set — live test skipped")
	}
	ctx := context.Background()
	db, err := sql.Open(pgdriver.DriverName, dbsession.ApplyPGDSNParams(dsn))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	const tbl = "w17_grpcerr_literal_live"
	for _, q := range []string{"DROP TABLE IF EXISTS " + tbl, "CREATE TABLE " + tbl + " (id INT PRIMARY KEY, account UUID)"} {
		if _, err := db.ExecContext(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	defer func() { _, _ = db.ExecContext(ctx, "DROP TABLE IF EXISTS "+tbl) }()

	var s string
	literal := db.QueryRowContext(ctx, "SELECT COALESCE(account, '') FROM "+tbl+" LIMIT 0").Scan(&s)
	if literal == nil || literal == sql.ErrNoRows {
		t.Fatalf("COALESCE(uuid, '') ran (%v); expected 22P02", literal)
	}
	if st, _ := status.FromError(Wrap(ctx, "M.Literal", literal, nil, DialectPostgres)); st.Code() != codes.Internal {
		t.Errorf("a bad literal in the statement (%v) answered %v %q, want Internal", literal, st.Code(), st.Message())
	}

	bound := db.QueryRowContext(ctx, "SELECT id FROM "+tbl+" WHERE account = $1::text::uuid", "not-a-uuid").Scan(new(int))
	if bound == nil || bound == sql.ErrNoRows {
		t.Fatalf("a bad bound uuid ran (%v); expected 22P02", bound)
	}
	if st, _ := status.FromError(Wrap(ctx, "M.Bound", bound, nil, DialectPostgres)); st.Code() != codes.InvalidArgument {
		t.Errorf("a bad value the caller sent (%v) answered %v, want InvalidArgument", bound, st.Code())
	}
}
