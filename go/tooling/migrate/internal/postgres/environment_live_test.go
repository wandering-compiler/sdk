package postgres_test

import (
	"context"
	"errors"
	"net/url"
	"testing"

	"github.com/jackc/pgx/v5"

	"github.com/wandering-compiler/sdk/go/tooling/migrate"
	"github.com/wandering-compiler/sdk/go/tooling/migrate/internal/postgres"
)

func TestPG_Environment_RecordedOnTheLedger_Live(t *testing.T) {
	dsn := liveDatabase(t)
	ctx := context.Background()
	a, err := postgres.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = a.Close() }()
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close(ctx) }()

	// No ledger: nothing recorded, nowhere to record it.
	if env, err := a.Environment(ctx); env != "" || err != nil {
		t.Fatalf("without a ledger: %q, %v", env, err)
	}
	if _, err := a.MarkEnvironment(ctx, "prod", ""); !errors.Is(err, migrate.ErrEnvironmentNotRecordable) {
		t.Fatalf("without a ledger: %v", err)
	}

	if _, err := conn.Exec(ctx, ledgerCreate+`; COMMENT ON TABLE w17_migrations IS 'ops'' note \ kept'`); err != nil {
		t.Fatal(err)
	}
	before, err := a.Fingerprint(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct{ env, from, want string }{
		{"prod", "", "prod"},
		{"staging", "", "prod"}, // recorded already: not overwritten
		{"staging", "test", "prod"},
		{"staging", "prod", "staging"},
	} {
		if got, err := a.MarkEnvironment(ctx, c.env, c.from); got != c.want || err != nil {
			t.Fatalf("mark %s from %q: %q, %v, want %q", c.env, c.from, got, err, c.want)
		}
	}
	if env, err := a.Environment(ctx); env != "staging" || err != nil {
		t.Fatalf("read back %q, %v", env, err)
	}
	var comment string
	if err := conn.QueryRow(ctx, migrate.LedgerCommentSQL).Scan(&comment); err != nil {
		t.Fatal(err)
	}
	if want := "ops' note \\ kept\nw17:environment=staging"; comment != want {
		t.Fatalf("comment %q, want %q", comment, want)
	}
	// The record is not schema drift.
	if after, err := a.Fingerprint(ctx); after != before || err != nil {
		t.Fatalf("the fingerprint moved: %s → %s, %v", before, after, err)
	}

	// A role that does not own the ledger reads it and cannot write it.
	if _, err := conn.Exec(ctx, `DROP ROLE IF EXISTS env_reader; CREATE ROLE env_reader LOGIN PASSWORD 'x'; GRANT SELECT ON w17_migrations TO env_reader`); err != nil {
		t.Fatal(err)
	}
	defer func() { _, _ = conn.Exec(ctx, `DROP OWNED BY env_reader; DROP ROLE env_reader`) }()
	u, err := url.Parse(dsn)
	if err != nil {
		t.Fatal(err)
	}
	u.User = url.UserPassword("env_reader", "x")
	r, err := postgres.New(ctx, u.String())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = r.Close() }()
	if env, err := r.Environment(ctx); env != "staging" || err != nil {
		t.Fatalf("reader: %q, %v", env, err)
	}
	if _, err := r.MarkEnvironment(ctx, "prod", "staging"); !errors.Is(err, migrate.ErrEnvironmentNotRecordable) {
		t.Fatalf("reader marks: %v", err)
	}
}
