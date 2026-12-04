package postgres

import (
	"os"
	"slices"
	"strings"
	"testing"
)

// childSSLMode is the sslmode the pg_dump / psql child connects with: the
// DSN's own, else PGSSLMODE in the child's environment, else libpq's default
// ("prefer", which goes plaintext when the server offers no TLS).
func childSSLMode(dbname string, env []string) string {
	if i := strings.Index(dbname, "sslmode="); i >= 0 {
		v := dbname[i+len("sslmode="):]
		if j := strings.IndexAny(v, "& "); j >= 0 {
			v = v[:j]
		}
		return v
	}
	if env == nil {
		env = os.Environ()
	}
	for _, kv := range slices.Backward(env) {
		if v, ok := strings.CutPrefix(kv, "PGSSLMODE="); ok {
			return v
		}
	}
	return "prefer"
}

// Every pgx connection w17 opens defaults to sslmode=require; the snapshot
// route handed the DSN to pg_dump / psql as it was, so libpq's `prefer` let a
// dev-stack snapshot of a remote database travel in plaintext.
func TestSnapshotter_ConnCarriesTheSSLModeDefault(t *testing.T) {
	t.Setenv("PGSSLMODE", "")
	if err := os.Unsetenv("PGSSLMODE"); err != nil {
		t.Fatal(err)
	}
	for _, dsn := range []string{
		"postgres://u:pw@db.example:5432/app",
		"postgres://u@db.example:5432/app",
		"host=db.example user=u dbname=app",
	} {
		s, err := NewSnapshotter(dsn)
		if err != nil {
			t.Fatal(err)
		}
		dbname, env := s.conn()
		if got := childSSLMode(dbname, env); got != "require" {
			t.Errorf("%s: the dump client connects with sslmode=%s, want require", dsn, got)
		}
	}
}

// The operator's choice wins: a DSN naming sslmode, or PGSSLMODE set.
func TestSnapshotter_ConnKeepsTheOperatorsSSLMode(t *testing.T) {
	t.Setenv("PGSSLMODE", "")
	if err := os.Unsetenv("PGSSLMODE"); err != nil {
		t.Fatal(err)
	}
	for dsn, want := range map[string]string{
		"postgres://u:pw@localhost:5432/app?sslmode=disable": "disable",
		"host=localhost user=u dbname=app sslmode=disable":   "disable",
	} {
		s, _ := NewSnapshotter(dsn)
		if got := childSSLMode(s.conn()); got != want {
			t.Errorf("%s: sslmode=%s, want %s", dsn, got, want)
		}
	}
	t.Setenv("PGSSLMODE", "verify-full")
	s, _ := NewSnapshotter("postgres://u:pw@db.example:5432/app")
	if got := childSSLMode(s.conn()); got != "verify-full" {
		t.Errorf("PGSSLMODE=verify-full: sslmode=%s, want verify-full", got)
	}
}
