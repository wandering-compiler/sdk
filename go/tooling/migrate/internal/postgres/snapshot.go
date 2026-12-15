package postgres

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"

	"github.com/wandering-compiler/sdk/go/lib/dbsession"
	"github.com/wandering-compiler/sdk/go/lib/pgdsn"
	"github.com/wandering-compiler/sdk/go/tooling/migrate"
)

// Snapshotter is the PG dump/restore driver for the dev DB
// lifecycle. It shells out to the stock `pg_dump` / `psql` client
// binaries rather than reimplementing the dump format over pgx: a
// snapshot must round-trip the *whole* database (tables, data,
// sequences, indexes, the w17_migrations ledger), which pg_dump
// already does correctly. The binaries are a
// reasonable dependency for a developer-machine tool (w17ctl); the
// factory only constructs this on the dev snapshot path, never on the
// production apply path.
//
// Dump uses `--clean --if-exists`, so the emitted script first DROPs
// each object (guarded by IF EXISTS) and then recreates it. Those DROPs
// name only the snapshot's own objects, so Restore empties the database
// first (migrate.RestorePreambleSQLPostgres) in the same transaction: the
// branch-switch reconcile restores over stores built from another branch.
type Snapshotter struct {
	dsn string

	// dumpBin / restoreBin name the client binaries. Defaulted by
	// NewSnapshotter; overridable in tests so the round-trip can point
	// at a versioned client on PATH.
	dumpBin    string
	restoreBin string
}

// Compile-time check the impl satisfies the snapshot contract.
var (
	_ migrate.Snapshotter   = (*Snapshotter)(nil)
	_ migrate.ObjectCounter = (*Snapshotter)(nil)
)

// NewSnapshotter builds a PG Snapshotter for a connection DSN.
// Unlike the Applier it opens no connection — pg_dump / psql dial the
// DSN themselves per invocation — so construction only validates the
// DSN is non-empty (typos surface when the client process runs, with
// the client's own connection diagnostics).
func NewSnapshotter(dsn string) (*Snapshotter, error) {
	if dsn == "" {
		return nil, fmt.Errorf("postgres.NewSnapshotter: dsn is empty")
	}
	return &Snapshotter{dsn: dsn, dumpBin: "pg_dump", restoreBin: "psql"}, nil
}

// conn returns the `--dbname` value to pass the client binary plus
// the child environment. When the DSN is a URL carrying a password,
// the password is routed via the PGPASSWORD environment variable and
// stripped from the returned URL so it never appears on the process'
// argv (visible to anyone running `ps`) — mirroring the MySQL
// snapshotter's MYSQL_PWD handling. Any other DSN form (libpq
// keyword/value, or a URL with no password) is passed through
// unchanged with the inherited environment (env == nil → exec
// inherits os.Environ()).
//
// The child also gets w17's sslmode default (PGSSLMODE=require) when neither
// the DSN nor the environment names one — the default every pgx connection
// w17 opens has. libpq's own default is `prefer`, which goes plaintext to a
// server that offers no TLS, so a dump of a remote database could travel in
// clear while every other connection to it refused to. Only sslmode: libpq
// refuses the session parameters ApplyPGDSNParams pins (search_path, …) in a
// connection string.
func (s *Snapshotter) conn() (dbname string, env []string) {
	dbname = s.dsn
	// Read as libpq (and pgx) read it, not by net/url: `+` in a password is a
	// plus, `#` is no fragment, and a multi-host URL is still a URL. The rest
	// of the DSN is passed on byte for byte.
	if stripped, pw, ok := pgdsn.WithoutPassword(s.dsn); ok {
		dbname = stripped
		env = append(os.Environ(), "PGPASSWORD="+pw)
	}
	if mode := dbsession.PGDefaultSSLMode(s.dsn); mode != "" {
		if env == nil {
			env = os.Environ()
		}
		env = append(env, "PGSSLMODE="+mode)
	}
	return dbname, env
}

// sslHint says how to reach a server without TLS when the client refused it
// under w17's default (the DSN and PGSSLMODE named no sslmode).
func (s *Snapshotter) sslHint(stderr string) string {
	if !strings.Contains(stderr, "SSL was required") || dbsession.PGDefaultSSLMode(s.dsn) == "" {
		return ""
	}
	return " — the DSN names no sslmode, and w17 connects to PostgreSQL with sslmode=require unless told otherwise; " +
		"for a server without TLS (a local or compose one) add sslmode=disable to the DSN, or set PGSSLMODE=disable"
}

// Dump streams a plain-SQL `pg_dump --clean --if-exists` of the whole
// database to w. `--no-owner` / `--no-privileges` keep the script
// portable across the throwaway dev roles a snapshot is restored under
// (the dev DB owner on the incoming branch need not match the one the
// dump was taken under). pg_dump's own stderr is captured and folded
// into the error so a failure (unreachable DB, missing binary) surfaces
// the why.
func (s *Snapshotter) Dump(ctx context.Context, w io.Writer) error {
	dbname, env := s.conn()
	var stderr bytes.Buffer
	cmd := exec.CommandContext(ctx, s.dumpBin,
		"--clean", "--if-exists",
		"--no-owner", "--no-privileges",
		"--format=plain",
		"--dbname="+dbname,
	)
	cmd.Env = env
	cmd.Stdout = w
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("postgres Dump (%s): %w: %s%s", s.dumpBin, err, stderr.String(), s.sslHint(stderr.String()))
	}
	return nil
}

// Restore replaces the target DB's contents with a Dump stream via psql:
// migrate.RestorePreambleSQLPostgres empties it, then the dump is replayed,
// all in ONE transaction (`--single-transaction`), so a restore that fails
// changes nothing. `ON_ERROR_STOP=1` makes psql exit non-zero on the first
// failing statement (default psql plows on, masking a botched restore) and,
// with the single transaction, roll the whole restore back; `--no-psqlrc`
// keeps a developer's ~/.psqlrc from perturbing the session.
func (s *Snapshotter) Restore(ctx context.Context, r io.Reader) error {
	dbname, env := s.conn()
	var stderr bytes.Buffer
	cmd := exec.CommandContext(ctx, s.restoreBin,
		"--quiet", "--no-psqlrc",
		"-v", "ON_ERROR_STOP=1",
		"--single-transaction",
		"--dbname="+dbname,
	)
	cmd.Env = env
	cmd.Stdin = io.MultiReader(strings.NewReader(migrate.RestorePreambleSQLPostgres), r)
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("postgres Restore (%s): %w: %s%s", s.restoreBin, err, stderr.String(), s.sslHint(stderr.String()))
	}
	return nil
}

// StoreObjects implements migrate.ObjectCounter through the same psql binary
// Restore uses.
//
// Only reached on the route where the host HAS the client, because that is the
// only route this Snapshotter is chosen for — where it is missing, the
// containerdump Snapshotter answers instead.
func (s *Snapshotter) StoreObjects(ctx context.Context) ([]string, error) {
	dbname, env := s.conn()
	var out, stderr bytes.Buffer
	cmd := exec.CommandContext(ctx, s.restoreBin,
		"--quiet", "--no-psqlrc",
		"-v", "ON_ERROR_STOP=1",
		"-tA", "-c", migrate.ObjectCountSQLPostgres,
		"--dbname="+dbname,
	)
	cmd.Env = env
	cmd.Stdout = &out
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return nil, fmt.Errorf("postgres StoreObjects (%s): %w: %s%s", s.restoreBin, err, stderr.String(), s.sslHint(stderr.String()))
	}
	return ParseObjectLines(out.String()), nil
}

// ParseObjectLines turns psql's `-tA` rows into names, dropping blanks. Shared
// with the in-container route for the same reason the SQL is.
func ParseObjectLines(raw string) []string {
	var out []string
	for _, line := range strings.Split(raw, "\n") {
		if v := strings.TrimSpace(line); v != "" {
			out = append(out, v)
		}
	}
	return out
}
