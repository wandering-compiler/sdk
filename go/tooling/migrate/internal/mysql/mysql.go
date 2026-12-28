// Package mysql is the production-side MySQL Applier for
// w17ctl. Connects via `github.com/go-sql-driver/mysql`
// through `database/sql`. The driver requires its own DSN
// format (`user:pass@tcp(host:port)/db?...`) — w17ctl
// accepts URL-shaped DSNs (`mysql://user:pass@host:port/db?...`)
// for cross-dialect uniformity, so this package converts at New
// time.
//
// Multi-statement DDL: MySQL DDL implicitly commits any open
// transaction, so the BEGIN / COMMIT framing the migrator emits
// is informational. We force `multiStatements=true` on the
// resolved DSN (overriding the user's setting if present) so
// migrator's bodies execute in a single Exec call.
package mysql

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"regexp"
	"strings"

	"github.com/wandering-compiler/sdk/go/lib/dbsession"

	gomysql "github.com/go-sql-driver/mysql"

	"github.com/wandering-compiler/sdk/go/lib/dsnredact"
	applyfetchpb "github.com/wandering-compiler/sdk/go/pb/applyfetch"
	"github.com/wandering-compiler/sdk/go/tooling/fingerprint"
	"github.com/wandering-compiler/sdk/go/tooling/migrate"
)

// Applier is the per-connection MySQL apply driver.
type Applier struct {
	db *sql.DB
	// checkDSN opens the pre-apply checks' own pool: the bodies' DSN with
	// multiStatements off (see RunCheck).
	checkDSN string
}

var _ migrate.Applier = (*Applier)(nil)
var _ migrate.Wiper = (*Applier)(nil)
var _ migrate.FingerprintCapable = (*Applier)(nil)

// New opens a database/sql connection to the supplied URL DSN.
// Eagerly Pings the DB so DSN typos / connection failures
// surface at New time rather than on the first Apply.
func New(ctx context.Context, urlDSN string) (*Applier, error) {
	if urlDSN == "" {
		return nil, fmt.Errorf("mysql.New: dsn is empty")
	}
	driverDSN, err := URLToDriverDSN(urlDSN)
	if err != nil {
		return nil, fmt.Errorf("mysql.New: %w", err)
	}
	db, err := sql.Open("mysql", driverDSN)
	if err != nil {
		return nil, fmt.Errorf("mysql.New: open: %w", err)
	}
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("mysql.New: ping: %w", err)
	}
	return &Applier{db: db, checkDSN: checkDriverDSN(driverDSN)}, nil
}

// checkDriverDSN is the bodies' DSN with multiStatements OFF, for the
// pre-apply checks (see RunCheck); "" when it cannot be parsed.
func checkDriverDSN(driverDSN string) string {
	cfg, err := gomysql.ParseDSN(driverDSN)
	if err != nil {
		return ""
	}
	cfg.MultiStatements = false
	return cfg.FormatDSN()
}

// AppliedHead returns the id of the most recently applied
// migration on this DB by querying `w17_migrations`.
// Missing table = empty string (treated as fresh DB by the
// orchestrator). MySQL surfaces "Error 1146 (42S02): Table
// '<schema>.w17_migrations' doesn't exist" — we sniff the SQLState
// 42S02 (base table or view not found) for the missing-table
// case.
func (a *Applier) AppliedHead(ctx context.Context) (string, error) {
	var head sql.NullString
	err := a.db.QueryRowContext(ctx,
		`SELECT COALESCE(MAX(timestamp), '') FROM w17_migrations`,
	).Scan(&head)
	if err != nil {
		// MySQL "table doesn't exist" — fresh DB.
		if isMissingTable(err) {
			return "", nil
		}
		return "", fmt.Errorf("mysql AppliedHead: %w", err)
	}
	return head.String, nil
}

// isMissingTable sniffs go-sql-driver's "table doesn't exist"
// error. The driver wraps the server's MYSQL_ERROR with a Number
// field; 1146 = ER_NO_SUCH_TABLE. Falls back to substring match
// for resilience against driver internals changes.
func isMissingTable(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	return strings.Contains(msg, "Error 1146") ||
		strings.Contains(msg, "doesn't exist") ||
		strings.Contains(msg, "Unknown table")
}

// Apply executes the migration's up_sql + up_post_tx. Both go
// through go-sql-driver's multi-statement path because we forced
// `multiStatements=true` in the DSN.
//
// RESUME-GAP INVARIANT: unlike Postgres, MySQL has no
// PhasePending recovery here — AppliedHead does not filter on a
// `post_tx_complete` marker, and up_post_tx runs as a SEPARATE Exec
// after up_sql has already committed. In the skirt layout the
// w17_migrations bookkeeping row is written at the END of up_post_tx
// (applied.Wrap's legacy-skirt path), NOT in up_sql. So a crash BETWEEN
// the two Execs leaves up_sql's DDL committed with NO applied-state row:
// a re-run sees the migration as un-applied (AppliedHead misses it) and
// re-executes up_sql, which then WEDGES LOUDLY on the already-committed
// DDL ("… already exists"). This is tolerable only because up_post_tx is
// normally empty for MySQL: the migrator routes ops into the post-tx
// bucket solely when an index op carries non_transactional=true (= a
// CONCURRENTLY index), a Postgres-only construct — MySQL builds indexes
// online with no such syntax. When a non-empty up_post_tx does reach this
// dialect we emit a WARNING noting the non-resumable gap.
func (a *Applier) Apply(ctx context.Context, m *applyfetchpb.Migration) error {
	// ZERO-SQL-RECORD belt — an empty up_sql (e.g. --no-applied-state on an empty
	// migration) would make MySQL's empty COM_QUERY abort with ER 1065; skip the
	// Exec (up_post_tx, if any, still runs below).
	if up := m.GetUpSql(); up != "" {
		if err := a.execBody(ctx, up); err != nil {
			err = withOrphanRepair(err)
			if ddlStmtRe.MatchString(up) {
				// The BEGIN … COMMIT envelope does not hold DDL on MySQL;
				// say what a failure after one leaves.
				return fmt.Errorf("mysql apply up_sql: %w\n"+
					"  MySQL commits each DDL statement on its own (an implicit commit), so the statements of this body before the one that failed may be committed while migration %s is not recorded (its ledger INSERT did not run); a retry runs the body from its first statement and fails on what is already there (1050 \"already exists\", 1060 \"Duplicate column\")\n"+
					"  fix: compare the database with the migration's up_sql: undo by hand the statements that committed, correct the cause and deploy again; or run the rest of the body by hand, its ledger INSERT included",
					err, m.GetId())
			}
			return fmt.Errorf("mysql apply up_sql: %w", err)
		}
	}
	if pt := m.GetUpPostTx(); pt != "" {
		slog.Warn("mysql: running non-empty up_post_tx as a separate step after up_sql committed; a crash between them is NOT resumable — up_sql's DDL commits with no applied-state row (recorded at the end of up_post_tx), so a re-run re-executes up_sql and wedges on the already-committed DDL",
			slog.String("migration_id", m.GetId()))
		if err := a.execBody(ctx, pt); err != nil {
			return fmt.Errorf("mysql apply up_post_tx: %w", err)
		}
	}
	return nil
}

// withOrphanRepair names the repair when a foreign key refused rows that
// reference no parent row (1452). In a migration body that is a key the
// migration adds or re-adds with every row checked — a key the plan drops
// and re-adds around a primary-key change or a column rebuild (MySQL has no
// NOT VALID): rows an earlier migration added the key over with
// FOREIGN_KEY_CHECKS off, or a parent row a step of this migration removed.
// The bare server error names only the constraint.
func withOrphanRepair(err error) error {
	var me *gomysql.MySQLError
	if !errors.As(err, &me) || me.Number != 1452 {
		return err
	}
	return fmt.Errorf("%w\n"+
		"  a foreign key refused child rows that reference no parent row (orphans): rows an earlier migration added the key over with FOREIGN_KEY_CHECKS off, or a parent row a step of this migration removed; `migrate apply --checks` counts them before the body runs\n"+
		"  fix: repair the orphans without deleting them — re-create the missing parent rows (as ended rows) or end the child rows (or correct the step) — then deploy again", err)
}

// Rollback runs the migration's down payload. Order:
// down_pre_tx first (post-tx-equivalent), then down_sql (in-tx
// body including the w17_migrations DELETE).
// multiStatements=true is forced in URLToDriverDSN, so each
// body executes in a single ExecContext call.
func (a *Applier) Rollback(ctx context.Context, m *applyfetchpb.Migration) error {
	if pre := m.GetDownPreTx(); pre != "" {
		if err := a.execBody(ctx, pre); err != nil {
			return fmt.Errorf("mysql rollback down_pre_tx: %w", err)
		}
	}
	if down := m.GetDownSql(); down != "" {
		if err := a.execBody(ctx, down); err != nil {
			return fmt.Errorf("mysql rollback down_sql: %w", err)
		}
	}
	return nil
}

// execBody runs one migration body (a multi-statement string) on ONE
// connection taken from the pool, and keeps that connection out of the pool
// when the body fails. A body leaves session state behind when it stops
// part-way: a migration that turns FOREIGN_KEY_CHECKS off around one ADD
// CONSTRAINT (the down of a dropped parent table) and fails before turning
// it back, or an open transaction that the next borrower's BEGIN would
// implicitly commit (go-sql-driver's ResetSession sends no
// COM_RESET_CONNECTION). Returned to the pool, the next migration or query
// on that connection would inherit it; discarded, the pool dials afresh.
func (a *Applier) execBody(ctx context.Context, body string) error {
	conn, err := a.db.Conn(ctx)
	if err != nil {
		return fmt.Errorf("acquire conn: %w", err)
	}
	defer func() { _ = conn.Close() }()
	// One connection for the whole body, its identifier fold steps included
	// (migrate.ExecBody): they read and write inside the body's transaction.
	if err := migrate.ExecBody(ctx, migrate.SQLConnBody{Conn: conn}, body); err != nil {
		_ = conn.Raw(func(any) error { return driver.ErrBadConn })
		return err
	}
	return nil
}

// Wipe drops every table in the connected database (migrate.Wiper) — the
// dev fresh-build primitive. Disables FK checks, enumerates the current
// DATABASE()'s tables via information_schema, DROPs each, then restores
// FK checks. Only the connected schema is touched.
//
// All of it runs on ONE pooled connection, and that connection's FK checks
// are restored whatever happens. FOREIGN_KEY_CHECKS is a session setting:
// issued through the pool, the SET landed on one connection and the DROPs
// on others (where FK checks were still on), and an early return left a
// pooled connection with FK checks off for whatever borrowed it next.
func (a *Applier) Wipe(ctx context.Context, _ []string) (err error) {
	conn, err := a.db.Conn(ctx)
	if err != nil {
		return fmt.Errorf("mysql Wipe: acquire conn: %w", err)
	}
	defer func() { _ = conn.Close() }()
	if _, err := conn.ExecContext(ctx, "SET FOREIGN_KEY_CHECKS=0"); err != nil {
		return fmt.Errorf("mysql Wipe: disable FK checks: %w", err)
	}
	defer func() {
		if _, rerr := conn.ExecContext(context.WithoutCancel(ctx), "SET FOREIGN_KEY_CHECKS=1"); rerr != nil {
			// The setting could not be put back, so this connection must
			// not return to the pool carrying it.
			_ = conn.Raw(func(any) error { return driver.ErrBadConn })
			if err == nil {
				err = fmt.Errorf("mysql Wipe: restore FK checks: %w", rerr)
			}
		}
	}()
	// List tables in a closure so `defer rows.Close()` releases the cursor
	// BEFORE the DROP loop (and rows.Err() is checked) — the rows must be
	// closed before the writes, not at function end.
	listTables := func() ([]string, error) {
		rows, err := conn.QueryContext(ctx,
			"SELECT table_name FROM information_schema.tables WHERE table_schema = DATABASE()")
		if err != nil {
			return nil, err
		}
		defer func() { _ = rows.Close() }()
		var names []string
		for rows.Next() {
			var n string
			if err := rows.Scan(&n); err != nil {
				return nil, err
			}
			names = append(names, n)
		}
		return names, rows.Err()
	}
	names, err := listTables()
	if err != nil {
		return fmt.Errorf("mysql Wipe: list tables: %w", err)
	}
	for _, n := range names {
		if _, err := conn.ExecContext(ctx, "DROP TABLE IF EXISTS "+quoteMySQLIdent(n)); err != nil {
			return fmt.Errorf("mysql Wipe: drop %s: %w", n, err)
		}
	}
	return nil
}

// ddlStmtRe finds a DDL statement in a body: one MySQL commits on its own.
var ddlStmtRe = regexp.MustCompile(`(?im)(?:^|;)\s*(?:CREATE|ALTER|DROP|RENAME|TRUNCATE)\s`)

// quoteMySQLIdent renders name as a backtick-quoted identifier, doubling any
// embedded backtick.
func quoteMySQLIdent(name string) string {
	return "`" + strings.ReplaceAll(name, "`", "``") + "`"
}

// Close releases the underlying sql.DB pool. Idempotent — second
// Close on a closed DB returns nil.
func (a *Applier) Close() error {
	if a.db == nil {
		return nil
	}
	err := a.db.Close()
	a.db = nil
	return err
}

// Fingerprint extracts the canonical MySQL schema state via
// information_schema and returns its hex-encoded sha256.
// Excludes the w17_migrations
// bookkeeping table; sorted by name + columns. Schema scope is
// the current `DATABASE()` (= the DB embedded in the DSN).
func (a *Applier) Fingerprint(ctx context.Context) (string, error) {
	schema, err := fingerprint.ExtractMySQL(ctx, a.db)
	if err != nil {
		return "", err
	}
	return schema.FingerprintHex(), nil
}

// URLToDriverDSN converts `mysql://user:pass@host:port/db?params`
// to the go-sql-driver/mysql DSN format. Forces
// `multiStatements=true` so multi-statement DDL bodies the
// migrator emits go through in one Exec call.
//
// Exposed (not unexported) so tests can pin the conversion
// without going through New (which dials).
func URLToDriverDSN(urlDSN string) (string, error) {
	u, err := url.Parse(urlDSN)
	if err != nil {
		return "", fmt.Errorf("parse url: %w", dsnredact.Err(err))
	}
	if u.Scheme != "mysql" {
		return "", fmt.Errorf("expected mysql:// scheme, got %q", u.Scheme)
	}
	if u.Host == "" {
		return "", fmt.Errorf("missing host (expected user:pass@host:port)")
	}

	// User info — optional. go-sql-driver accepts an empty user.
	userInfo := ""
	if u.User != nil {
		userInfo = u.User.Username()
		if pw, ok := u.User.Password(); ok {
			userInfo += ":" + pw
		}
		userInfo += "@"
	}

	// DB — strip the leading slash from u.Path. Empty DB is a
	// legal DSN (server-level connection).
	db := strings.TrimPrefix(u.Path, "/")

	// Query params — force multiStatements=true. Override user's
	// setting if explicitly disabled (the migrator's bodies
	// require it).
	q := u.Query()
	q.Set("multiStatements", "true")
	// And pin the session settings the emitted SQL depends on, from
	// the same declaration the generated runtime reads. This builder used
	// to force multiStatements and nothing else, while the DDL emitter
	// doubles backslashes for the default sql_mode — so under
	// NO_BACKSLASH_ESCAPES an apply-time literal (`\d` in an author's
	// regex CHECK, a DEFAULT, an enum value, a COMMENT) landed corrupted.
	// The runtime had carried that pin for a pass already; the applier was
	// a third copy nobody updated.
	//
	// A parameter the operator named themselves is left alone — these
	// refuse to inherit an ACCIDENTAL setting, they do not overrule a
	// chosen one.
	for _, p := range dbsession.MySQLDSNParams() {
		name, value, _ := strings.Cut(p, "=")
		if dbsession.MySQLParamChosen(name, q.Has) {
			continue
		}
		q.Set(name, value)
	}
	params := q.Encode()
	suffix := ""
	if params != "" {
		suffix = "?" + params
	}

	return fmt.Sprintf("%stcp(%s)/%s%s", userInfo, u.Host, db, suffix), nil
}

var _ migrate.CheckRunner = (*Applier)(nil)

// RunCheck runs one pre-apply check (migrate.CheckRunner).
//
// Only a single read-only SELECT is accepted (migrate.ValidateMigrationCheckSQL), and
// it runs on a pool of its OWN opened WITHOUT multiStatements (the bodies'
// pool runs several statements per call, which is how `SELECT 0; COMMIT;
// DELETE …` would leave the READ ONLY transaction), never the run lock's
// session, inside a READ ONLY transaction with max_execution_time. A failure
// reports the MySQL error number only: the server's message can carry the
// data the probe read.
func (a *Applier) RunCheck(ctx context.Context, query, body string) (int64, error) {
	if err := migrate.ValidateMigrationCheckSQL(query, body, migrate.CheckMySQL); err != nil {
		return 0, err
	}
	if a.checkDSN == "" {
		return 0, errors.New("the check has no connection to run on")
	}
	ctx, cancel := context.WithTimeout(ctx, migrate.CheckTimeout)
	defer cancel()
	db, err := sql.Open("mysql", a.checkDSN)
	if err != nil {
		return 0, errors.New("the check connection could not be opened")
	}
	defer func() { _ = db.Close() }()
	db.SetMaxOpenConns(1)
	conn, err := db.Conn(ctx)
	if err != nil {
		return 0, myCheckErr(err)
	}
	defer func() { _ = conn.Close() }()
	for _, st := range []string{
		fmt.Sprintf("SET SESSION max_execution_time = %d", migrate.CheckTimeout.Milliseconds()),
		"START TRANSACTION READ ONLY",
	} {
		if _, err := conn.ExecContext(ctx, st); err != nil {
			return 0, myCheckErr(err)
		}
	}
	defer func() { _, _ = conn.ExecContext(context.WithoutCancel(ctx), "ROLLBACK") }()
	var n int64
	if err := conn.QueryRowContext(ctx, migrate.CheckCountSQL(query)).Scan(&n); err != nil {
		return 0, myCheckErr(err)
	}
	return n, nil
}

// myCheckErr reduces a check failure to its MySQL error number.
func myCheckErr(err error) error {
	var me *gomysql.MySQLError
	if errors.As(err, &me) {
		return fmt.Errorf("the check failed (MySQL error %d)", me.Number)
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return errors.New("the check timed out")
	}
	return errors.New("the check failed")
}
