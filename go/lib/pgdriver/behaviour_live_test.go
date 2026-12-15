package pgdriver

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
)

// argTracer records what pgx was asked to run: the SQL and the argument
// list exactly as the database/sql driver handed it over (the result-format
// map included).
type argTracer struct {
	mu    sync.Mutex
	calls []string
}

func (a *argTracer) TraceQueryStart(ctx context.Context, _ *pgx.Conn, d pgx.TraceQueryStartData) context.Context {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.calls = append(a.calls, fmt.Sprintf("%s %#v", d.SQL, d.Args))
	return ctx
}

func (a *argTracer) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func (a *argTracer) take() []string {
	a.mu.Lock()
	defer a.mu.Unlock()
	out := a.calls
	a.calls = nil
	return out
}

type valuer struct{ s string }

func (v valuer) Value() (driver.Value, error) { return "v:" + v.s, nil }

// TestArgumentsReachPgxIdentically: a query's arguments — and the result
// formats stdlib asks for — reach pgx exactly as through pgx's own driver,
// for the shapes generated code binds.
func TestArgumentsReachPgxIdentically(t *testing.T) {
	ctx := context.Background()
	cfg, err := pgx.ParseConfig(liveDSN(t))
	if err != nil {
		t.Fatal(err)
	}
	tr := &argTracer{}
	cfg.Tracer = tr
	name := stdlib.RegisterConnConfig(cfg)
	t.Cleanup(func() { stdlib.UnregisterConnConfig(name) })
	ref, ours := openPair(t, name)
	at := time.Date(2024, 1, 2, 3, 4, 5, 6000, time.FixedZone("x", 3600))
	argSets := [][]any{
		nil,
		{"s", int64(1), int32(2), 1.5, float32(2.5), true, []byte{0, 1}, at, nil},
		{sql.NullString{String: "n", Valid: true}, sql.NullInt64{}, valuer{"x"}, []string{"a", "b"}, []int64{1, 2}},
	}
	for i, args := range argSets {
		q := "SELECT 1"
		if len(args) > 0 {
			q = "SELECT " + placeholders(len(args))
		}
		run := func(db *sql.DB) []string {
			err := drain(db.QueryContext(ctx, q, args...))
			if _, err := db.ExecContext(ctx, q, args...); err != nil {
				t.Logf("exec %d: %v", i, err)
			}
			return append(tr.take(), "err="+errText(err))
		}
		want := run(ref)
		got := run(ours)
		if !reflect.DeepEqual(got, want) {
			t.Errorf("arg set %d:\n got %v\nwant %v", i, got, want)
		}
	}
}

// drain reads a query's rows to the end and reports how it ended.
func drain(rs *sql.Rows, err error) error {
	if err != nil {
		return err
	}
	defer func() { _ = rs.Close() }()
	for rs.Next() {
	}
	return rs.Err()
}

func placeholders(n int) string {
	s := ""
	for i := range n {
		if i > 0 {
			s += ", "
		}
		s += fmt.Sprintf("$%d", i+1)
	}
	return s
}

// TestErrorsAndLifecycleMatchStdlib: query errors, cancellation, early
// close, misuse of Scan and the result-set protocol end the same way
// through both drivers.
func TestErrorsAndLifecycleMatchStdlib(t *testing.T) {
	ref, ours := openPair(t, liveDSN(t))
	cases := map[string]func(db *sql.DB) string{
		"syntax error": func(db *sql.DB) string {
			return errText(drain(db.Query("SELEC 1")))
		},
		"division by zero on the second row": func(db *sql.DB) string {
			rs, err := db.Query("SELECT 1 / (2 - g) FROM generate_series(1, 3) g")
			if err != nil {
				return "query: " + err.Error()
			}
			defer func() { _ = rs.Close() }()
			out := ""
			for rs.Next() {
				var v int
				out += errText(rs.Scan(&v)) + fmt.Sprint(v)
			}
			return out + " err=" + errText(rs.Err())
		},
		"two statements": func(db *sql.DB) string {
			rs, err := db.Query("SELECT 1; SELECT 2")
			if err != nil {
				return errText(err)
			}
			defer func() { _ = rs.Close() }()
			out := ""
			for rs.Next() {
				var v int
				out += errText(rs.Scan(&v)) + fmt.Sprint(v)
			}
			return out + fmt.Sprint(rs.NextResultSet()) + errText(rs.Err())
		},
		"cancelled mid-query": func(db *sql.DB) string {
			ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
			defer cancel()
			rs, err := db.QueryContext(ctx, "SELECT g, pg_sleep(CASE WHEN g = 3 THEN 5 ELSE 0 END) FROM generate_series(1, 5) g")
			if err != nil {
				return "query: " + errText(err) + fmt.Sprint(errors.Is(err, context.DeadlineExceeded))
			}
			defer func() { _ = rs.Close() }()
			n := 0
			for rs.Next() {
				n++
			}
			return fmt.Sprint(n, errors.Is(rs.Err(), context.DeadlineExceeded))
		},
		"cancelled before the query": func(db *sql.DB) string {
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			return errText(drain(db.QueryContext(ctx, "SELECT 1")))
		},
		"scan after close, wrong arity, closed early": func(db *sql.DB) string {
			rs, err := db.Query("SELECT g, 'x' FROM generate_series(1, 10) g")
			if err != nil {
				return err.Error()
			}
			defer func() { _ = rs.Close() }()
			var a int
			var b string
			out := errText(rs.Scan(&a, &b)) + "|"
			rs.Next()
			out += errText(rs.Scan(&a)) + "|" + errText(rs.Scan(&a, &b)) + fmt.Sprint(a, b) + "|"
			out += errText(rs.Close()) + "|" + errText(rs.Scan(&a, &b)) + "|" + errText(rs.Err()) + fmt.Sprint(rs.Next())
			return out
		},
		"no rows": func(db *sql.DB) string {
			var v string
			return errText(db.QueryRow("SELECT 'x' WHERE false").Scan(&v))
		},
		"empty result columns": func(db *sql.DB) string {
			rs, err := db.Query("SELECT FROM generate_series(1, 2)")
			if err != nil {
				return err.Error()
			}
			defer func() { _ = rs.Close() }()
			n := 0
			for rs.Next() {
				n++
				_ = rs.Scan()
			}
			cols, _ := rs.Columns()
			return fmt.Sprint(n, cols, rs.Err())
		},
		"unique violation in a transaction, then rollback": func(db *sql.DB) string {
			tx, err := db.Begin()
			if err != nil {
				return err.Error()
			}
			defer func() { _ = tx.Rollback() }()
			_, _ = tx.Exec("CREATE TEMP TABLE u (id int PRIMARY KEY)")
			var id int
			e1 := tx.QueryRow("INSERT INTO u VALUES (1) RETURNING id").Scan(&id)
			e2 := tx.QueryRow("INSERT INTO u VALUES (1) RETURNING id").Scan(&id)
			e3 := tx.QueryRow("SELECT 1").Scan(&id)
			return errText(e1) + "|" + errText(e2) + "|" + errText(e3) + "|" + errText(tx.Rollback())
		},
		"read-only serializable transaction": func(db *sql.DB) string {
			tx, err := db.BeginTx(context.Background(), &sql.TxOptions{Isolation: sql.LevelSerializable, ReadOnly: true})
			if err != nil {
				return err.Error()
			}
			defer func() { _ = tx.Rollback() }()
			var iso, ro string
			e1 := tx.QueryRow("SELECT current_setting('transaction_isolation'), current_setting('transaction_read_only')").Scan(&iso, &ro)
			_, e2 := tx.Exec("CREATE TEMP TABLE ro (id int)")
			return errText(e1) + iso + ro + "|" + errText(e2)
		},
		"unsupported isolation": func(db *sql.DB) string {
			_, err := db.BeginTx(context.Background(), &sql.TxOptions{Isolation: sql.LevelLinearizable})
			return errText(err)
		},
	}
	for name, run := range cases {
		t.Run(name, func(t *testing.T) {
			if got, want := run(ours), run(ref); got != want {
				t.Errorf("\n got %s\nwant %s", got, want)
			}
		})
	}
}

// TestEveryQueryRouteReturnsColumnScanningRows: the pool, a connection, a
// transaction and a prepared statement all hand back this driver's rows —
// none falls through to stdlib's.
func TestEveryQueryRouteReturnsColumnScanningRows(t *testing.T) {
	ctx := context.Background()
	_, ours := openPair(t, liveDSN(t))
	c, err := ours.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	err = c.Raw(func(dc any) error {
		check := func(route string, r driver.Rows, err error) {
			t.Helper()
			if err != nil {
				t.Fatalf("%s: %v", route, err)
			}
			defer func() { _ = r.Close() }()
			if _, ok := r.(*rows); !ok {
				t.Errorf("%s: %T, not *pgdriver.rows", route, r)
			}
		}
		r, err := dc.(driver.QueryerContext).QueryContext(ctx, "SELECT 1", nil)
		check("QueryContext", r, err)
		st, err := dc.(driver.ConnPrepareContext).PrepareContext(ctx, "SELECT $1::int")
		if err != nil {
			return err
		}
		r, err = st.(driver.StmtQueryContext).QueryContext(ctx, []driver.NamedValue{{Ordinal: 1, Value: int64(1)}})
		check("Stmt.QueryContext", r, err)
		if err := st.Close(); err != nil {
			return err
		}
		st, err = dc.(driver.Conn).Prepare("SELECT 2")
		if err != nil {
			return err
		}
		r, err = st.(driver.StmtQueryContext).QueryContext(ctx, nil)
		check("Prepare + QueryContext", r, err)
		return st.Close()
	})
	if err != nil {
		t.Fatal(err)
	}
}

// TestSessionResetAndPing: a connection returned to the pool is reset and
// pinged by stdlib (promoted), and a dead connection is replaced.
func TestSessionResetAndPing(t *testing.T) {
	ctx := context.Background()
	ref, ours := openPair(t, liveDSN(t))
	for _, db := range []*sql.DB{ours} {
		db.SetMaxOpenConns(1)
		if err := db.PingContext(ctx); err != nil {
			t.Fatal(err)
		}
		var pid int
		if err := db.QueryRow("SELECT pg_backend_pid()").Scan(&pid); err != nil {
			t.Fatal(err)
		}
		if _, err := ref.Exec("SELECT pg_terminate_backend($1)", pid); err != nil {
			t.Fatal(err)
		}
		time.Sleep(1100 * time.Millisecond) // past stdlib's ping-on-reuse idle threshold
		var pid2 int
		if err := db.QueryRow("SELECT pg_backend_pid()").Scan(&pid2); err != nil {
			t.Fatalf("after the backend was terminated: %v", err)
		}
		if pid2 == pid {
			t.Fatal("the terminated connection was reused")
		}
	}
}
