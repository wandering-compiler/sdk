package batchwrite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync"

	"github.com/wandering-compiler/sdk/go/lib/adaptive"
	"github.com/wandering-compiler/sdk/go/lib/dqlbind"
)

// SQLInsert is the [FlushFunc] the storage codegen wires for a relational
// connection (PostgreSQL, SQLite): one multi-row INSERT per batch, written
// with `ON CONFLICT (<key>) DO NOTHING RETURNING <key>`.
//
// A row the statement did not return was not written by it: its id is
// already stored. Same then asks whether the stored row holds the values
// this row carries. If it does, the row is an identical retry and answers
// success. If it does not, the plain single-row Insert is run for that row
// alone — the statement the single-row method runs — so the caller gets the
// database's own unique violation, mapped exactly as the single-row method
// maps it. That INSERT succeeds only if the stored row was
// deleted in between, and then the row is written.
type SQLInsert struct {
	// DB is the connection pool the method's connection names.
	DB *sql.DB
	// Insert is the single-row statement, `INSERT INTO t (…) VALUES (…)`,
	// with no RETURNING and no conflict clause.
	Insert string
	// Key is the quoted id column, as the statement spells it (`"id"`).
	Key string
	// Same is `SELECT 1 FROM t WHERE <col> IS NOT DISTINCT FROM <value> AND …`
	// over the columns a row writes from bind values, bound with the row's
	// Args — it matches the stored row when it holds this row's values.
	Same string
	// TupleSize is the number of bind values in Insert's VALUES tuple.
	TupleSize int
	// Expand clones the VALUES tuple n times (dqlbind.ExpandValuesPGChecked,
	// dqlbind.ExpandValuesQMChecked).
	Expand func(sql string, tupleSize, n int) (string, error)
}

// Flush writes rows — see [SQLInsert].
func (s SQLInsert) Flush(ctx context.Context, rows []Row) ([]error, error) {
	if len(rows) == 0 {
		return nil, nil
	}
	stmt, err := s.statement(len(rows))
	if err != nil {
		return nil, err
	}
	args := make([]any, 0, len(rows)*s.TupleSize)
	for _, r := range rows {
		args = append(args, r.Args...)
	}
	written, err := s.write(ctx, stmt, args, len(rows))
	if err != nil {
		return nil, err
	}
	// The statement is committed here (it ran outside a transaction): from
	// now on a failure is a row's own and is never answered by writing the
	// batch again.
	perRow := make([]error, len(rows))
	for i, r := range rows {
		k := normKey(r.Key)
		if written[k] > 0 {
			// Two rows of one batch with one id: the first in VALUES order
			// is the one the database inserted, the second conflicts with it.
			written[k]--
			continue
		}
		perRow[i] = s.conflict(ctx, r)
	}
	return perRow, nil
}

// statement is the batch statement for n rows: Insert with the conflict
// clause, its VALUES tuple expanded n times. Built once per (statement, n)
// and kept in [batchStatements].
func (s SQLInsert) statement(n int) (string, error) {
	k, cacheable := s.cacheKey(n)
	if cacheable {
		if stmt, ok := batchStatements.get(k); ok {
			return stmt, nil
		}
	}
	stmt, err := s.Expand(s.Insert+" ON CONFLICT ("+s.Key+") DO NOTHING RETURNING "+s.Key, s.TupleSize, n)
	if err != nil {
		return "", err
	}
	if cacheable {
		batchStatements.put(k, stmt)
	}
	return stmt, nil
}

// cacheKey is the key of n rows' statement, and whether it may be cached at
// all: only when Expand is one of dqlbind's own expansions, whose result is
// a pure function of the key. Another Expand — a closure, say, whose code is
// shared by instances that behave differently — is called every time.
func (s SQLInsert) cacheKey(n int) (stmtKey, bool) {
	if s.Expand == nil {
		return stmtKey{}, false
	}
	var dialect uint8
	switch reflect.ValueOf(s.Expand).Pointer() {
	case expandPG:
		dialect = 1
	case expandQM:
		dialect = 2
	default:
		return stmtKey{}, false
	}
	return stmtKey{insert: s.Insert, key: s.Key, tupleSize: s.TupleSize, n: n, dialect: dialect}, true
}

var (
	expandPG = reflect.ValueOf(dqlbind.ExpandValuesPGChecked).Pointer()
	expandQM = reflect.ValueOf(dqlbind.ExpandValuesQMChecked).Pointer()
)

// stmtKey names one expanded batch statement.
type stmtKey struct {
	insert, key  string
	tupleSize, n int
	dialect      uint8
}

// maxCachedStatementBytes bounds [batchStatements]. A batched method's row
// count is bounded by its configured max_rows, and its statements are the
// generator's constants, so the set of keys is bounded by the deployment;
// the byte cap is what makes that bound explicit, whatever it is. Past it a
// statement is built per flush, as it always was.
const maxCachedStatementBytes = 8 << 20

// batchStatements is every batched method's expanded statements, by row
// count.
var batchStatements stmtCache

type stmtCache struct {
	mu    sync.RWMutex
	m     map[stmtKey]string
	bytes int
}

func (c *stmtCache) get(k stmtKey) (string, bool) {
	c.mu.RLock()
	stmt, ok := c.m[k]
	c.mu.RUnlock()
	return stmt, ok
}

// put keeps stmt unless that would take the cache past its byte cap.
func (c *stmtCache) put(k stmtKey, stmt string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.m[k]; ok || c.bytes+len(stmt) > maxCachedStatementBytes {
		return
	}
	if c.m == nil {
		c.m = map[stmtKey]string{}
	}
	c.m[k] = stmt
	c.bytes += len(stmt)
}

// write runs the batch statement and counts the ids it returned.
func (s SQLInsert) write(ctx context.Context, stmt string, args []any, n int) (map[string]int, error) {
	res, err := s.DB.QueryContext(ctx, stmt, args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = res.Close() }()
	written := make(map[string]int, n)
	for res.Next() {
		var k string
		if err := res.Scan(&k); err != nil {
			return nil, err
		}
		written[normKey(k)]++
	}
	if err := res.Err(); err != nil {
		return nil, err
	}
	return written, res.Close()
}

// conflict answers a row the batch did not write.
func (s SQLInsert) conflict(ctx context.Context, r Row) error {
	var one int
	err := s.DB.QueryRowContext(ctx, s.Same, r.Args...).Scan(&one)
	switch {
	case err == nil:
		return nil // the stored row is this row: an identical retry
	case !errors.Is(err, sql.ErrNoRows):
		return err
	}
	if _, err := s.DB.ExecContext(ctx, s.Insert, r.Args...); err != nil {
		return err
	}
	return nil
}

// normKey compares ids as the database returns them: a PostgreSQL uuid
// comes back in lower case whatever case the caller wrote.
func normKey(k string) string { return strings.ToLower(strings.TrimSpace(k)) }

// String names the statement in a log line.
func (s SQLInsert) String() string { return fmt.Sprintf("batchwrite.SQLInsert(%s)", s.Insert) }

// TargetOf is db's name in the load store (adaptive.NameTarget, which the
// generated storage main sets for each connection) — what a generated
// Config passes as Target.
func TargetOf(db *sql.DB) string {
	if db == nil {
		return ""
	}
	return adaptive.TargetOf(db)
}
