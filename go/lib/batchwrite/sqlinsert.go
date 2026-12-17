package batchwrite

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"unicode/utf8"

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
	written := newWrittenKeys(rows)
	if err := s.write(ctx, stmt, args, &written); err != nil {
		return nil, err
	}
	// The statement is committed here (it ran outside a transaction): from
	// now on a failure is a row's own and is never answered by writing the
	// batch again.
	perRow := make([]error, len(rows))
	for i, r := range rows {
		if written.take(i) {
			// Two rows of one batch with one id: the first in VALUES order
			// is the one the database inserted, the second conflicts with it.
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

// write runs the batch statement and counts the ids it returned into
// written.
func (s SQLInsert) write(ctx context.Context, stmt string, args []any, written *writtenKeys) error {
	res, err := s.DB.QueryContext(ctx, stmt, args...)
	if err != nil {
		return err
	}
	defer func() { _ = res.Close() }()
	ks := &keyScan{keys: written}
	dest := []any{ks}
	for res.Next() {
		if err := res.Scan(dest...); err != nil {
			return err
		}
		if ks.slow {
			// Not text: read it as the ids were always read, with the same
			// conversion and the same errors (NULL is one).
			var k string
			if err := res.Scan(&k); err != nil {
				return err
			}
			written.returned(normKey(k))
		}
	}
	if err := res.Err(); err != nil {
		return err
	}
	return res.Close()
}

// writtenKeys counts the ids a batch statement returned, per distinct key
// of the batch. Only the batch's own keys are in it, and it only looks ids
// up: an id no row of the batch carries is not counted, as it could never
// have answered a row, and nothing the database returns is ever stored.
type writtenKeys struct {
	index map[string]int // the batch's normalized keys → slot
	slot  []int          // per row: its key's slot
	count []int          // per slot: ids returned, not taken by a row yet
}

func newWrittenKeys(rows []Row) writtenKeys {
	ints := make([]int, 2*len(rows))
	w := writtenKeys{index: make(map[string]int, len(rows)), slot: ints[:len(rows)]}
	for i, r := range rows {
		k := normKey(r.Key)
		j, ok := w.index[k]
		if !ok {
			j = len(w.index)
			w.index[k] = j
		}
		w.slot[i] = j
	}
	w.count = ints[len(rows) : len(rows)+len(w.index)]
	return w
}

// returned counts an id the statement returned, normalized (normKey).
func (w *writtenKeys) returned(k string) {
	if j, ok := w.index[k]; ok {
		w.count[j]++
	}
}

// returnedBytes is returned for an id in bytes, already normalized.
func (w *writtenKeys) returnedBytes(k []byte) {
	if j, ok := w.index[string(k)]; ok { // a lookup: no string is made
		w.count[j]++
	}
}

// take reports whether row i was written, and uses up the id that says so.
func (w *writtenKeys) take(i int) bool {
	j := w.slot[i]
	if w.count[j] == 0 {
		return false
	}
	w.count[j]--
	return true
}

// keyScan scans a RETURNING id straight into writtenKeys. A driver's text
// (string or []byte, the driver's own until Scan returns) is normalized as
// normKey does — ASCII into buf, anything else through normKey itself — and
// looked up, so no string is made per id. Any other value (NULL, a number,
// a time) sets slow: the caller then reads it as the ids always were read,
// so its conversion and its errors stay exactly what they were.
//
// It is a Scanner, not a sql.RawBytes: database/sql hands a Scanner the
// value a *string would get (with drivers that scan columns themselves too),
// and a RawBytes would hold the rows' close lock and refuse the second Scan
// the slow path needs.
type keyScan struct {
	keys *writtenKeys
	slow bool
	buf  [64]byte
}

func (s *keyScan) Scan(src any) error {
	s.slow = false
	switch v := src.(type) {
	case string:
		if k, ok := lowerASCII(s.buf[:0], strings.TrimSpace(v)); ok {
			s.keys.returnedBytes(k)
		} else {
			s.keys.returned(normKey(v))
		}
	case []byte:
		if k, ok := lowerASCII(s.buf[:0], bytes.TrimSpace(v)); ok {
			s.keys.returnedBytes(k)
		} else {
			s.keys.returned(normKey(string(v)))
		}
	default:
		s.slow = true
	}
	return nil
}

// lowerASCII appends k to dst in lower case — strings.ToLower's result for
// ASCII text — and reports false, having appended part of it, when k is not
// ASCII.
func lowerASCII[T string | []byte](dst []byte, k T) ([]byte, bool) {
	for i := 0; i < len(k); i++ {
		c := k[i]
		if c >= utf8.RuneSelf {
			return dst, false
		}
		if 'A' <= c && c <= 'Z' {
			c += 'a' - 'A'
		}
		dst = append(dst, c)
	}
	return dst, true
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
