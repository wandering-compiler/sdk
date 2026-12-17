package batchwrite

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wandering-compiler/sdk/go/lib/dqlbind"
)

// A database/sql driver that answers the batch statement with the ids a
// test scripts — as any driver.Value: string, []byte, int64, time, NULL —
// answers Same with no row, and refuses every single-row Insert
// (errScriptedConflict), so a row's answer says whether the batch counted
// it written.
var errScriptedConflict = errors.New("scripted: duplicate key")

var scripts sync.Map // DSN → *[]driver.Value

func init() { sql.Register("batchwrite-scripted", scriptedDriver{}) }

type scriptedDriver struct{}

func (scriptedDriver) Open(name string) (driver.Conn, error) {
	v, ok := scripts.Load(name)
	if !ok {
		return nil, fmt.Errorf("no script %q", name)
	}
	return &scriptedConn{returned: v.(*[]driver.Value)}, nil
}

type scriptedConn struct{ returned *[]driver.Value }

func (c *scriptedConn) Prepare(q string) (driver.Stmt, error) { return &scriptedStmt{c: c, q: q}, nil }
func (c *scriptedConn) Close() error                          { return nil }
func (c *scriptedConn) Begin() (driver.Tx, error)             { return nil, errors.New("no transactions") }

type scriptedStmt struct {
	c *scriptedConn
	q string
}

func (s *scriptedStmt) Close() error  { return nil }
func (s *scriptedStmt) NumInput() int { return -1 }
func (s *scriptedStmt) Exec([]driver.Value) (driver.Result, error) {
	return nil, errScriptedConflict
}

func (s *scriptedStmt) Query([]driver.Value) (driver.Rows, error) {
	if strings.Contains(s.q, "RETURNING") {
		return &scriptedRows{vals: *s.c.returned}, nil
	}
	return &scriptedRows{}, nil
}

type scriptedRows struct {
	vals []driver.Value
	i    int
}

func (r *scriptedRows) Columns() []string { return []string{"id"} }
func (r *scriptedRows) Close() error      { return nil }
func (r *scriptedRows) Next(dest []driver.Value) error {
	if r.i >= len(r.vals) {
		return io.EOF
	}
	dest[0] = r.vals[r.i]
	r.i++
	return nil
}

// scriptedInsert is an SQLInsert over a scripted connection whose batch
// statement returns *returned.
func scriptedInsert(t testing.TB, returned *[]driver.Value) SQLInsert {
	t.Helper()
	dsn := t.Name()
	scripts.Store(dsn, returned)
	t.Cleanup(func() { scripts.Delete(dsn) })
	db, err := sql.Open("batchwrite-scripted", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return SQLInsert{DB: db, Insert: "INSERT INTO t (id) VALUES ($1)", Key: "id", Same: "SELECT 1 FROM t WHERE id IS NOT DISTINCT FROM $1",
		TupleSize: 1, Expand: dqlbind.ExpandValuesPGChecked}
}

// previousFlush is SQLInsert.Flush as it was before the RETURNING ids were
// counted without strings — the reference the current one must match.
func previousFlush(s SQLInsert, ctx context.Context, rows []Row) ([]error, error) {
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
	written, err := previousWrite(s, ctx, stmt, args, len(rows))
	if err != nil {
		return nil, err
	}
	perRow := make([]error, len(rows))
	for i, r := range rows {
		k := normKey(r.Key)
		if written[k] > 0 {
			written[k]--
			continue
		}
		perRow[i] = s.conflict(ctx, r)
	}
	return perRow, nil
}

func previousWrite(s SQLInsert, ctx context.Context, stmt string, args []any, n int) (map[string]int, error) {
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

func errText(err error) string {
	if err == nil {
		return "<nil>"
	}
	return err.Error()
}

// The rows a batch answers written, and the errors it answers, are exactly
// what they were when every returned id was scanned into a string: over
// random batches with case and space variants of one id, duplicate ids in
// the batch and in what the statement returns, ids no row carries,
// non-ASCII ids, and ids the driver hands as bytes, numbers, times or NULL.
func TestSQLInsert_CountsMatchThePreviousScan(t *testing.T) {
	stamp := time.Date(2026, 12, 17, 10, 0, 0, 123, time.UTC)
	keyPool := []string{
		"0190F3A2-7C1E-7B55-9A3E-5D2C1F0E9B8A", " 0190f3a2-7c1e-7b55-9a3e-5d2c1f0e9b8a", "0190f3a2-7c1e-7b55-9a3e-5d2c1f0e9b8a\t",
		"abc", "ABC", "aBc ", "42", " 42", "ÄbÇ", "äbç", "İd", "i̇d", "", "  ", stamp.Format(time.RFC3339Nano),
		strings.Repeat("Long-Id-", 12),
	}
	valuePool := func(r *rand.Rand) driver.Value {
		switch r.IntN(12) {
		case 0:
			return []byte(keyPool[r.IntN(len(keyPool))])
		case 1:
			return int64(42)
		case 2:
			return stamp
		case 3:
			return "not-in-the-batch"
		case 4:
			if r.IntN(8) == 0 {
				return nil // NULL: an error, as before
			}
			return float64(42)
		case 5:
			return true
		default:
			return keyPool[r.IntN(len(keyPool))]
		}
	}
	var returned []driver.Value
	s := scriptedInsert(t, &returned)
	ctx := context.Background()
	r := rand.New(rand.NewPCG(1, 2))
	for iter := range 3000 {
		rows := make([]Row, 1+r.IntN(12))
		for i := range rows {
			k := keyPool[r.IntN(len(keyPool))]
			rows[i] = Row{Key: k, Args: []any{k}}
		}
		returned = returned[:0]
		for range r.IntN(16) {
			returned = append(returned, valuePool(r))
		}
		want, wantErr := previousFlush(s, ctx, rows)
		got, gotErr := s.Flush(ctx, rows)
		if errText(gotErr) != errText(wantErr) {
			t.Fatalf("iteration %d: error %q, the previous scan answered %q (rows %q, returned %v)", iter, errText(gotErr), errText(wantErr), rows, returned)
		}
		if len(got) != len(want) {
			t.Fatalf("iteration %d: %d answers, previously %d", iter, len(got), len(want))
		}
		for i := range got {
			if errText(got[i]) != errText(want[i]) {
				t.Fatalf("iteration %d row %d (%q): %q, the previous scan answered %q (returned %v)", iter, i, rows[i].Key, errText(got[i]), errText(want[i]), returned)
			}
		}
	}
}
