package sqltx_test

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
)

// recorder is a database/sql driver that records what reaches the
// connection — BEGIN, COMMIT, ROLLBACK and every statement — so a test can
// tell a statement run on the pool from one run in a transaction. A
// statement whose text starts with "FAIL" fails, and a COMMIT fails when
// failCommit is set.
type recorder struct {
	mu         sync.Mutex
	log        []string
	failCommit atomic.Bool
	quiet      atomic.Bool // record nothing: an allocation count measures the frame, not the log
}

func (r *recorder) add(s string) {
	if r.quiet.Load() {
		return
	}
	r.mu.Lock()
	r.log = append(r.log, s)
	r.mu.Unlock()
}

func (r *recorder) events() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return strings.Join(r.log, ",")
}

type recConnector struct{ r *recorder }

func (c recConnector) Connect(context.Context) (driver.Conn, error) { return &recConn{r: c.r}, nil }
func (c recConnector) Driver() driver.Driver                        { return recDriver{} }

type recDriver struct{}

func (recDriver) Open(string) (driver.Conn, error) { return nil, errors.New("use the connector") }

type recConn struct {
	r  *recorder
	tx bool
}

func (c *recConn) Prepare(string) (driver.Stmt, error) { return nil, errors.New("no prepare") }
func (c *recConn) Close() error                        { return nil }
func (c *recConn) Begin() (driver.Tx, error) {
	return c.BeginTx(context.Background(), driver.TxOptions{})
}

func (c *recConn) BeginTx(_ context.Context, opts driver.TxOptions) (driver.Tx, error) {
	if opts.Isolation != 0 {
		c.r.add("begin-iso")
	} else {
		c.r.add("begin")
	}
	c.tx = true
	return recTx{c}, nil
}

func (c *recConn) where() string {
	if c.tx {
		return "tx:"
	}
	return "pool:"
}

func (c *recConn) QueryContext(_ context.Context, q string, _ []driver.NamedValue) (driver.Rows, error) {
	c.r.add(c.where() + q)
	if strings.HasPrefix(q, "FAIL") {
		return nil, errors.New("statement failed")
	}
	return &recRows{}, nil
}

func (c *recConn) ExecContext(_ context.Context, q string, _ []driver.NamedValue) (driver.Result, error) {
	c.r.add(c.where() + q)
	if strings.HasPrefix(q, "FAIL") {
		return nil, errors.New("statement failed")
	}
	return driver.RowsAffected(1), nil
}

type recTx struct{ c *recConn }

func (t recTx) Commit() error {
	t.c.tx = false
	if t.c.r.failCommit.Load() {
		t.c.r.add("commit-failed")
		return errors.New("commit failed")
	}
	t.c.r.add("commit")
	return nil
}

func (t recTx) Rollback() error {
	t.c.tx = false
	t.c.r.add("rollback")
	return nil
}

type recRows struct{ done bool }

func (r *recRows) Columns() []string { return []string{"id"} }
func (r *recRows) Close() error      { return nil }
func (r *recRows) Next(dest []driver.Value) error {
	if r.done {
		return io.EOF
	}
	r.done = true
	dest[0] = int64(1)
	return nil
}

// openRecorder opens a pool over a recorder with one connection, so every
// statement of a test runs on the same recorded connection.
func openRecorder(t testing.TB) (*sql.DB, *recorder) {
	t.Helper()
	r := &recorder{}
	db := sql.OpenDB(recConnector{r})
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	t.Cleanup(func() { _ = db.Close() })
	return db, r
}
