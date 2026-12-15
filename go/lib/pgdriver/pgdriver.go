// Package pgdriver is the database/sql driver w17 opens PostgreSQL with:
// pgx's own database/sql driver (github.com/jackc/pgx/v5/stdlib), wrapped so
// a query's rows are scanned straight into the caller's destinations.
//
// database/sql asks a classic driver for each row as a []driver.Value, so the
// pgx driver decodes every column into an interface value — a heap box per
// string, integer and timestamp — and Scan converts that box once more. Go
// 1.27 added driver.RowsColumnScanner: a driver whose rows implement it is
// asked for one column at a time, into the destination itself. pgx's driver
// implements it since v5.11, but still boxes every value it hands a
// database/sql destination. This package implements it without the box and
// changes nothing else:
//
//   - Opening, connecting, Exec, transactions, Ping, session reset, argument
//     checking and prepared statements are pgx's stdlib driver, unchanged —
//     the wrapper embeds its connection and statement.
//   - A query runs on the connection's *pgx.Conn exactly as stdlib runs it:
//     the same arguments, the same result formats, the same first-row
//     preload and the same retry classification.
//   - Each destination is routed as stdlib's ScanColumn routes it: one
//     database/sql scans into (a scalar, []byte, time.Time, a sql.Scanner,
//     pointers to them) gets the column decoded exactly as stdlib decodes
//     it, by the same pgtype scan plan into the same Go type; any other
//     (a slice, a pgtype.Range, …) is pgx's own scan by the type map, as
//     stdlib does it. Where database/sql would merely copy the decoded value
//     into the destination (a string into *string, an int64 into *int64, a
//     time into *time.Time or a sql.NullString, …) the copy is made
//     directly; for every other destination, for NULL and for every value
//     stdlib does not hand over as itself, the value is boxed as stdlib
//     boxes it and given to sql.ConvertAssign, as stdlib gives it. A
//     destination the copy does not recognise therefore gets stdlib's
//     behaviour, error text included.
//
// Register name: [DriverName]. The pgx driver stays registered as "pgx";
// tooling that opens it directly is unaffected.
//
// # Compatibility
//
// This package is runtime support for generated code and carries no
// compatibility promise: its API may change in any release, as
// core/grpcerr/gen's does. Hand-written code does not import it; see
// "What carries a compatibility promise" in the SDK's go/README.md.
package pgdriver

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5/stdlib"
)

// DriverName is the name the driver is registered under in database/sql:
// sql.Open(pgdriver.DriverName, dsn) takes the same DSNs as pgx's "pgx".
const DriverName = "w17pgx"

func init() {
	sql.Register(DriverName, &Driver{})
}

// Driver is the database/sql driver. Its zero value is ready; database/sql
// holds the registered instance.
type Driver struct{}

// base is pgx's registered stdlib driver: every connection is its.
func base() driver.Driver { return stdlib.GetDefaultDriver() }

// Open opens a connection the way pgx's driver does.
func (d *Driver) Open(name string) (driver.Conn, error) {
	c, err := base().Open(name)
	if err != nil {
		return nil, err
	}
	return wrapConn(c)
}

// OpenConnector returns pgx's connector for name, its connections wrapped.
func (d *Driver) OpenConnector(name string) (driver.Connector, error) {
	dc, ok := base().(driver.DriverContext)
	if !ok {
		return nil, errors.New("pgdriver: the pgx stdlib driver no longer implements driver.DriverContext")
	}
	c, err := dc.OpenConnector(name)
	if err != nil {
		return nil, err
	}
	return &connector{inner: c, driver: d}, nil
}

type connector struct {
	inner  driver.Connector
	driver *Driver
}

func (c *connector) Connect(ctx context.Context) (driver.Conn, error) {
	conn, err := c.inner.Connect(ctx)
	if err != nil {
		return nil, err
	}
	return wrapConn(conn)
}

func (c *connector) Driver() driver.Driver { return c.driver }

// wrapConn takes over a connection pgx's driver opened. Anything other than
// its *stdlib.Conn means pgx changed shape: refuse rather than guess.
func wrapConn(c driver.Conn) (driver.Conn, error) {
	sc, ok := c.(*stdlib.Conn)
	if !ok {
		_ = c.Close()
		return nil, fmt.Errorf("pgdriver: the pgx stdlib driver returned %T, not *stdlib.Conn", c)
	}
	return &conn{stdConn: sc}, nil
}

// stdConn and stdStmt name stdlib's types for embedding: an embedded field
// named Conn would hide stdlib's Conn() method.
type (
	stdConn = stdlib.Conn
	stdStmt = stdlib.Stmt
)

// conn is pgx's connection with its queries answered by [rows]. Every method
// not declared here is stdlib's, promoted unchanged.
type conn struct {
	*stdConn
}

func (c *conn) Prepare(query string) (driver.Stmt, error) {
	return c.PrepareContext(context.Background(), query)
}

func (c *conn) PrepareContext(ctx context.Context, query string) (driver.Stmt, error) {
	st, err := c.stdConn.PrepareContext(ctx, query)
	if err != nil {
		return nil, err
	}
	sst, ok := st.(*stdlib.Stmt)
	if !ok {
		_ = st.Close()
		return nil, fmt.Errorf("pgdriver: the pgx stdlib driver prepared %T, not *stdlib.Stmt", st)
	}
	return &stmt{stdStmt: sst, conn: c, query: query}, nil
}

func (c *conn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	return runQuery(ctx, c.Conn(), query, args)
}

// stmt is pgx's prepared statement with its queries answered by [rows].
// stdlib's Stmt.QueryContext runs the statement's SQL through the
// connection's QueryContext; this does the same through ours.
type stmt struct {
	*stdStmt
	conn  *conn
	query string
}

func (s *stmt) QueryContext(ctx context.Context, args []driver.NamedValue) (driver.Rows, error) {
	return s.conn.QueryContext(ctx, s.query, args)
}
