package pgdriver

// The query path, the per-column decode and the column metadata below mirror
// github.com/jackc/pgx/v5/stdlib (sql.go: Conn.QueryContext, Rows), MIT
// licensed, Copyright (c) 2013-2021 Jack Christensen, as of pgx v5.13.0 (and
// sql_go1.27.go: Rows.NextRow, Rows.ScanColumn, isSQLScanDestination). They
// are mirrored, not called, because stdlib keeps the pgx.Rows its Rows wrap
// unexported. The
// live tests in this package compare every one of them with stdlib's own on
// a real server — result formats, driver values per type, column metadata —
// so a pgx update that changes stdlib is caught there.

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"math"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
)

// resultFormats is stdlib's databaseSQLResultFormats: only intrinsic types
// are read in binary.
var resultFormats = pgx.QueryResultFormatsByOID{
	pgtype.BoolOID:        1,
	pgtype.ByteaOID:       1,
	pgtype.CIDOID:         1,
	pgtype.DateOID:        1,
	pgtype.Float4OID:      1,
	pgtype.Float8OID:      1,
	pgtype.Int2OID:        1,
	pgtype.Int4OID:        1,
	pgtype.Int8OID:        1,
	pgtype.OIDOID:         1,
	pgtype.TimestampOID:   1,
	pgtype.TimestamptzOID: 1,
	pgtype.XIDOID:         1,
}

// runQuery is stdlib's Conn.QueryContext, returning [rows].
func runQuery(ctx context.Context, c *pgx.Conn, query string, argsV []driver.NamedValue) (driver.Rows, error) {
	if c.IsClosed() {
		return nil, driver.ErrBadConn
	}

	args := make([]any, 1+len(argsV))
	args[0] = resultFormats
	for i, v := range argsV {
		args[1+i] = v.Value
	}

	pr, err := c.Query(ctx, query, args...)
	if err != nil {
		if pgconn.SafeToRetry(err) {
			return nil, driver.ErrBadConn
		}
		return nil, err
	}

	// Preload the first row: database/sql asks for the columns before it
	// asks for a row.
	more := pr.Next()
	if err = pr.Err(); err != nil {
		pr.Close()
		return nil, err
	}
	return &rows{conn: c, rows: pr, skipNext: true, skipNextMore: more}, nil
}

// kind is the Go type stdlib decodes a column into, by its type OID.
type kind uint8

const (
	kindString kind = iota // every OID not listed below
	kindBool
	kindBytes // bytea, json, jsonb, xml
	kindUint32
	kindDate
	kindFloat4
	kindFloat8
	kindInt2
	kindInt4
	kindInt8
	kindTimestamp
	kindTimestamptz
)

// column is one column of the current row, decoded. Exactly one holder is
// used per column; like stdlib's per-column closure variables they live as
// long as the rows and are overwritten each time the column is decoded, so
// decoding boxes nothing.
type column struct {
	kind kind
	plan pgtype.ScanPlan

	str  string
	b    bool
	buf  []byte
	u32  pgtype.Uint32
	date pgtype.Date
	f32  float32
	f64  float64
	i16  int16
	i32  int32
	i64  int64
	ts   pgtype.Timestamp
	tstz pgtype.Timestamptz
}

// prepare chooses the column's holder and scan plan exactly as stdlib's
// Rows.Next does.
func (c *column) prepare(m *pgtype.Map, fd pgconn.FieldDescription) {
	oid, format := fd.DataTypeOID, fd.Format
	switch oid {
	case pgtype.BoolOID:
		c.kind, c.plan = kindBool, m.PlanScan(oid, format, &c.b)
	case pgtype.ByteaOID, pgtype.JSONOID, pgtype.JSONBOID, pgtype.XMLOID:
		c.kind, c.plan = kindBytes, m.PlanScan(oid, format, &c.buf)
	case pgtype.CIDOID, pgtype.OIDOID, pgtype.XIDOID:
		c.kind, c.plan = kindUint32, m.PlanScan(oid, format, &c.u32)
	case pgtype.DateOID:
		c.kind, c.plan = kindDate, m.PlanScan(oid, format, &c.date)
	case pgtype.Float4OID:
		c.kind, c.plan = kindFloat4, m.PlanScan(oid, format, &c.f32)
	case pgtype.Float8OID:
		c.kind, c.plan = kindFloat8, m.PlanScan(oid, format, &c.f64)
	case pgtype.Int2OID:
		c.kind, c.plan = kindInt2, m.PlanScan(oid, format, &c.i16)
	case pgtype.Int4OID:
		c.kind, c.plan = kindInt4, m.PlanScan(oid, format, &c.i32)
	case pgtype.Int8OID:
		c.kind, c.plan = kindInt8, m.PlanScan(oid, format, &c.i64)
	case pgtype.TimestampOID:
		c.kind, c.plan = kindTimestamp, m.PlanScan(oid, format, &c.ts)
	case pgtype.TimestamptzOID:
		c.kind, c.plan = kindTimestamptz, m.PlanScan(oid, format, &c.tstz)
	default:
		c.kind, c.plan = kindString, m.PlanScan(oid, format, &c.str)
	}
}

// decode scans a non-NULL raw value into the column's holder.
func (c *column) decode(src []byte) error {
	switch c.kind {
	case kindBool:
		return c.plan.Scan(src, &c.b)
	case kindBytes:
		return c.plan.Scan(src, &c.buf)
	case kindUint32:
		return c.plan.Scan(src, &c.u32)
	case kindDate:
		return c.plan.Scan(src, &c.date)
	case kindFloat4:
		return c.plan.Scan(src, &c.f32)
	case kindFloat8:
		return c.plan.Scan(src, &c.f64)
	case kindInt2:
		return c.plan.Scan(src, &c.i16)
	case kindInt4:
		return c.plan.Scan(src, &c.i32)
	case kindInt8:
		return c.plan.Scan(src, &c.i64)
	case kindTimestamp:
		return c.plan.Scan(src, &c.ts)
	case kindTimestamptz:
		return c.plan.Scan(src, &c.tstz)
	default:
		return c.plan.Scan(src, &c.str)
	}
}

// value is the driver.Value stdlib hands database/sql for the decoded
// (non-NULL) column.
func (c *column) value() (driver.Value, error) {
	switch c.kind {
	case kindBool:
		return c.b, nil
	case kindBytes:
		return c.buf, nil
	case kindUint32:
		return c.u32.Value()
	case kindDate:
		return c.date.Value()
	case kindFloat4:
		return float64(c.f32), nil
	case kindFloat8:
		return c.f64, nil
	case kindInt2:
		return int64(c.i16), nil
	case kindInt4:
		return int64(c.i32), nil
	case kindInt8:
		return c.i64, nil
	case kindTimestamp:
		return c.ts.Value()
	case kindTimestamptz:
		return c.tstz.Value()
	default:
		return c.str, nil
	}
}

// integer reports the column's value when stdlib hands it over as an int64.
func (c *column) integer() (int64, bool) {
	switch c.kind {
	case kindInt2:
		return int64(c.i16), true
	case kindInt4:
		return int64(c.i32), true
	case kindInt8:
		return c.i64, true
	}
	return 0, false
}

// float reports the column's value when stdlib hands it over as a float64.
func (c *column) float() (float64, bool) {
	switch c.kind {
	case kindFloat4:
		return float64(c.f32), true
	case kindFloat8:
		return c.f64, true
	}
	return 0, false
}

// timeValue reports the column's value when stdlib hands it over as a
// time.Time: a finite date or timestamp. An infinite one is a string.
func (c *column) timeValue() (time.Time, bool) {
	switch c.kind {
	case kindDate:
		return c.date.Time, c.date.Valid && c.date.InfinityModifier == pgtype.Finite
	case kindTimestamp:
		return c.ts.Time, c.ts.Valid && c.ts.InfinityModifier == pgtype.Finite
	case kindTimestamptz:
		return c.tstz.Time, c.tstz.Valid && c.tstz.InfinityModifier == pgtype.Finite
	}
	return time.Time{}, false
}

// TimeValueScanner is a sql.Scanner that can also take a non-NULL time.Time
// without it being boxed into an interface. ScanTimeValue(t) must do exactly
// what Scan(t) does: database/sql hands a time.Time column to a Scanner
// destination as Scan(t), and the driver calls ScanTimeValue(t) in its place.
type TimeValueScanner interface {
	sql.Scanner
	ScanTimeValue(t time.Time) error
}

// assign copies the non-NULL column into dest when database/sql's
// conversion of the column's driver value into dest is that copy, and
// reports whether it did. Each case is the outcome sql.ConvertAssign has for
// that source type and destination (its fast switch, the reflect assignment,
// or the Null* type's Scan, which is ConvertAssign into its field); a nil
// destination is left to ConvertAssign, which refuses it as it always has.
func (c *column) assign(dest any) bool {
	if c.kind == kindString {
		switch d := dest.(type) {
		case *string:
			if d != nil {
				*d = c.str
				return true
			}
		case *sql.NullString:
			if d != nil {
				*d = sql.NullString{String: c.str, Valid: true}
				return true
			}
		}
		return false
	}
	if c.kind == kindBool {
		switch d := dest.(type) {
		case *bool:
			if d != nil {
				*d = c.b
				return true
			}
		case *sql.NullBool:
			if d != nil {
				*d = sql.NullBool{Bool: c.b, Valid: true}
				return true
			}
		}
		return false
	}
	if v, ok := c.integer(); ok {
		switch d := dest.(type) {
		case *int64:
			if d != nil {
				*d = v
				return true
			}
		case *int32:
			// In range, ConvertAssign's ParseInt(FormatInt(v)) is v; out of
			// range it is an error ConvertAssign words.
			if d != nil && v >= math.MinInt32 && v <= math.MaxInt32 {
				*d = int32(v)
				return true
			}
		case *sql.NullInt64:
			if d != nil {
				*d = sql.NullInt64{Int64: v, Valid: true}
				return true
			}
		case *sql.NullInt32:
			if d != nil && v >= math.MinInt32 && v <= math.MaxInt32 {
				*d = sql.NullInt32{Int32: int32(v), Valid: true}
				return true
			}
		}
		return false
	}
	if v, ok := c.float(); ok {
		switch d := dest.(type) {
		case *float64:
			if d != nil {
				*d = v
				return true
			}
		case *float32:
			// Only a float4: its float64 widening formats and parses back
			// to the same float32. A float8 may round or overflow.
			if d != nil && c.kind == kindFloat4 {
				*d = c.f32
				return true
			}
		case *sql.NullFloat64:
			if d != nil {
				*d = sql.NullFloat64{Float64: v, Valid: true}
				return true
			}
		}
		return false
	}
	if t, ok := c.timeValue(); ok {
		switch d := dest.(type) {
		case *time.Time:
			if d != nil {
				*d = t
				return true
			}
		case *sql.NullTime:
			if d != nil {
				*d = sql.NullTime{Time: t, Valid: true}
				return true
			}
		}
		return false
	}
	return false
}

// rows is stdlib's Rows plus driver.RowsColumnScanner.
type rows struct {
	conn         *pgx.Conn
	rows         pgx.Rows
	cols         []column
	skipNext     bool
	skipNextMore bool

	columnNames []string
}

func (r *rows) Columns() []string {
	if r.columnNames == nil {
		fields := r.rows.FieldDescriptions()
		r.columnNames = make([]string, len(fields))
		for i, fd := range fields {
			r.columnNames[i] = fd.Name
		}
	}
	return r.columnNames
}

// ColumnTypeDatabaseTypeName returns the database system type name. If the
// name is unknown the OID is returned.
func (r *rows) ColumnTypeDatabaseTypeName(index int) string {
	if dt, ok := r.conn.TypeMap().TypeForOID(r.rows.FieldDescriptions()[index].DataTypeOID); ok {
		return strings.ToUpper(dt.Name)
	}
	return strconv.FormatInt(int64(r.rows.FieldDescriptions()[index].DataTypeOID), 10)
}

const varHeaderSize = 4

// noTypeModifier is the type modifier PostgreSQL reports for a column whose
// type was used without a precision or length specifier.
const noTypeModifier = -1

// ColumnTypeLength returns the length of a variable length column type.
func (r *rows) ColumnTypeLength(index int) (int64, bool) {
	fd := r.rows.FieldDescriptions()[index]
	switch fd.DataTypeOID {
	case pgtype.TextOID, pgtype.ByteaOID:
		return math.MaxInt64, true
	case pgtype.VarcharOID, pgtype.BPCharOID:
		// An unconstrained varchar or bpchar is not limited, which
		// database/sql represents as math.MaxInt64.
		if fd.TypeModifier == noTypeModifier {
			return math.MaxInt64, true
		}
		return int64(fd.TypeModifier - varHeaderSize), true
	case pgtype.VarbitOID:
		if fd.TypeModifier == noTypeModifier {
			return math.MaxInt64, true
		}
		return int64(fd.TypeModifier), true
	default:
		return 0, false
	}
}

// ColumnTypePrecisionScale returns the precision and scale of a numeric
// column with a declared precision; for timestamp, timestamptz, time, timetz
// and interval a precision of 0 and the fractional seconds precision as the
// scale (6 when none was declared).
func (r *rows) ColumnTypePrecisionScale(index int) (precision, scale int64, ok bool) {
	fd := r.rows.FieldDescriptions()[index]
	switch fd.DataTypeOID {
	case pgtype.NumericOID:
		if fd.TypeModifier == noTypeModifier {
			return 0, 0, false
		}
		mod := fd.TypeModifier - varHeaderSize
		precision = int64((mod >> 16) & 0xffff)
		scale = int64(mod & 0xffff)
		return precision, scale, true
	case pgtype.TimestampOID, pgtype.TimestamptzOID, pgtype.TimeOID, pgtype.TimetzOID:
		if fd.TypeModifier == noTypeModifier {
			return 0, 6, true
		}
		return 0, int64(fd.TypeModifier), true
	case pgtype.IntervalOID:
		if fd.TypeModifier == noTypeModifier || fd.TypeModifier&0xffff == 0xffff {
			return 0, 6, true
		}
		return 0, int64(fd.TypeModifier & 0xffff), true
	default:
		return 0, 0, false
	}
}

// ColumnTypeScanType returns the value type that can be used to scan types
// into.
func (r *rows) ColumnTypeScanType(index int) reflect.Type {
	fd := r.rows.FieldDescriptions()[index]
	switch fd.DataTypeOID {
	case pgtype.Float8OID:
		return reflect.TypeFor[float64]()
	case pgtype.Float4OID:
		return reflect.TypeFor[float32]()
	case pgtype.Int8OID:
		return reflect.TypeFor[int64]()
	case pgtype.Int4OID:
		return reflect.TypeFor[int32]()
	case pgtype.Int2OID:
		return reflect.TypeFor[int16]()
	case pgtype.BoolOID:
		return reflect.TypeFor[bool]()
	case pgtype.NumericOID:
		return reflect.TypeFor[float64]()
	case pgtype.DateOID, pgtype.TimestampOID, pgtype.TimestamptzOID:
		return reflect.TypeFor[time.Time]()
	case pgtype.ByteaOID:
		return reflect.TypeFor[[]byte]()
	default:
		return reflect.TypeFor[string]()
	}
}

func (r *rows) Close() error {
	r.rows.Close()
	return r.rows.Err()
}

// NextRow advances to the next row, as stdlib's NextRow does: a column is
// decoded when it is scanned, so a value that does not decode fails that
// Scan with stdlib's error.
func (r *rows) NextRow() error {
	if r.cols == nil {
		m := r.conn.TypeMap()
		fds := r.rows.FieldDescriptions()
		r.cols = make([]column, len(fds))
		for i, fd := range fds {
			r.cols[i].prepare(m, fd)
		}
	}

	var more bool
	if r.skipNext {
		more = r.skipNextMore
		r.skipNext = false
	} else {
		more = r.rows.Next()
	}
	if !more {
		if err := r.rows.Err(); err != nil {
			return err
		}
		return io.EOF
	}
	return nil
}

// Next is the classic row interface, for a database/sql older than Go 1.27
// (which calls NextRow and ScanColumn instead): stdlib's Next.
func (r *rows) Next(dest []driver.Value) error {
	if err := r.NextRow(); err != nil {
		return err
	}
	for i, rv := range r.rows.RawValues() {
		if rv == nil {
			dest[i] = nil
			continue
		}
		c := &r.cols[i]
		if err := c.decode(rv); err != nil {
			return fmt.Errorf("convert field %d failed: %w", i, err)
		}
		v, err := c.value()
		if err != nil {
			return fmt.Errorf("convert field %d failed: %w", i, err)
		}
		dest[i] = v
	}
	return nil
}

// ScanColumn scans column index of the current row into dest, deciding as
// stdlib's ScanColumn does: a database/sql destination gets the column's
// driver value through sql.ConvertAssign, any other one pgx's own scan by
// the type map. For a database/sql destination whose conversion is a plain
// copy (see [column.assign]) the decoded value is copied without the
// driver-value box.
func (r *rows) ScanColumn(scanCtx driver.ScanContext, index int, dest any) error {
	if dest == nil {
		return errors.New("destination not a pointer")
	}
	rv := reflect.ValueOf(dest)
	if rv.Kind() == reflect.Pointer && rv.IsNil() {
		return errors.New("destination pointer is nil")
	}

	src := r.rows.RawValues()[index]
	if !isSQLScanDestination(rv.Type()) {
		fd := r.rows.FieldDescriptions()[index]
		return r.conn.TypeMap().Scan(fd.DataTypeOID, fd.Format, src, dest)
	}
	if src == nil {
		return sql.ConvertAssign(scanCtx, dest, nil)
	}
	c := &r.cols[index]
	if err := c.decode(src); err != nil {
		return err
	}
	if c.assign(dest) {
		return nil
	}
	if s, ok := dest.(TimeValueScanner); ok {
		if t, ok := c.timeValue(); ok {
			return s.ScanTimeValue(t)
		}
	}
	v, err := c.value()
	if err != nil {
		return err
	}
	return sql.ConvertAssign(scanCtx, dest, v)
}

// sqlScanDestinationCache maps reflect.Type -> bool.
var sqlScanDestinationCache sync.Map

// isSQLScanDestination is stdlib's: named scalar types and nullable
// pointers to database/sql destinations. The choice is made before
// scanning: retrying a failed scan could call user code twice or discard its
// error.
func isSQLScanDestination(t reflect.Type) bool {
	if cached, ok := sqlScanDestinationCache.Load(t); ok {
		return cached.(bool)
	}
	result := isSQLScanDestinationUncached(t)
	sqlScanDestinationCache.Store(t, result)
	return result
}

func isSQLScanDestinationUncached(t reflect.Type) bool {
	var namedPointers map[reflect.Type]bool
	for {
		if t.Implements(reflect.TypeFor[sql.Scanner]()) {
			return true
		}
		// These interfaces distinguish native byte slices, such as
		// FlatArray[byte] and PreallocBytes, from ordinary []byte
		// destinations.
		if t.Implements(reflect.TypeFor[pgtype.ArraySetter]()) || t.Implements(reflect.TypeFor[pgtype.BytesScanner]()) {
			return false
		}
		if t.Kind() != reflect.Pointer {
			break
		}
		// Only defined pointer types can form a cycle without reaching a
		// non-pointer type. Leave those to pgx's bounded scan planning.
		if t.Name() != "" {
			if namedPointers[t] {
				return false
			}
			if namedPointers == nil {
				namedPointers = make(map[reflect.Type]bool)
			}
			namedPointers[t] = true
		}
		t = t.Elem()
	}

	switch t.Kind() {
	case reflect.Bool, reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64,
		reflect.Float32, reflect.Float64, reflect.String, reflect.Interface:
		return true
	case reflect.Slice:
		return t.Elem().Kind() == reflect.Uint8
	case reflect.Struct:
		return t.ConvertibleTo(reflect.TypeFor[time.Time]())
	default:
		return false
	}
}
