package pgdriver

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"
)

// values is a SQL expression per case the scan conversions distinguish:
// every type the generator emits or a business method reads, its edges, and
// its NULL.
var values = []string{
	// text-like, all handed over as string
	`'hello'::text`, `''::text`, `'žluťoučký kůň 🐎'::text`, `'x'::varchar(5)`, `'ab'::char(4)`, `'nm'::name`,
	`'123'::text`, `'-7'::text`, `'99999999999'::text`, `'1.5'::text`, `'true'::text`, `'t'::text`,
	`'2024-01-02 03:04:05'::text`, `'13:14:15'::text`, `'{a,"b,c",NULL}'::text`, `'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'::text`,
	`'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'::uuid`, `'00000000-0000-0000-0000-000000000000'::uuid`,
	// integers
	`0::int2`, `(-32768)::int2`, `32767::int2`,
	`42::int4`, `(-2147483648)::int4`, `2147483647::int4`,
	`42::int8`, `2147483648::int8`, `(-2147483649)::int8`, `9223372036854775807::int8`, `(-9223372036854775808)::int8`, `1::int8`,
	// numeric (text) and floats (binary)
	`1.5::numeric`, `42::numeric`, `0.1::numeric`, `'NaN'::numeric`, `'Infinity'::numeric`, `123456789012345678901234567890.123::numeric`, `(-0.000001)::numeric(10,6)`,
	`1.5::float4`, `0.1::float4`, `'NaN'::float4`, `'Infinity'::float4`, `'-Infinity'::float4`, `'-0'::float4`, `3.4028235e38::float4`, `1e-45::float4`, `16777217::float4`,
	`0.1::float8`, `1e308::float8`, `'NaN'::float8`, `'-Infinity'::float8`, `2147483648.5::float8`, `3.5e38::float8`, `1.0000001::float8`, `42::float8`, `5e-324::float8`,
	// bool
	`true`, `false`,
	// bytes
	`'\x00ff10'::bytea`, `''::bytea`, `'{"a": 1}'::json`, `'{"b": [1, 2]}'::jsonb`, `'null'::jsonb`, `'<a>x</a>'::xml`,
	// arrays (text)
	`ARRAY['a','b,c',NULL]::text[]`, `ARRAY['a','b']::text[]`, `'{}'::text[]`, `ARRAY[1,2,3]::int8[]`, `ARRAY[1,NULL]::int4[]`, `ARRAY[true,false]::bool[]`,
	`ARRAY[1.5,2]::float8[]`, `ARRAY['a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11']::uuid[]`,
	// dates and times
	`'2024-02-29'::date`, `'infinity'::date`, `'-infinity'::date`, `'0044-03-15 BC'::date`, `'1970-01-01'::date`,
	`'2024-01-02 03:04:05.123456'::timestamp`, `'infinity'::timestamp`, `'-infinity'::timestamp`, `'1900-01-01'::timestamp`, `'0001-01-01 00:00:00 BC'::timestamp`,
	`'2024-01-02 03:04:05.123456+02'::timestamptz`, `'infinity'::timestamptz`, `'-infinity'::timestamptz`, `'1969-12-31 23:59:59.999999+00'::timestamptz`, `'2024-03-31 02:30:00 Europe/Prague'::timestamptz`,
	`'13:14:15.5'::time`, `'00:00:00'::time`, `'13:14:15+05:30'::timetz`, `'23:59:59.999999-08'::timetz`,
	`'1 day 02:03:04'::interval`, `'-1 mon'::interval`, `'1 year 2 mons 3 days 04:05:06.789'::interval`, `'0'::interval`,
	// declared precisions and lengths (column metadata since pgx v5.13)
	`'13:14:15.5'::time(2)`, `'12:00:00.25+01'::timetz(1)`, `'2024-01-02 03:04:05.123456'::timestamp(3)`, `'2024-01-02 03:04:05.5+02'::timestamptz(0)`,
	`'1 day'::interval day`, `'1.25 sec'::interval second(1)`, `'3.5'::interval(2)`, `'x'::varchar`, `'1.5'::numeric(4,1)`,
	// enums, system and other text-handled types
	`'happy'::pgdriver_mood`, `12345::oid`, `'5'::xid`, `'3'::cid`, `'10.0.0.1/8'::inet`, `'12.34'::money`,
	`'101'::bit(3)`, `'1101'::varbit`, `'[1,5)'::int4range`, `'(1,2)'::point`, `'a b'::tsvector`, `'abc'::bpchar`,
	// NULL of each family
	`NULL::text`, `NULL::uuid`, `NULL::int2`, `NULL::int4`, `NULL::int8`, `NULL::numeric`, `NULL::float4`, `NULL::float8`,
	`NULL::bool`, `NULL::bytea`, `NULL::jsonb`, `NULL::text[]`, `NULL::date`, `NULL::timestamp`, `NULL::timestamptz`,
	`NULL::time`, `NULL::interval`, `NULL::pgdriver_mood`, `NULL::oid`, `NULL`,
}

func setupTypes(t testing.TB, db *sql.DB) {
	t.Helper()
	for _, q := range []string{
		`DO $$ BEGIN CREATE TYPE pgdriver_mood AS ENUM ('happy', 'sad'); EXCEPTION WHEN duplicate_object THEN NULL; END $$`,
	} {
		if _, err := db.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
}

// scanOne runs SELECT expr through queryRow and scans it into a fresh
// destination of tg, returning the outcome as text. A panic is an outcome
// too: database/sql has destinations it panics on.
func scanOne(ctx context.Context, q func(context.Context, string, ...any) *sql.Row, expr string, tg target) (out string) {
	dest, read := tg.make()
	defer func() {
		if p := recover(); p != nil {
			out = fmt.Sprintf("panic: %v", p)
		}
	}()
	err := q(ctx, "SELECT "+expr+" AS v").Scan(dest)
	return "err=" + errText(err) + " value=" + render(read())
}

// TestScanParity_EveryTypeIntoEveryDestination: for every value and every
// destination, a scan through this driver ends exactly as one through pgx's
// own: the same value to the bit, or the same error text. Run under two
// session time zones, since a text-handled time type is rendered in it.
func TestScanParity_EveryTypeIntoEveryDestination(t *testing.T) {
	dsn := liveDSN(t)
	ctx := context.Background()
	for _, tz := range []string{"", "-c TimeZone=Asia/Kathmandu"} {
		d := dsn
		if tz != "" {
			d = withOption(t, dsn, tz)
		}
		ref, ours := openPair(t, d)
		setupTypes(t, ref)
		compared := 0
		for _, expr := range values {
			for _, tg := range targets {
				want := scanOne(ctx, ref.QueryRowContext, expr, tg)
				got := scanOne(ctx, ours.QueryRowContext, expr, tg)
				if !sameOutcome(expr, tg, got, want) {
					t.Errorf("tz %q: SELECT %s into %s:\n got %s\nwant %s", tz, expr, tg.name, got, want)
				}
				compared++
			}
		}
		t.Logf("tz %q: %d value×destination scans compared", tz, compared)
	}
}

// TestScanParity_PreparedAndInTx: the same through a prepared statement and
// inside a transaction (both reach the driver by other routes than
// QueryerContext on the pool).
func TestScanParity_PreparedAndInTx(t *testing.T) {
	ctx := context.Background()
	ref, ours := openPair(t, liveDSN(t))
	setupTypes(t, ref)
	pick := []string{`'hello'::text`, `'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'::uuid`, `2147483648::int8`, `42::int4`, `0.1::float4`,
		`'2024-01-02 03:04:05.123456+02'::timestamptz`, `'infinity'::timestamptz`, `'\x00ff'::bytea`, `true`, `NULL::text`, `NULL::int8`}
	for _, expr := range pick {
		for _, tg := range targets {
			outcome := func(db *sql.DB) string {
				st, err := db.PrepareContext(ctx, "SELECT "+expr+" AS v")
				if err != nil {
					return "prepare: " + err.Error()
				}
				defer func() { _ = st.Close() }()
				a := scanOne(ctx, func(ctx context.Context, _ string, _ ...any) *sql.Row { return st.QueryRowContext(ctx) }, expr, tg)
				tx, err := db.BeginTx(ctx, nil)
				if err != nil {
					return "begin: " + err.Error()
				}
				defer func() { _ = tx.Rollback() }()
				b := scanOne(ctx, tx.QueryRowContext, expr, tg)
				return a + " | " + b
			}
			if got, want := outcome(ours), outcome(ref); !sameOutcome(expr, tg, got, want) {
				t.Errorf("SELECT %s into %s:\n got %s\nwant %s", expr, tg.name, got, want)
			}
		}
	}
}

// TestScanParity_ManyRows: rows of mixed types where a column goes NULL and
// back, read with the generated code's shapes and with RawBytes (whose
// memory is the driver's until the next row).
func TestScanParity_ManyRows(t *testing.T) {
	ctx := context.Background()
	ref, ours := openPair(t, liveDSN(t))
	const q = `SELECT g,
		CASE WHEN g % 3 = 0 THEN NULL ELSE 'name-' || g END,
		md5(g::text)::uuid,
		CASE WHEN g % 4 = 0 THEN NULL ELSE g * 1000000000 END::int8,
		CASE WHEN g % 5 = 0 THEN NULL ELSE timestamptz '2024-01-01 00:00:00+00' + g * interval '1 hour 1 microsecond' END,
		g::float4 / 3, (g % 2 = 0), decode(lpad(to_hex(g), 4, '0'), 'hex')
		FROM generate_series(1, 300) g`
	read := func(db *sql.DB) []string {
		rs, err := db.QueryContext(ctx, q)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = rs.Close() }()
		var out []string
		for rs.Next() {
			var (
				id   int32
				name sql.NullString
				u    string
				big  sql.NullInt64
				at   sql.NullTime
				f    float32
				b    bool
				raw  sql.RawBytes
				anyv any
			)
			err := rs.Scan(&id, &name, &u, &big, &at, &f, &b, &raw)
			out = append(out, fmt.Sprintf("%v|%s|%s|%s|%s|%s|%v|%x", errText(err), render(id), render(name), u, render(big), render(at), render(f), raw)+fmt.Sprint(b))
			var ts time.Time
			var s1 string
			var tm sql.NullTime
			err = rs.Scan(&anyv, &s1, &anyv, &anyv, &tm, &anyv, &anyv, &anyv)
			out = append(out, errText(err)+render(s1)+render(tm)+render(anyv)+render(ts))
		}
		out = append(out, "err="+errText(rs.Err()))
		return out
	}
	got, want := read(ours), read(ref)
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		for i := range min(len(got), len(want)) {
			if got[i] != want[i] {
				t.Fatalf("row line %d:\n got %s\nwant %s", i, got[i], want[i])
			}
		}
		t.Fatalf("lengths: got %d want %d", len(got), len(want))
	}
}

// TestDriverValueParity: below database/sql, the classic Next produces the
// same driver.Value per column as pgx's driver, and the column metadata
// agrees — every value of [values] as one wide row, then that row all NULL.
func TestDriverValueParity(t *testing.T) {
	ctx := context.Background()
	ref, ours := openPair(t, liveDSN(t))
	setupTypes(t, ref)
	cols := make([]string, len(values))
	nulls := make([]string, len(values))
	for i, v := range values {
		cols[i] = fmt.Sprintf("%s AS c%d", v, i)
		nulls[i] = fmt.Sprintf("NULL AS c%d", i)
	}
	q := "SELECT " + strings.Join(cols, ", ") + " UNION ALL SELECT " + strings.Join(nulls, ", ")
	collect := func(db *sql.DB) []string {
		c, err := db.Conn(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = c.Close() }()
		var out []string
		err = c.Raw(func(dc any) error {
			rs, err := dc.(driver.QueryerContext).QueryContext(ctx, q, nil)
			if err != nil {
				return err
			}
			defer func() { _ = rs.Close() }()
			names := rs.Columns()
			for i := range names {
				line := names[i]
				if r, ok := rs.(driver.RowsColumnTypeDatabaseTypeName); ok {
					line += " " + r.ColumnTypeDatabaseTypeName(i)
				}
				if r, ok := rs.(driver.RowsColumnTypeLength); ok {
					n, ok := r.ColumnTypeLength(i)
					line += fmt.Sprint(" len ", n, ok)
				}
				if r, ok := rs.(driver.RowsColumnTypePrecisionScale); ok {
					p, s, ok := r.ColumnTypePrecisionScale(i)
					line += fmt.Sprint(" ps ", p, s, ok)
				}
				if r, ok := rs.(driver.RowsColumnTypeScanType); ok {
					line += " scan " + r.ColumnTypeScanType(i).String()
				}
				if r, ok := rs.(driver.RowsColumnTypeNullable); ok {
					n, ok := r.ColumnTypeNullable(i)
					line += fmt.Sprint(" null ", n, ok)
				}
				out = append(out, line)
			}
			dest := make([]driver.Value, len(names))
			for {
				err := rs.Next(dest)
				if errors.Is(err, io.EOF) {
					out = append(out, "EOF")
					break
				}
				if err != nil {
					out = append(out, "err "+err.Error())
					break
				}
				for i, v := range dest {
					out = append(out, fmt.Sprintf("%d %s", i, render(v)))
				}
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		return out
	}
	got, want := collect(ours), collect(ref)
	if len(got) != len(want) {
		t.Fatalf("got %d lines, want %d", len(got), len(want))
	}
	for i := range got {
		if got[i] != want[i] {
			t.Errorf("line %d:\n got %s\nwant %s", i, got[i], want[i])
		}
	}
}

// TestScanParity_NilDestinations: a nil destination pointer is refused with
// database/sql's error, not written through. (Only pairs database/sql
// itself refuses are tried: for others it dereferences the nil pointer and
// panics while holding the rows' lock, through either driver.)
func TestScanParity_NilDestinations(t *testing.T) {
	ctx := context.Background()
	ref, ours := openPair(t, liveDSN(t))
	cases := []struct {
		expr string
		dest any
	}{
		{`'x'::text`, (*string)(nil)},
		{`'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'::uuid`, (*string)(nil)},
		{`42::int8`, (*int64)(nil)},
		{`42::int4`, (*int32)(nil)},
		{`2147483648::int8`, (*int32)(nil)},
		{`1.5::float8`, (*float64)(nil)},
		{`1.5::float4`, (*float32)(nil)},
		{`'\x00'::bytea`, (*[]byte)(nil)},
		{`'x'::text`, (*[]byte)(nil)},
	}
	for _, c := range cases {
		want := errText(ref.QueryRowContext(ctx, "SELECT "+c.expr).Scan(c.dest))
		got := errText(ours.QueryRowContext(ctx, "SELECT "+c.expr).Scan(c.dest))
		if got != want || want == "<nil>" {
			t.Errorf("SELECT %s into %T:\n got %s\nwant %s", c.expr, c.dest, got, want)
		}
	}
}
