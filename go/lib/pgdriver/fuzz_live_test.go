package pgdriver

import (
	"context"
	"database/sql"
	"math"
	"sync"
	"testing"
	"time"
)

var (
	fuzzOnce    sync.Once
	fuzzRef     *sql.DB
	fuzzOurs    *sql.DB
	errFuzzOpen error
)

// FuzzScanParity: fuzzed values of the scanned families, bound as arguments
// and cast server-side, scan into the destinations whose conversions have a
// direct copy in this driver (and their neighbours) exactly as through
// pgx's own driver. The seeds run in every `go test`; `go test -fuzz`
// explores further.
func FuzzScanParity(f *testing.F) {
	f.Add("hello", int64(42), 0.1, float32(1.5), []byte{0, 1, 2}, int64(1700000000), int64(123456000))
	f.Add("", int64(math.MaxInt32)+1, math.Inf(1), float32(math.NaN()), []byte{}, int64(-62135596800), int64(0))
	f.Add("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11", int64(math.MinInt64), math.Copysign(0, -1), float32(3.4028235e38), []byte(nil), int64(253402300799), int64(999999999))
	f.Add("123", int64(-32769), 1e-300, float32(1e-45), []byte("x"), int64(0), int64(1))
	f.Add("true", int64(65536), 3.5e38, float32(math.Copysign(0, -1)), []byte{0xff}, int64(-1), int64(999))
	f.Add("ž🐎\t\"{}", int64(1), 16777217.0, float32(16777216), []byte{'\\'}, int64(946684800), int64(500))
	f.Fuzz(func(t *testing.T, s string, i int64, fl float64, f4 float32, b []byte, sec, nsec int64) {
		dsn := liveDSN(t)
		fuzzOnce.Do(func() {
			if fuzzRef, errFuzzOpen = sql.Open("pgx", dsn); errFuzzOpen != nil {
				return
			}
			fuzzOurs, errFuzzOpen = sql.Open(DriverName, dsn)
		})
		if errFuzzOpen != nil {
			t.Fatal(errFuzzOpen)
		}
		ctx := context.Background()
		at := time.Unix(sec%(1<<40), nsec%1_000_000_000)
		cols := []struct {
			expr string
			arg  any
			tgs  []string
		}{
			{"$1::text", s, []string{"*string", "*sql.NullString", "*[]byte", "*any", "*int32", "*int64", "*float32", "*bool", "*uuid.UUID", "dqlbind.ScanTime", "*myString"}},
			{"$1::uuid", s, []string{"*string", "*sql.NullString", "*uuid.UUID"}},
			{"$1::int8", i, []string{"*int64", "*int32", "*int16", "*sql.NullInt32", "*sql.NullInt64", "*float32", "*float64", "*string", "*uint32", "*myEnum", "*bool"}},
			{"$1::int4", i, []string{"*int64", "*int32", "*sql.NullInt32"}},
			{"$1::int2", i, []string{"*int64", "*int32", "*int16"}},
			{"$1::float8", fl, []string{"*float64", "*float32", "*sql.NullFloat64", "*int64", "*string"}},
			{"$1::float4", f4, []string{"*float32", "*float64", "*sql.NullFloat64", "*string", "*int32"}},
			{"$1::bytea", b, []string{"*[]byte", "*string", "*any", "*json.RawMessage"}},
			{"$1::timestamptz", at, []string{"*time.Time", "*sql.NullTime", "dqlbind.ScanTime", "dqlbind.ScanNullTime", "*string"}},
			{"$1::timestamp", at, []string{"*time.Time", "*sql.NullTime", "dqlbind.ScanTime"}},
			{"$1::date", at, []string{"*time.Time", "*sql.NullTime", "dqlbind.ScanTime"}},
			{"$1::bool", i%2 == 0, []string{"*bool", "*sql.NullBool", "*string", "*int64"}},
		}
		for _, c := range cols {
			for _, name := range c.tgs {
				tg := targetByName(t, name)
				q := func(db *sql.DB) func(context.Context, string, ...any) *sql.Row {
					return func(ctx context.Context, query string, _ ...any) *sql.Row {
						return db.QueryRowContext(ctx, query, c.arg)
					}
				}
				want := scanOne(ctx, q(fuzzRef), c.expr, tg)
				got := scanOne(ctx, q(fuzzOurs), c.expr, tg)
				if got != want {
					t.Errorf("SELECT %s (%#v) into %s:\n got %s\nwant %s", c.expr, c.arg, name, got, want)
				}
			}
		}
	})
}

func targetByName(t *testing.T, name string) target {
	for _, tg := range targets {
		if tg.name == name {
			return tg
		}
	}
	t.Fatalf("no target %s", name)
	return target{}
}
