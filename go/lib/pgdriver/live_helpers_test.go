package pgdriver

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5/pgtype"
	"google.golang.org/protobuf/encoding/prototext"
	"google.golang.org/protobuf/proto"

	"github.com/wandering-compiler/sdk/go/lib/dqlbind"
)

// liveDSN is the server the differential tests run against; without one
// they skip, unless the lane requires them.
func liveDSN(t testing.TB) string {
	t.Helper()
	dsn := os.Getenv("W17_PG_DSN")
	if dsn == "" {
		if os.Getenv("W17_REQUIRE_LIVE_MIGRATOR") == "1" {
			t.Fatal("W17_REQUIRE_LIVE_MIGRATOR=1 but W17_PG_DSN is not set — refusing to skip-green")
		}
		t.Skip("W17_PG_DSN not set — live test skipped")
	}
	return dsn
}

// withOption adds a server option (-c name=value) to a URL DSN.
func withOption(t testing.TB, dsn, opt string) string {
	t.Helper()
	u, err := url.Parse(dsn)
	if err != nil {
		t.Fatal(err)
	}
	q := u.Query()
	q.Set("options", strings.TrimSpace(q.Get("options")+" "+opt))
	// pgx (since v5.11) parses a URI as libpq does: a '+' is literal, so a
	// space is written %20, not the '+' url.Values.Encode writes. Encode
	// escapes a literal '+' as %2B, so every '+' it wrote is a space.
	u.RawQuery = strings.ReplaceAll(q.Encode(), "+", "%20")
	return u.String()
}

// openPair opens the same DSN through pgx's own driver (the reference) and
// through this one.
func openPair(t testing.TB, dsn string) (ref, ours *sql.DB) {
	t.Helper()
	var err error
	if ref, err = sql.Open("pgx", dsn); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ref.Close() })
	if ours, err = sql.Open(DriverName, dsn); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ours.Close() })
	return ref, ours
}

type myString string
type myEnum int32
type myInt64 int64

// target is one kind of Scan destination: a fresh destination and a reader
// of what was scanned into it.
type target struct {
	name string
	make func() (dest any, read func() any)
}

func ptrTarget[T any](name string) target {
	return target{name, func() (any, func() any) {
		var v T
		return &v, func() any { return v }
	}}
}

func scannerTarget[T any](name string, mk func(*T) sql.Scanner) target {
	return target{name, func() (any, func() any) {
		var v T
		return mk(&v), func() any { return v }
	}}
}

// targets is every destination shape generated code scans into, the
// database/sql conversions around them, and the Null*, pointer, named and
// Scanner types a business method may use.
var targets = []target{
	ptrTarget[string]("*string"),
	ptrTarget[[]byte]("*[]byte"),
	ptrTarget[any]("*any"),
	ptrTarget[int64]("*int64"),
	ptrTarget[int32]("*int32"),
	ptrTarget[int16]("*int16"),
	ptrTarget[int]("*int"),
	ptrTarget[uint32]("*uint32"),
	ptrTarget[uint64]("*uint64"),
	ptrTarget[float64]("*float64"),
	ptrTarget[float32]("*float32"),
	ptrTarget[bool]("*bool"),
	ptrTarget[time.Time]("*time.Time"),
	ptrTarget[sql.NullString]("*sql.NullString"),
	ptrTarget[sql.NullInt64]("*sql.NullInt64"),
	ptrTarget[sql.NullInt32]("*sql.NullInt32"),
	ptrTarget[sql.NullInt16]("*sql.NullInt16"),
	ptrTarget[sql.NullByte]("*sql.NullByte"),
	ptrTarget[sql.NullBool]("*sql.NullBool"),
	ptrTarget[sql.NullFloat64]("*sql.NullFloat64"),
	ptrTarget[sql.NullTime]("*sql.NullTime"),
	ptrTarget[sql.Null[string]]("*sql.Null[string]"),
	ptrTarget[sql.Null[int64]]("*sql.Null[int64]"),
	ptrTarget[sql.Null[time.Time]]("*sql.Null[time.Time]"),
	ptrTarget[*string]("**string"),
	ptrTarget[*int64]("**int64"),
	ptrTarget[*int32]("**int32"),
	ptrTarget[*float64]("**float64"),
	ptrTarget[*bool]("**bool"),
	ptrTarget[*time.Time]("**time.Time"),
	ptrTarget[uuid.UUID]("*uuid.UUID"),
	ptrTarget[myString]("*myString"),
	ptrTarget[myEnum]("*myEnum"),
	ptrTarget[myInt64]("*myInt64"),
	ptrTarget[json.RawMessage]("*json.RawMessage"),
	ptrTarget[dqlbind.Interval]("*dqlbind.Interval"),
	// not database/sql destinations: pgx's own scan (Go 1.27, pgx ≥ v5.11)
	ptrTarget[[]int64]("*[]int64"),
	ptrTarget[[]string]("*[]string"),
	ptrTarget[pgtype.Range[pgtype.Int4]]("*pgtype.Range[pgtype.Int4]"),
	scannerTarget("dqlbind.ScanTime", dqlbind.ScanTime),
	scannerTarget("dqlbind.ScanNullTime", dqlbind.ScanNullTime),
	scannerTarget("dqlbind.ScanArray[string]", dqlbind.ScanArray[string]),
	scannerTarget("dqlbind.ScanArray[int64]", dqlbind.ScanArray[int64]),
	scannerTarget("dqlbind.ScanArray[int32]", dqlbind.ScanArray[int32]),
	scannerTarget("dqlbind.ScanArray[bool]", dqlbind.ScanArray[bool]),
	scannerTarget("dqlbind.ScanArray[float64]", dqlbind.ScanArray[float64]),
	scannerTarget("dqlbind.ScanDuration", dqlbind.ScanDuration),
	scannerTarget("dqlbind.ScanDate", dqlbind.ScanDate),
	scannerTarget("dqlbind.ScanTimeOfDay", dqlbind.ScanTimeOfDay),
	scannerTarget("dqlbind.ScanPlainDateTime", dqlbind.ScanPlainDateTime),
}

// render is a value as text that two scans must agree on to the bit: the
// type, every field, a time's instant, wall clock and location.
func render(v any) string {
	if v == nil {
		return "<nil>"
	}
	if m, ok := v.(proto.Message); ok {
		if reflect.ValueOf(m).IsNil() {
			return fmt.Sprintf("%T(nil)", v)
		}
		return fmt.Sprintf("%T{%s}", v, prototext.MarshalOptions{}.Format(m))
	}
	switch x := v.(type) {
	case time.Time:
		return "time(" + x.Format(time.RFC3339Nano) + " " + x.Location().String() + fmt.Sprintf(" %d)", x.UnixNano())
	case float64:
		return fmt.Sprintf("float64(%b)", x)
	case float32:
		return fmt.Sprintf("float32(%b)", x)
	}
	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Pointer:
		if rv.IsNil() {
			return fmt.Sprintf("(%T)(nil)", v)
		}
		return "&" + render(rv.Elem().Interface())
	case reflect.Struct:
		var b strings.Builder
		fmt.Fprintf(&b, "%T{", v)
		for i := range rv.NumField() {
			if !rv.Type().Field(i).IsExported() {
				continue
			}
			fmt.Fprintf(&b, "%s:%s ", rv.Type().Field(i).Name, render(rv.Field(i).Interface()))
		}
		return b.String() + "}"
	case reflect.Slice:
		if rv.IsNil() {
			return fmt.Sprintf("%T(nil)", v)
		}
		var b strings.Builder
		fmt.Fprintf(&b, "%T[", v)
		for i := range rv.Len() {
			b.WriteString(render(rv.Index(i).Interface()) + " ")
		}
		return b.String() + "]"
	}
	return fmt.Sprintf("%T(%#v)", v, v)
}

func errText(err error) string {
	if err == nil {
		return "<nil>"
	}
	return err.Error()
}

// sameOutcome reports whether two outcomes of SELECT expr (scanOne's text,
// or several joined by " | ") agree. One case is compared loosely, because
// pgx itself does not repeat it: a NULL scanned into a destination
// database/sql does not handle (both drivers hand it to pgx's own type-map
// scan, the same call) is resolved by pgtype's scanPlanFail.Scan, which
// ranges over a Go map of every registered type for one that takes a NULL —
// so whether it succeeds, and the wording when it does not, differ between
// two runs of pgx's own driver. Each outcome must still be that success or
// that refusal, leaving the same value in the destination.
func sameOutcome(expr string, tg target, got, want string) bool {
	if got == want {
		return true
	}
	if !strings.HasPrefix(expr, "NULL") {
		return false
	}
	dest, _ := tg.make()
	if isSQLScanDestination(reflect.TypeOf(dest)) {
		return false
	}
	gs, ws := strings.Split(got, " | "), strings.Split(want, " | ")
	if len(gs) != len(ws) {
		return false
	}
	for i := range gs {
		if gs[i] == ws[i] {
			continue
		}
		gv, gok := nullScanOutcome(gs[i])
		wv, wok := nullScanOutcome(ws[i])
		if !gok || !wok || gv != wv {
			return false
		}
	}
	return true
}

// nullScanOutcome reports the destination's value when outcome is a success
// or pgx's refusal of a NULL.
func nullScanOutcome(outcome string) (value string, ok bool) {
	i := strings.LastIndex(outcome, " value=")
	if i < 0 {
		return "", false
	}
	head := outcome[:i]
	if head != "err=<nil>" && (!strings.HasPrefix(head, "err=sql: Scan error on column index 0") || !strings.Contains(head, "cannot scan NULL into ")) {
		return "", false
	}
	return outcome[i:], true
}
