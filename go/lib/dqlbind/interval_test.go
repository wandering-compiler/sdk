package dqlbind

import (
	"database/sql/driver"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/durationpb"
)

func dur(s int64, n int32) *durationpb.Duration { return &durationpb.Duration{Seconds: s, Nanos: n} }

// Every text form an INTERVAL / duration column comes back in: PostgreSQL's
// output in each IntervalStyle (postgres is the default; the others are a
// per-role / per-database setting an operator can change), and the one
// canonical form w17 writes (what SQLite stores).
func TestScanDuration_EveryStoredForm(t *testing.T) {
	const day = 86400
	for _, tc := range []struct {
		src  any
		want *durationpb.Duration
	}{
		// IntervalStyle postgres (the default)
		{"01:30:00.5", dur(5400, 500_000_000)},
		{"-00:00:01.5", dur(-1, -500_000_000)},
		{"00:00:00", dur(0, 0)},
		{"1 day 02:00:00", dur(day+7200, 0)},
		{"-1 days +02:00:00", dur(-day+7200, 0)},
		{"1 mon", dur(30*day, 0)},
		{"1 year 2 mons 3 days 04:05:06.5", dur(31557600+60*day+3*day+4*3600+5*60+6, 500_000_000)},
		{"87660000:00:00", dur(87660000*3600, 0)},
		{"3 days", dur(3*day, 0)},
		// iso_8601
		{"P1Y2M3DT4H5M6.5S", dur(31557600+60*day+3*day+4*3600+5*60+6, 500_000_000)},
		{"PT-1.5S", dur(-1, -500_000_000)},
		{"P-1DT2H", dur(-day+7200, 0)},
		{"PT0S", dur(0, 0)},
		// sql_standard
		{"+1-2 +3 +4:05:06.5", dur(31557600+60*day+3*day+4*3600+5*60+6, 500_000_000)},
		{"1 2:00:00", dur(day+7200, 0)},
		{"-0:00:01.5", dur(-1, -500_000_000)},
		{"-1 2:00:00", dur(-day-7200, 0)},     // one leading sign covers the clock
		{"-3 4:00:00", dur(-3*day-4*3600, 0)}, // ditto
		{"-1 2:00:00.5", dur(-day-7200, -500_000_000)},
		{"-1 +2:00:00", dur(-day+7200, 0)}, // mixed signs: each field signed
		{"+1 -2:00:00", dur(day-7200, 0)},
		{"-1-2", dur(-31557600-60*day, 0)},
		{"0", dur(0, 0)},
		// postgres_verbose
		{"@ 1 year 2 mons 3 days 4 hours 5 mins 6.5 secs", dur(31557600+60*day+3*day+4*3600+5*60+6, 500_000_000)},
		{"@ 1.5 secs ago", dur(-1, -500_000_000)},
		{"@ 0", dur(0, 0)}, // the zero interval
		{"@ 1 day -2 hours", dur(day-7200, 0)},
		// the canonical form, and bytes (SQLite / MySQL drivers)
		{[]byte("PT5400.5S"), dur(5400, 500_000_000)},
		{"PT0.000000001S", dur(0, 1)},
		// a bare number is seconds, as PostgreSQL reads one
		{"90", dur(90, 0)},
		{int64(90), dur(90, 0)},
	} {
		var got *durationpb.Duration
		if err := ScanDuration(&got).Scan(tc.src); err != nil {
			t.Errorf("%q: %v", tc.src, err)
			continue
		}
		if got.GetSeconds() != tc.want.GetSeconds() || got.GetNanos() != tc.want.GetNanos() {
			t.Errorf("%q = %v, want %v", tc.src, got, tc.want)
		}
		if err := got.CheckValid(); err != nil {
			t.Errorf("%q: %v", tc.src, err)
		}
	}
}

func TestScanDuration_NullIsAbsent(t *testing.T) {
	got := dur(1, 0)
	if err := ScanDuration(&got).Scan(nil); err != nil || got != nil {
		t.Fatalf("NULL scanned to %v, %v; want nil", got, err)
	}
}

func TestScanDuration_RefusesWhatIsNotAnInterval(t *testing.T) {
	for _, s := range []string{"", "soon", "1 fortnight", "P1.5Y", "PT1H2H", "1 day 1 day", "12:3", "--1", "P315576000001S", "PT315576000001S"} {
		var got *durationpb.Duration
		err := ScanDuration(&got).Scan(s)
		if err == nil {
			t.Errorf("%q scanned to %v, want an error", s, got)
			continue
		}
		if !strings.Contains(err.Error(), "interval") {
			t.Errorf("%q: the error does not say what was being read: %v", s, err)
		}
	}
}

// One canonical form is written: seconds with the fraction it needs, signed
// on the number. PostgreSQL parses it (ISO 8601 with designators); SQLite
// keeps it as the column's text.
func TestDurationOrNull_CanonicalText(t *testing.T) {
	for _, tc := range []struct {
		in   *durationpb.Duration
		want any
	}{
		{nil, nil},
		{dur(5400, 0), "PT5400S"},
		{dur(5400, 500_000_000), "PT5400.5S"},
		{dur(-1, -500_000_000), "PT-1.5S"},
		{dur(0, -1), "PT-0.000000001S"},
		{dur(0, 0), "PT0S"},
		{dur(315576000000, 999_999_999), "PT315576000000.999999999S"},
	} {
		if got := DurationOrNull(tc.in); got != tc.want {
			t.Errorf("DurationOrNull(%v) = %#v, want %#v", tc.in, got, tc.want)
		}
		if tc.in == nil {
			continue
		}
		var back *durationpb.Duration
		if err := ScanDuration(&back).Scan(tc.want); err != nil || back.GetSeconds() != tc.in.GetSeconds() || back.GetNanos() != tc.in.GetNanos() {
			t.Errorf("%v does not read back: %v, %v", tc.want, back, err)
		}
	}
}

// Interval is the cross-op variable an intermediate op scans an INTERVAL
// column into and a later op binds: it reads every stored form and writes the
// canonical one.
func TestInterval_ScanAndValue(t *testing.T) {
	var iv Interval
	if err := iv.Scan("1 day 02:00:00.25"); err != nil {
		t.Fatal(err)
	}
	if time.Duration(iv) != 26*time.Hour+250*time.Millisecond {
		t.Fatalf("Interval = %v", time.Duration(iv))
	}
	var _ driver.Valuer = iv
	v, err := iv.Value()
	if err != nil || v != "PT93600.25S" {
		t.Fatalf("Value = %#v, %v", v, err)
	}
	if err := iv.Scan(nil); err == nil {
		t.Fatal("NULL into an intermediate Interval must fail: the projection is NOT NULL")
	}
	if err := iv.Scan("300000 years"); err == nil {
		t.Fatal("an interval past time.Duration's range must fail, not wrap")
	}
}
