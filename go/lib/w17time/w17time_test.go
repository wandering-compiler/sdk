package w17time

import (
	"strings"
	"testing"
	"time"

	timepb "github.com/wandering-compiler/sdk/go/pb/w17/time"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestDate_RoundTripsAndRefusesDaysOffTheCalendar(t *testing.T) {
	d, err := ParseDate("2024-02-29")
	if err != nil || FormatDate(d) != "2024-02-29" {
		t.Fatalf("leap day: %v %v", d, err)
	}
	for _, bad := range []string{"2023-02-29", "2026-13-01", "2026-1-01", "0000-01-01", "2026-12-13T00:00:00Z", ""} {
		if _, err := ParseDate(bad); err == nil {
			t.Errorf("%q accepted", bad)
		}
	}
	// The DATE column's time.Time and back keep the calendar day in any zone.
	ny, _ := time.LoadLocation("America/New_York")
	if got := FormatDate(DateOf(time.Date(2026, 12, 13, 0, 0, 0, 0, ny))); got != "2026-12-13" {
		t.Errorf("DateOf in New York = %s", got)
	}
}

func TestTimeOfDay_FractionOnlyWhenThereIsOne(t *testing.T) {
	cases := map[string]string{"09:30": "09:30:00", "09:30:00": "09:30:00", "23:59:59.25": "23:59:59.25", "00:00:00.000000001": "00:00:00.000000001"}
	for in, want := range cases {
		v, err := ParseTimeOfDay(in)
		if err != nil || FormatTimeOfDay(v) != want {
			t.Errorf("%q → %v %v, want %s", in, v, err, want)
		}
	}
	for _, bad := range []string{"24:00:00", "9:30", "09:60", "09:30:00.1234567890", "09:30:00Z"} {
		if _, err := ParseTimeOfDay(bad); err == nil {
			t.Errorf("%q accepted", bad)
		}
	}
}

func TestPlainDateTime_HasNoZone(t *testing.T) {
	v, err := ParsePlainDateTime("2026-12-13T10:00:00")
	if err != nil || FormatPlainDateTime(v) != "2026-12-13T10:00:00" {
		t.Fatalf("%v %v", v, err)
	}
	for _, bad := range []string{"2026-12-13T10:00:00Z", "2026-12-13T10:00:00+01:00", "2026-12-13 10:00:00", "2026-12-13"} {
		if _, err := ParsePlainDateTime(bad); err == nil {
			t.Errorf("%q accepted", bad)
		}
	}
	if got := PlainDateTimeOf(PlainDateTimeTime(v)); !proto.Equal(got, v) {
		t.Errorf("time.Time round trip: %v", got)
	}
}

func TestYearMonthAndMonthDay(t *testing.T) {
	ym, err := ParseYearMonth("2026-12")
	if err != nil || FormatYearMonth(ym) != "2026-12" || YearMonthTime(ym).Day() != 1 {
		t.Fatalf("%v %v", ym, err)
	}
	if _, err := ParseYearMonth("2026-00"); err == nil {
		t.Error("month 0 accepted")
	}
	md, err := ParseMonthDay("--02-29")
	if err != nil || FormatMonthDay(md) != "--02-29" || MonthDayText(md) != "02-29" {
		t.Fatalf("%v %v", md, err)
	}
	if md2, err := ParseMonthDay("12-24"); err != nil || FormatMonthDay(md2) != "--12-24" {
		t.Errorf("stored form: %v %v", md2, err)
	}
	if _, err := ParseMonthDay("--02-30"); err == nil {
		t.Error("February 30 accepted")
	}
}

func TestPeriod_CanonicalKeepsWeeksAndRefusesTimeParts(t *testing.T) {
	cases := map[string]string{"P1Y2M3W4D": "P1Y2M3W4D", "P0D": "P0D", "P1W": "P1W", "-P1M": "-P1M", "P0Y1D": "P1D", "P12M": "P12M"}
	for in, want := range cases {
		p, err := ParsePeriod(in)
		if err != nil || FormatPeriod(p) != want {
			t.Errorf("%q → %v %v, want %s", in, p, err, want)
		}
	}
	for _, bad := range []string{"PT1H", "P1DT1H", "P", "1Y", "P1D1Y", "P1.5D", "P-1D"} {
		if _, err := ParsePeriod(bad); err == nil {
			t.Errorf("%q accepted", bad)
		}
	}
	if err := CheckPeriod(&timepb.Period{Months: 1, Days: -3}); err == nil {
		t.Error("mixed signs accepted")
	}
	if got := FormatPeriod(&timepb.Period{}); got != "P0D" {
		t.Errorf("empty = %s", got)
	}
}

func TestAddPeriod_ClampsToTheMonthsLastDay(t *testing.T) {
	jan31 := &timepb.Date{Year: 2026, Month: 1, Day: 31}
	cases := []struct {
		p    *timepb.Period
		want string
	}{
		{&timepb.Period{Months: 1}, "2026-02-28"},
		{&timepb.Period{Years: 2, Months: 1}, "2028-02-29"},
		{&timepb.Period{Months: -13}, "2024-12-31"},
		{&timepb.Period{Weeks: 1, Days: 1}, "2026-02-08"},
		{&timepb.Period{Months: 11}, "2026-12-31"},
		{&timepb.Period{Months: 12}, "2027-01-31"},
	}
	for _, c := range cases {
		if got := FormatDate(AddPeriod(jan31, c.p)); got != c.want {
			t.Errorf("%s + %s = %s, want %s", FormatDate(jan31), FormatPeriod(c.p), got, c.want)
		}
	}
}

func TestZonedDateTime_RFC9557(t *testing.T) {
	z, err := ParseZonedDateTime("2026-12-13T10:00:00+01:00[Europe/Prague]")
	if err != nil {
		t.Fatal(err)
	}
	if got := z.Instant.AsTime().UTC().Format(time.RFC3339); got != "2026-12-13T09:00:00Z" {
		t.Errorf("instant %s", got)
	}
	if got := FormatZonedDateTime(z); got != "2026-12-13T10:00:00+01:00[Europe/Prague]" {
		t.Errorf("format %s", got)
	}
	// Summer time: the zone's own offset.
	summer := &timepb.ZonedDateTime{Instant: timestamppb.New(time.Date(2026, 7, 1, 8, 0, 0, 0, time.UTC)), TimeZone: "Europe/Prague"}
	if got := FormatZonedDateTime(summer); got != "2026-07-01T10:00:00+02:00[Europe/Prague]" {
		t.Errorf("summer %s", got)
	}
	// Without an offset the wall time is read in the zone.
	if z2, err := ParseZonedDateTime("2026-07-01T10:00:00[Europe/Prague]"); err != nil || !z2.Instant.AsTime().Equal(summer.Instant.AsTime()) {
		t.Errorf("no offset: %v %v", z2, err)
	}
	for _, bad := range []string{
		"2026-12-13T10:00:00+02:00[Europe/Prague]", // the zone is +01:00 in December
		"2026-12-13T10:00:00+01:00[Mars/Olympus]",
		"2026-12-13T10:00:00+01:00",
		"2026-12-13T10:00:00+01:00[Local]",
	} {
		if _, err := ParseZonedDateTime(bad); err == nil {
			t.Errorf("%q accepted", bad)
		}
	}
}

func TestCheckTimeZone(t *testing.T) {
	for _, ok := range []string{"Europe/Prague", "UTC", "America/Argentina/Buenos_Aires"} {
		if err := CheckTimeZone(ok); err != nil {
			t.Errorf("%s: %v", ok, err)
		}
	}
	for _, bad := range []string{"", "Local", "Europe/Atlantis", "../etc/passwd", "/etc/localtime"} {
		if err := CheckTimeZone(bad); err == nil {
			t.Errorf("%q accepted", bad)
		}
	}
}

func TestRangeLiteral_RoundTripsPostgresOutput(t *testing.T) {
	if got := RangeLiteral(Bound{Text: "2026-01-01"}, Bound{Unbounded: true}); got != `["2026-01-01",)` {
		t.Errorf("literal %s", got)
	}
	cases := []struct {
		in         string
		start, end Bound
	}{
		{"[2026-01-01,2026-02-01)", Bound{Text: "2026-01-01"}, Bound{Text: "2026-02-01"}},
		{`["2026-01-01 10:00:00+00","2026-01-01 11:00:00+00")`, Bound{Text: "2026-01-01 10:00:00+00"}, Bound{Text: "2026-01-01 11:00:00+00"}},
		{"(,5)", Bound{Unbounded: true}, Bound{Text: "5"}},
		{"[5,)", Bound{Text: "5"}, Bound{Unbounded: true}},
		{"(,)", Bound{Unbounded: true}, Bound{Unbounded: true}},
	}
	for _, c := range cases {
		s, e, err := ParseRangeLiteral(c.in)
		if err != nil || s != c.start || e != c.end {
			t.Errorf("%s → %+v %+v %v", c.in, s, e, err)
		}
	}
	for _, bad := range []string{"empty", "[1,5]", "(1,5)", "[1)", "x"} {
		if _, _, err := ParseRangeLiteral(bad); err == nil {
			t.Errorf("%q accepted", bad)
		}
	}
}

func TestRangeChecks_StartBeforeEnd(t *testing.T) {
	one, two := int32(1), int32(2)
	if err := CheckInt32Range(&timepb.Int32Range{Start: &two, End: &one}); err == nil || !strings.Contains(err.Error(), "before") {
		t.Errorf("reversed accepted: %v", err)
	}
	if err := CheckInt32Range(&timepb.Int32Range{Start: &one, End: &one}); err == nil {
		t.Error("empty range accepted")
	}
	if err := CheckInt32Range(&timepb.Int32Range{End: &one}); err != nil {
		t.Errorf("unbounded start: %v", err)
	}
	if err := CheckDateRange(&timepb.DateRange{Start: &timepb.Date{Year: 2026, Month: 2, Day: 30}}); err == nil {
		t.Error("bad start date accepted")
	}
}
