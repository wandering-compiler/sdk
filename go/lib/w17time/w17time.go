// Package w17time is the one place the w17.time value messages
// (w17/time/time.proto) are written, read and checked: their JSON string
// forms, their conversions to and from time.Time for the database
// drivers, the canonical text a PERIOD or a MONTH_DAY is stored as, and
// the PostgreSQL range literal a RANGE binds as.
//
// The REST gateway, the generated storage code (through dqlbind) and the
// e2e tooling all call it, so a value has one spelling on every hop.
//
// Time zones are checked against the IANA database this package embeds
// (time/tzdata): the set of zones a binary accepts is the one it was
// built with, not the host's.
package w17time

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
	_ "time/tzdata" // the zone database every check below resolves against

	timepb "github.com/wandering-compiler/sdk/go/pb/w17/time"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// ---------------------------------------------------------------- Date

// FormatDate writes "2026-12-13".
func FormatDate(d *timepb.Date) string {
	return fmt.Sprintf("%04d-%02d-%02d", d.GetYear(), d.GetMonth(), d.GetDay())
}

// ParseDate reads "2026-12-13" and checks it.
func ParseDate(s string) (*timepb.Date, error) {
	y, m, d, ok := splitDate(s)
	if !ok {
		return nil, fmt.Errorf("%q is not a date (YYYY-MM-DD)", s)
	}
	out := &timepb.Date{Year: y, Month: m, Day: d}
	return out, CheckDate(out)
}

// CheckDate refuses a date that is not on the calendar: year 1..9999,
// month 1..12, a day the month has.
func CheckDate(d *timepb.Date) error {
	if d == nil {
		return errors.New("date is missing")
	}
	return checkYMD(d.GetYear(), d.GetMonth(), d.GetDay())
}

// DateTime is the date as midnight UTC, what a driver binds to a DATE
// column. Only its calendar fields mean anything.
func DateTime(d *timepb.Date) time.Time {
	return time.Date(int(d.GetYear()), time.Month(d.GetMonth()), int(d.GetDay()), 0, 0, 0, 0, time.UTC)
}

// DateOf is the calendar date a scanned DATE column holds (its own
// fields, in whatever location the driver gave it).
func DateOf(t time.Time) *timepb.Date {
	return &timepb.Date{Year: int32(t.Year()), Month: int32(t.Month()), Day: int32(t.Day())}
}

// ----------------------------------------------------------- TimeOfDay

// FormatTimeOfDay writes "09:30:00", with the fraction only when there
// is one ("09:30:00.25").
func FormatTimeOfDay(t *timepb.TimeOfDay) string {
	return fmt.Sprintf("%02d:%02d:%02d", t.GetHours(), t.GetMinutes(), t.GetSeconds()) + fraction(t.GetNanos())
}

// ParseTimeOfDay reads "09:30", "09:30:00" or "09:30:00.123456789" and
// checks it.
func ParseTimeOfDay(s string) (*timepb.TimeOfDay, error) {
	h, m, sec, n, ok := splitClock(s)
	if !ok {
		return nil, fmt.Errorf("%q is not a time of day (HH:MM:SS)", s)
	}
	out := &timepb.TimeOfDay{Hours: h, Minutes: m, Seconds: sec, Nanos: n}
	return out, CheckTimeOfDay(out)
}

// CheckTimeOfDay refuses a time that is not on the clock.
func CheckTimeOfDay(t *timepb.TimeOfDay) error {
	if t == nil {
		return errors.New("time of day is missing")
	}
	return checkClock(t.GetHours(), t.GetMinutes(), t.GetSeconds(), t.GetNanos())
}

// TimeOfDayTime is the time on 1970-01-01 UTC, what a driver binds to a
// TIME column. Only the clock means anything.
func TimeOfDayTime(t *timepb.TimeOfDay) time.Time {
	return time.Date(1970, 1, 1, int(t.GetHours()), int(t.GetMinutes()), int(t.GetSeconds()), int(t.GetNanos()), time.UTC)
}

// TimeOfDayText is the text a TIME column is written as where the
// column is text (SQLite) — the same as the JSON form, always with the
// seconds.
func TimeOfDayText(t *timepb.TimeOfDay) string { return FormatTimeOfDay(t) }

// TimeOfDayOf is the clock of a scanned TIME column.
func TimeOfDayOf(t time.Time) *timepb.TimeOfDay {
	return &timepb.TimeOfDay{Hours: int32(t.Hour()), Minutes: int32(t.Minute()), Seconds: int32(t.Second()), Nanos: int32(t.Nanosecond())}
}

// ------------------------------------------------------- PlainDateTime

// FormatPlainDateTime writes "2026-12-13T10:00:00" (fraction when set).
func FormatPlainDateTime(p *timepb.PlainDateTime) string {
	return fmt.Sprintf("%04d-%02d-%02dT%02d:%02d:%02d", p.GetYear(), p.GetMonth(), p.GetDay(),
		p.GetHours(), p.GetMinutes(), p.GetSeconds()) + fraction(p.GetNanos())
}

// ParsePlainDateTime reads "2026-12-13T10:00[:00[.fff]]" (no zone, no
// offset) and checks it.
func ParsePlainDateTime(s string) (*timepb.PlainDateTime, error) {
	i := strings.IndexByte(s, 'T')
	if i < 0 {
		return nil, fmt.Errorf("%q is not a date-time without a zone (YYYY-MM-DDTHH:MM:SS)", s)
	}
	y, mo, d, ok1 := splitDate(s[:i])
	h, mi, sec, n, ok2 := splitClock(s[i+1:])
	if !ok1 || !ok2 {
		return nil, fmt.Errorf("%q is not a date-time without a zone (YYYY-MM-DDTHH:MM:SS)", s)
	}
	out := &timepb.PlainDateTime{Year: y, Month: mo, Day: d, Hours: h, Minutes: mi, Seconds: sec, Nanos: n}
	return out, CheckPlainDateTime(out)
}

// CheckPlainDateTime refuses a date or a time that does not exist.
func CheckPlainDateTime(p *timepb.PlainDateTime) error {
	if p == nil {
		return errors.New("date-time is missing")
	}
	if err := checkYMD(p.GetYear(), p.GetMonth(), p.GetDay()); err != nil {
		return err
	}
	return checkClock(p.GetHours(), p.GetMinutes(), p.GetSeconds(), p.GetNanos())
}

// PlainDateTimeTime is the wall time as a UTC time.Time, what a driver
// binds to a TIMESTAMP (without time zone) column.
func PlainDateTimeTime(p *timepb.PlainDateTime) time.Time {
	return time.Date(int(p.GetYear()), time.Month(p.GetMonth()), int(p.GetDay()),
		int(p.GetHours()), int(p.GetMinutes()), int(p.GetSeconds()), int(p.GetNanos()), time.UTC)
}

// PlainDateTimeOf is the wall time of a scanned TIMESTAMP column (its
// own fields; the location a driver attached is not a zone of the value).
func PlainDateTimeOf(t time.Time) *timepb.PlainDateTime {
	return &timepb.PlainDateTime{Year: int32(t.Year()), Month: int32(t.Month()), Day: int32(t.Day()),
		Hours: int32(t.Hour()), Minutes: int32(t.Minute()), Seconds: int32(t.Second()), Nanos: int32(t.Nanosecond())}
}

// ----------------------------------------------------------- YearMonth

// FormatYearMonth writes "2026-12".
func FormatYearMonth(v *timepb.YearMonth) string {
	return fmt.Sprintf("%04d-%02d", v.GetYear(), v.GetMonth())
}

// ParseYearMonth reads "2026-12" and checks it.
func ParseYearMonth(s string) (*timepb.YearMonth, error) {
	if len(s) != 7 || s[4] != '-' {
		return nil, fmt.Errorf("%q is not a year and month (YYYY-MM)", s)
	}
	y, ok1 := digits(s[0:4])
	m, ok2 := digits(s[5:7])
	if !ok1 || !ok2 {
		return nil, fmt.Errorf("%q is not a year and month (YYYY-MM)", s)
	}
	out := &timepb.YearMonth{Year: y, Month: m}
	return out, CheckYearMonth(out)
}

// CheckYearMonth refuses a year outside 1..9999 or a month outside 1..12.
func CheckYearMonth(v *timepb.YearMonth) error {
	if v == nil {
		return errors.New("year and month is missing")
	}
	return checkYMD(v.GetYear(), v.GetMonth(), 1)
}

// YearMonthTime is the month's first day at midnight UTC, the DATE a
// YEAR_MONTH column stores.
func YearMonthTime(v *timepb.YearMonth) time.Time {
	return time.Date(int(v.GetYear()), time.Month(v.GetMonth()), 1, 0, 0, 0, 0, time.UTC)
}

// YearMonthOf is the month of a scanned YEAR_MONTH column.
func YearMonthOf(t time.Time) *timepb.YearMonth {
	return &timepb.YearMonth{Year: int32(t.Year()), Month: int32(t.Month())}
}

// ------------------------------------------------------------ MonthDay

// FormatMonthDay writes the ISO 8601 "--12-24".
func FormatMonthDay(v *timepb.MonthDay) string {
	return "--" + MonthDayText(v)
}

// MonthDayText is the "12-24" a MONTH_DAY column stores (sorts in
// calendar order).
func MonthDayText(v *timepb.MonthDay) string {
	return fmt.Sprintf("%02d-%02d", v.GetMonth(), v.GetDay())
}

// ParseMonthDay reads "--12-24" (the JSON form) or "12-24" (the stored
// form) and checks it.
func ParseMonthDay(s string) (*timepb.MonthDay, error) {
	t := strings.TrimPrefix(s, "--")
	if len(t) != 5 || t[2] != '-' {
		return nil, fmt.Errorf("%q is not a day of the year (--MM-DD)", s)
	}
	m, ok1 := digits(t[0:2])
	d, ok2 := digits(t[3:5])
	if !ok1 || !ok2 {
		return nil, fmt.Errorf("%q is not a day of the year (--MM-DD)", s)
	}
	out := &timepb.MonthDay{Month: m, Day: d}
	return out, CheckMonthDay(out)
}

// CheckMonthDay refuses a day no year has; February 29 is valid.
func CheckMonthDay(v *timepb.MonthDay) error {
	if v == nil {
		return errors.New("day of the year is missing")
	}
	return checkYMD(2000, v.GetMonth(), v.GetDay()) // a leap year: February 29 exists
}

// -------------------------------------------------------------- Period

// FormatPeriod writes the canonical ISO 8601 form: "P1Y2M3W4D", zero
// parts left out, "P0D" for the empty period, a leading "-" when the
// parts are negative. Weeks stay weeks.
func FormatPeriod(p *timepb.Period) string {
	y, m, w, d := p.GetYears(), p.GetMonths(), p.GetWeeks(), p.GetDays()
	neg := y < 0 || m < 0 || w < 0 || d < 0
	if neg {
		y, m, w, d = -y, -m, -w, -d
	}
	var b strings.Builder
	if neg {
		b.WriteByte('-')
	}
	b.WriteByte('P')
	for _, part := range []struct {
		n    int32
		unit byte
	}{{y, 'Y'}, {m, 'M'}, {w, 'W'}, {d, 'D'}} {
		if part.n != 0 {
			b.WriteString(strconv.Itoa(int(part.n)))
			b.WriteByte(part.unit)
		}
	}
	if b.Len() == 1 || (neg && b.Len() == 2) {
		return "P0D"
	}
	return b.String()
}

// ParsePeriod reads an ISO 8601 calendar period ("P1Y2M3W4D", "-P1M",
// "P0D"); a time part ("PT1H") is an INTERVAL, not a period, and is
// refused.
func ParsePeriod(s string) (*timepb.Period, error) {
	bad := func() (*timepb.Period, error) {
		return nil, fmt.Errorf("%q is not a calendar period (ISO 8601, e.g. P1Y2M3W4D)", s)
	}
	t := s
	neg := strings.HasPrefix(t, "-")
	if neg {
		t = t[1:]
	}
	if !strings.HasPrefix(t, "P") || len(t) < 3 {
		return bad()
	}
	t = t[1:]
	if strings.ContainsAny(t, "Tt") {
		return nil, fmt.Errorf("%q has a time part: a period counts years, months, weeks and days (an exact length is an INTERVAL)", s)
	}
	out := &timepb.Period{}
	order := "YMWD"
	last := -1
	for len(t) > 0 {
		i := 0
		for i < len(t) && t[i] >= '0' && t[i] <= '9' {
			i++
		}
		if i == 0 || i == len(t) {
			return bad()
		}
		n, err := strconv.ParseInt(t[:i], 10, 32)
		if err != nil {
			return bad()
		}
		pos := strings.IndexByte(order, t[i])
		if pos <= last {
			return bad()
		}
		last = pos
		v := int32(n)
		if neg {
			v = -v
		}
		switch t[i] {
		case 'Y':
			out.Years = v
		case 'M':
			out.Months = v
		case 'W':
			out.Weeks = v
		case 'D':
			out.Days = v
		}
		t = t[i+1:]
	}
	return out, CheckPeriod(out)
}

// CheckPeriod refuses parts of mixed sign ("+1 month −3 days" has no
// single ISO spelling and no single meaning).
func CheckPeriod(p *timepb.Period) error {
	if p == nil {
		return errors.New("period is missing")
	}
	var pos, neg bool
	for _, n := range []int32{p.GetYears(), p.GetMonths(), p.GetWeeks(), p.GetDays()} {
		pos = pos || n > 0
		neg = neg || n < 0
	}
	if pos && neg {
		return errors.New("a period's parts must all have the same sign")
	}
	return nil
}

// AddPeriod adds a period to a date the calendar way: years and months
// first (a day past the month's end lands on its last day — January 31
// plus one month is February 28 or 29), then weeks and days.
func AddPeriod(d *timepb.Date, p *timepb.Period) *timepb.Date {
	y := int(d.GetYear()) + int(p.GetYears())
	m := int(d.GetMonth()) + int(p.GetMonths())
	y += (m - 1) / 12
	m = (m-1)%12 + 1
	if m <= 0 {
		m += 12
		y--
	}
	day := int(d.GetDay())
	if last := daysIn(y, m); day > last {
		day = last
	}
	t := time.Date(y, time.Month(m), day, 0, 0, 0, 0, time.UTC).AddDate(0, 0, int(p.GetWeeks())*7+int(p.GetDays()))
	return DateOf(t)
}

// ------------------------------------------------------- ZonedDateTime

// CheckTimeZone refuses a name that is not an IANA zone of the embedded
// database. "Local" is refused: it is the host's zone, not a value.
func CheckTimeZone(name string) error {
	if name == "" {
		return errors.New("time zone is missing")
	}
	if name == "Local" || strings.HasPrefix(name, "/") || strings.Contains(name, "..") {
		return fmt.Errorf("%q is not an IANA time zone", name)
	}
	if _, err := time.LoadLocation(name); err != nil {
		return fmt.Errorf("%q is not an IANA time zone", name)
	}
	return nil
}

// FormatZonedDateTime writes RFC 9557: the wall time in the zone, its
// offset, and the zone — "2026-12-13T10:00:00+01:00[Europe/Prague]".
func FormatZonedDateTime(z *timepb.ZonedDateTime) string {
	loc, err := time.LoadLocation(z.GetTimeZone())
	if err != nil {
		loc = time.UTC
	}
	t := z.GetInstant().AsTime().In(loc)
	return t.Format("2006-01-02T15:04:05.999999999Z07:00") + "[" + z.GetTimeZone() + "]"
}

// ParseZonedDateTime reads RFC 9557. With an offset
// ("2026-12-13T10:00:00+01:00[Europe/Prague]") the offset fixes the
// instant and must be the zone's offset at it; without one
// ("2026-12-13T10:00:00[Europe/Prague]") the wall time is read in the
// zone (a time a clock change skips moves forward, one it repeats takes
// the earlier instant).
func ParseZonedDateTime(s string) (*timepb.ZonedDateTime, error) {
	bad := func() (*timepb.ZonedDateTime, error) {
		return nil, fmt.Errorf("%q is not a zoned date-time (RFC 9557, e.g. 2026-12-13T10:00:00+01:00[Europe/Prague])", s)
	}
	open := strings.IndexByte(s, '[')
	if open < 0 || !strings.HasSuffix(s, "]") {
		return bad()
	}
	zone := s[open+1 : len(s)-1]
	zone = strings.TrimPrefix(zone, "!") // RFC 9557 critical flag
	if err := CheckTimeZone(zone); err != nil {
		return nil, err
	}
	loc, _ := time.LoadLocation(zone)
	head := s[:open]
	if t, err := time.Parse(time.RFC3339Nano, head); err == nil {
		_, want := t.In(loc).Zone()
		_, got := t.Zone()
		if want != got {
			return nil, fmt.Errorf("%q: the offset is not %s's offset at that time", s, zone)
		}
		return &timepb.ZonedDateTime{Instant: timestamppb.New(t), TimeZone: zone}, nil
	}
	p, err := ParsePlainDateTime(head)
	if err != nil {
		return bad()
	}
	t := time.Date(int(p.GetYear()), time.Month(p.GetMonth()), int(p.GetDay()), int(p.GetHours()), int(p.GetMinutes()), int(p.GetSeconds()), int(p.GetNanos()), loc)
	return &timepb.ZonedDateTime{Instant: timestamppb.New(t), TimeZone: zone}, nil
}

// CheckZonedDateTime refuses a missing instant or an unknown zone.
func CheckZonedDateTime(z *timepb.ZonedDateTime) error {
	if z == nil || z.GetInstant() == nil {
		return errors.New("zoned date-time is missing its instant")
	}
	if err := z.GetInstant().CheckValid(); err != nil {
		return err
	}
	return CheckTimeZone(z.GetTimeZone())
}

// -------------------------------------------------------------- Ranges

// Bound is one end of a range as text: the element's PostgreSQL input
// form, or "" when the end is unbounded.
type Bound struct {
	Text      string
	Unbounded bool
}

// RangeLiteral is the PostgreSQL range input "[start,end)" a RANGE binds
// as, an unbounded end left empty. Bounds are quoted, so a timestamp's
// space or sign is part of the value.
func RangeLiteral(start, end Bound) string {
	q := func(b Bound) string {
		if b.Unbounded {
			return ""
		}
		return `"` + b.Text + `"`
	}
	return "[" + q(start) + "," + q(end) + ")"
}

// ParseRangeLiteral reads PostgreSQL's range output: "[a,b)", "(,b)",
// "[a,)", quoted bounds. Only half-open ranges are w17 ranges: an
// inclusive end, an exclusive start or "empty" (which w17 never writes)
// is an error.
func ParseRangeLiteral(s string) (start, end Bound, err error) {
	if s == "empty" {
		return start, end, errors.New(`the range is "empty", which a w17 range never is (its start is before its end)`)
	}
	if len(s) < 3 {
		return start, end, fmt.Errorf("%q is not a range", s)
	}
	lo, hi := s[0], s[len(s)-1]
	body := s[1 : len(s)-1]
	parts, err := splitRangeBody(body)
	if err != nil {
		return start, end, fmt.Errorf("%q: %w", s, err)
	}
	start, end = parts[0], parts[1]
	if hi != ')' && !(hi == ']' && end.Unbounded) {
		return start, end, fmt.Errorf("%q has an inclusive end; w17 ranges are [start, end)", s)
	}
	if lo != '[' && !(lo == '(' && start.Unbounded) {
		return start, end, fmt.Errorf("%q has an exclusive start; w17 ranges are [start, end)", s)
	}
	return start, end, nil
}

func splitRangeBody(body string) ([2]Bound, error) {
	var out [2]Bound
	i := 0
	for k := 0; k < 2; k++ {
		var b strings.Builder
		quoted := false
		empty := true
		for i < len(body) {
			c := body[i]
			if c == '"' {
				quoted = !quoted
				empty = false
				i++
				continue
			}
			if c == '\\' && i+1 < len(body) {
				b.WriteByte(body[i+1])
				empty = false
				i += 2
				continue
			}
			if c == ',' && !quoted {
				break
			}
			b.WriteByte(c)
			empty = false
			i++
		}
		out[k] = Bound{Text: b.String(), Unbounded: empty}
		if k == 0 {
			if i >= len(body) || body[i] != ',' {
				return out, errors.New("a range has two bounds")
			}
			i++
		}
	}
	if i != len(body) {
		return out, errors.New("a range has two bounds")
	}
	return out, nil
}

// CheckOrder refuses a range whose start is not before its end (both
// bounded). less reports start < end for the element.
func CheckOrder(bounded bool, less bool) error {
	if bounded && !less {
		return errors.New("a range's start must be before its end")
	}
	return nil
}

// CheckDateRange checks both bounds and their order.
func CheckDateRange(r *timepb.DateRange) error {
	if r == nil {
		return errors.New("range is missing")
	}
	start, end := r.GetStart(), r.GetEnd()
	if start != nil {
		if err := CheckDate(start); err != nil {
			return fmt.Errorf("start: %w", err)
		}
	}
	if end != nil {
		if err := CheckDate(end); err != nil {
			return fmt.Errorf("end: %w", err)
		}
	}
	both := start != nil && end != nil
	return CheckOrder(both, both && DateTime(start).Before(DateTime(end)))
}

// CheckInstantRange checks both bounds and their order.
func CheckInstantRange(r *timepb.InstantRange) error {
	if r == nil {
		return errors.New("range is missing")
	}
	start, end := r.GetStart(), r.GetEnd()
	for name, b := range map[string]*timestamppb.Timestamp{"start": start, "end": end} {
		if b != nil {
			if err := b.CheckValid(); err != nil {
				return fmt.Errorf("%s: %w", name, err)
			}
		}
	}
	both := start != nil && end != nil
	return CheckOrder(both, both && start.AsTime().Before(end.AsTime()))
}

// CheckPlainDateTimeRange checks both bounds and their order.
func CheckPlainDateTimeRange(r *timepb.PlainDateTimeRange) error {
	if r == nil {
		return errors.New("range is missing")
	}
	start, end := r.GetStart(), r.GetEnd()
	if start != nil {
		if err := CheckPlainDateTime(start); err != nil {
			return fmt.Errorf("start: %w", err)
		}
	}
	if end != nil {
		if err := CheckPlainDateTime(end); err != nil {
			return fmt.Errorf("end: %w", err)
		}
	}
	both := start != nil && end != nil
	return CheckOrder(both, both && PlainDateTimeTime(start).Before(PlainDateTimeTime(end)))
}

// CheckInt32Range checks the order of the bounds.
func CheckInt32Range(r *timepb.Int32Range) error {
	if r == nil {
		return errors.New("range is missing")
	}
	both := r.Start != nil && r.End != nil
	return CheckOrder(both, both && r.GetStart() < r.GetEnd())
}

// CheckInt64Range checks the order of the bounds.
func CheckInt64Range(r *timepb.Int64Range) error {
	if r == nil {
		return errors.New("range is missing")
	}
	both := r.Start != nil && r.End != nil
	return CheckOrder(both, both && r.GetStart() < r.GetEnd())
}

// CheckDecimalRange checks that both bounds are decimals and in order.
func CheckDecimalRange(r *timepb.DecimalRange) error {
	if r == nil {
		return errors.New("range is missing")
	}
	var lo, hi float64
	var err error
	if r.Start != nil {
		if lo, err = strconv.ParseFloat(r.GetStart(), 64); err != nil {
			return fmt.Errorf("start: %q is not a decimal", r.GetStart())
		}
	}
	if r.End != nil {
		if hi, err = strconv.ParseFloat(r.GetEnd(), 64); err != nil {
			return fmt.Errorf("end: %q is not a decimal", r.GetEnd())
		}
	}
	return CheckOrder(r.Start != nil && r.End != nil, lo < hi)
}

// ------------------------------------------------------------- helpers

func fraction(n int32) string {
	if n == 0 {
		return ""
	}
	s := fmt.Sprintf(".%09d", n)
	return strings.TrimRight(s, "0")
}

func digits(s string) (int32, bool) {
	if s == "" {
		return 0, false
	}
	var n int32
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return 0, false
		}
		n = n*10 + int32(s[i]-'0')
	}
	return n, true
}

func splitDate(s string) (y, m, d int32, ok bool) {
	if len(s) != 10 || s[4] != '-' || s[7] != '-' {
		return 0, 0, 0, false
	}
	var ok1, ok2, ok3 bool
	y, ok1 = digits(s[0:4])
	m, ok2 = digits(s[5:7])
	d, ok3 = digits(s[8:10])
	return y, m, d, ok1 && ok2 && ok3
}

// splitClock reads HH:MM, HH:MM:SS or HH:MM:SS.f{1,9}.
func splitClock(s string) (h, m, sec, n int32, ok bool) {
	if len(s) < 5 || s[2] != ':' {
		return 0, 0, 0, 0, false
	}
	var ok1, ok2 bool
	h, ok1 = digits(s[0:2])
	m, ok2 = digits(s[3:5])
	if !ok1 || !ok2 {
		return 0, 0, 0, 0, false
	}
	rest := s[5:]
	if rest == "" {
		return h, m, 0, 0, true
	}
	if len(rest) < 3 || rest[0] != ':' {
		return 0, 0, 0, 0, false
	}
	sec, ok = digits(rest[1:3])
	if !ok {
		return 0, 0, 0, 0, false
	}
	rest = rest[3:]
	if rest == "" {
		return h, m, sec, 0, true
	}
	if rest[0] != '.' || len(rest) < 2 || len(rest) > 10 {
		return 0, 0, 0, 0, false
	}
	frac := rest[1:] + strings.Repeat("0", 9-(len(rest)-1))
	n, ok = digits(frac)
	return h, m, sec, n, ok
}

func checkYMD(y, m, d int32) error {
	if y < 1 || y > 9999 {
		return fmt.Errorf("year %d is outside 1..9999", y)
	}
	if m < 1 || m > 12 {
		return fmt.Errorf("month %d is outside 1..12", m)
	}
	if d < 1 || int(d) > daysIn(int(y), int(m)) {
		return fmt.Errorf("%04d-%02d has no day %d", y, m, d)
	}
	return nil
}

func checkClock(h, m, s, n int32) error {
	if h < 0 || h > 23 || m < 0 || m > 59 || s < 0 || s > 59 || n < 0 || n > 999_999_999 {
		return fmt.Errorf("%02d:%02d:%02d is not a time of day", h, m, s)
	}
	return nil
}

func daysIn(y, m int) int {
	return time.Date(y, time.Month(m)+1, 0, 0, 0, 0, 0, time.UTC).Day()
}
