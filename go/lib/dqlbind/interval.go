package dqlbind

import (
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"google.golang.org/protobuf/types/known/durationpb"
)

// A google.protobuf.Duration field stored in an INTERVAL column (`type:
// INTERVAL`): PostgreSQL's INTERVAL, SQLite's TEXT. MySQL has no interval
// type and its migrator refuses the column.
//
// Writing: [DurationOrNull] binds the one canonical text form, `PT<seconds>S`
// with the sign on the number and as many fraction digits as the value needs
// (`PT5400S`, `PT5400.5S`, `PT-1.5S`) — ISO 8601 with designators, which
// PostgreSQL parses into an interval (keeping microseconds, its resolution)
// and which SQLite stores as the column's text.
//
// Reading: [ScanDuration] parses every text form the column can come back
// in — PostgreSQL's output in each IntervalStyle (postgres, the default;
// iso_8601; sql_standard; postgres_verbose) and the canonical form — into
// seconds and nanoseconds. Months and years, which an interval written by
// other means can carry, count as PostgreSQL's EXTRACT(EPOCH FROM …) counts
// them: a year is 365.25 days, a month 30 days, a day 24 hours.
//
// The canonical text does not sort or compare as a duration on SQLite (it is
// text there); on PostgreSQL the column is a real interval.

// maxDurationSeconds is google.protobuf.Duration's range: ±10 000 years.
const maxDurationSeconds = 315_576_000_000

const (
	secondsPerDay  = 86_400
	secondsPerYear = 31_557_600 // 365.25 days, as PostgreSQL's EPOCH counts a year
)

// DurationOrNull is the bind value of a google.protobuf.Duration request
// field written to an INTERVAL column: nil for an unset field (SQL NULL), the
// canonical text otherwise.
func DurationOrNull(d *durationpb.Duration) any {
	if d == nil {
		return nil
	}
	return formatInterval(d.GetSeconds(), int64(d.GetNanos()))
}

// ScanDuration is the sql.Scanner a generated scan reads an INTERVAL column
// into when the destination is a google.protobuf.Duration field:
// `rows.Scan(dqlbind.ScanDuration(&budget))`. A NULL leaves the field nil.
func ScanDuration(dst **durationpb.Duration) sql.Scanner { return durationScanner{dst: dst} }

type durationScanner struct{ dst **durationpb.Duration }

func (s durationScanner) Scan(src any) error {
	if src == nil {
		*s.dst = nil
		return nil
	}
	secs, nanos, err := intervalFromDriver(src)
	if err != nil {
		return err
	}
	*s.dst = &durationpb.Duration{Seconds: secs, Nanos: int32(nanos)}
	return nil
}

// Interval is the cross-op variable an intermediate op scans an INTERVAL
// column into and a later op of the same method binds. It reads every form
// [ScanDuration] reads, and binds the canonical text. The projection of an
// intermediate op is NOT NULL, so a NULL is an error, as is a value past
// time.Duration's ±292 years.
type Interval time.Duration

// Scan implements sql.Scanner.
func (iv *Interval) Scan(src any) error {
	if src == nil {
		return errors.New("dqlbind: NULL scanned into a NOT NULL interval")
	}
	secs, nanos, err := intervalFromDriver(src)
	if err != nil {
		return err
	}
	const maxDurSecs = int64(1<<63-1) / int64(time.Second)
	if secs > maxDurSecs || secs < -maxDurSecs {
		return fmt.Errorf("dqlbind: interval of %d seconds does not fit a cross-op value (±292 years)", secs)
	}
	*iv = Interval(time.Duration(secs)*time.Second + time.Duration(nanos))
	return nil
}

// Value implements driver.Valuer: the canonical text.
func (iv Interval) Value() (driver.Value, error) {
	d := time.Duration(iv)
	return formatInterval(int64(d/time.Second), int64(d%time.Second)), nil
}

func intervalFromDriver(src any) (int64, int64, error) {
	switch v := src.(type) {
	case string:
		return parseInterval(v)
	case []byte:
		return parseInterval(string(v))
	case int64:
		// A bare number is seconds, as PostgreSQL reads one.
		if v > maxDurationSeconds || v < -maxDurationSeconds {
			return 0, 0, fmt.Errorf("dqlbind: interval of %d seconds is outside google.protobuf.Duration's ±10000 years", v)
		}
		return v, 0, nil
	}
	return 0, 0, fmt.Errorf("dqlbind: cannot scan %T into an interval", src)
}

// formatInterval renders seconds + nanoseconds (any signs, any carry) as the
// canonical `PT<seconds>[.<fraction>]S`.
func formatInterval(secs, nanos int64) string {
	secs, nanos = normalizeSecNanos(secs, nanos)
	neg := secs < 0 || nanos < 0
	if neg {
		secs, nanos = -secs, -nanos
	}
	var b strings.Builder
	b.WriteString("PT")
	if neg {
		b.WriteByte('-')
	}
	b.WriteString(strconv.FormatInt(secs, 10))
	if nanos != 0 {
		frac := fmt.Sprintf("%09d", nanos)
		b.WriteByte('.')
		b.WriteString(strings.TrimRight(frac, "0"))
	}
	b.WriteByte('S')
	return b.String()
}

// normalizeSecNanos carries whole seconds out of nanos and gives both the
// same sign.
func normalizeSecNanos(secs, nanos int64) (int64, int64) {
	secs += nanos / 1e9
	nanos %= 1e9
	if secs > 0 && nanos < 0 {
		secs--
		nanos += 1e9
	} else if secs < 0 && nanos > 0 {
		secs++
		nanos -= 1e9
	}
	return secs, nanos
}

// intervalAcc accumulates an interval's components the way PostgreSQL
// stores them: months apart from the rest, which is seconds + nanoseconds.
type intervalAcc struct {
	months, secs, nanos int64
	seen                map[string]bool
}

func (a *intervalAcc) once(unit string) error {
	if a.seen == nil {
		a.seen = map[string]bool{}
	}
	if a.seen[unit] {
		return fmt.Errorf("%s given twice", unit)
	}
	a.seen[unit] = true
	return nil
}

// add adds n (a decimal number already split into its whole part and nine
// fraction digits, both carrying the number's sign) of a unit worth `per`
// seconds. Only seconds may carry a fraction.
func (a *intervalAcc) add(unit string, whole, frac int64, hasFrac bool, per int64) error {
	if err := a.once(unit); err != nil {
		return err
	}
	if hasFrac && per != 1 {
		return fmt.Errorf("a fractional %s", unit)
	}
	if whole > maxDurationSeconds/per || whole < -maxDurationSeconds/per {
		return errors.New("out of google.protobuf.Duration's ±10000 years")
	}
	a.secs += whole * per
	a.nanos += frac
	return nil
}

func (a *intervalAcc) addMonths(unit string, n int64, hasFrac bool) error {
	if err := a.once(unit); err != nil {
		return err
	}
	if hasFrac {
		return fmt.Errorf("a fractional %s", unit)
	}
	if n > maxDurationSeconds || n < -maxDurationSeconds {
		return errors.New("out of google.protobuf.Duration's ±10000 years")
	}
	a.months += n
	return nil
}

func (a *intervalAcc) result() (int64, int64, error) {
	if a.months > maxDurationSeconds/secondsPerYear*12 || a.months < -maxDurationSeconds/secondsPerYear*12 {
		return 0, 0, errors.New("out of google.protobuf.Duration's ±10000 years")
	}
	// PostgreSQL's EPOCH: whole years at 365.25 days, the months left
	// over at 30 days (Go's / and % truncate toward zero, as C's do).
	secs := a.secs + (a.months/12)*secondsPerYear + (a.months%12)*30*secondsPerDay
	secs, nanos := normalizeSecNanos(secs, a.nanos)
	if secs > maxDurationSeconds || secs < -maxDurationSeconds {
		return 0, 0, errors.New("out of google.protobuf.Duration's ±10000 years")
	}
	return secs, nanos, nil
}

func parseInterval(s string) (int64, int64, error) {
	secs, nanos, err := parseIntervalText(strings.TrimSpace(s))
	if err != nil {
		return 0, 0, fmt.Errorf("dqlbind: %q is not an interval: %w", s, err)
	}
	return secs, nanos, nil
}

func parseIntervalText(s string) (int64, int64, error) {
	if s == "" {
		return 0, 0, errors.New("empty")
	}
	switch {
	case strings.HasPrefix(s, "@"):
		return parseVerbose(strings.TrimSpace(s[1:]))
	case s[0] == 'P' || strings.HasPrefix(s, "-P") || strings.HasPrefix(s, "+P"):
		return parseISO(s)
	}
	return parseFields(s)
}

// decimal splits `[+-]digits[.digits]` into its whole part and its fraction
// in nanoseconds, both signed.
func decimal(s string) (whole, frac int64, hasFrac bool, err error) {
	neg := false
	switch {
	case strings.HasPrefix(s, "-"):
		neg, s = true, s[1:]
	case strings.HasPrefix(s, "+"):
		s = s[1:]
	}
	intPart, fracPart, dot := strings.Cut(s, ".")
	if intPart == "" || !allDigits(intPart) || (dot && (fracPart == "" || !allDigits(fracPart) || len(fracPart) > 9)) {
		return 0, 0, false, fmt.Errorf("%q is not a number", s)
	}
	whole, err = strconv.ParseInt(intPart, 10, 64)
	if err != nil {
		return 0, 0, false, errors.New("out of google.protobuf.Duration's ±10000 years")
	}
	if dot {
		f, _ := strconv.ParseInt((fracPart + "000000000")[:9], 10, 64)
		frac, hasFrac = f, true
	}
	if neg {
		whole, frac = -whole, -frac
	}
	return whole, frac, hasFrac, nil
}

func allDigits(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

// unitOf names the units PostgreSQL's postgres and postgres_verbose
// styles write (and the long spellings its input accepts). Months and years
// are kept apart: they become seconds only at the end.
func unitOf(word string) (name string, months int64, secs int64, ok bool) {
	switch strings.ToLower(word) {
	case "year", "years", "yr", "yrs":
		return "years", 12, 0, true
	case "mon", "mons", "month", "months":
		return "months", 1, 0, true
	case "week", "weeks":
		return "weeks", 0, 7 * secondsPerDay, true
	case "day", "days":
		return "days", 0, secondsPerDay, true
	case "hour", "hours", "hr", "hrs":
		return "hours", 0, 3600, true
	case "min", "mins", "minute", "minutes":
		return "minutes", 0, 60, true
	case "sec", "secs", "second", "seconds":
		return "seconds", 0, 1, true
	}
	return "", 0, 0, false
}

func (a *intervalAcc) addUnit(word, number string) error {
	name, months, per, ok := unitOf(word)
	if !ok {
		return fmt.Errorf("%q is not an interval unit", word)
	}
	whole, frac, hasFrac, err := decimal(number)
	if err != nil {
		return err
	}
	if months != 0 {
		if whole > maxDurationSeconds || whole < -maxDurationSeconds {
			return errors.New("out of google.protobuf.Duration's ±10000 years")
		}
		return a.addMonths(name, whole*months, hasFrac)
	}
	return a.add(name, whole, frac, hasFrac, per)
}

// parseVerbose reads postgres_verbose: `1 year 2 mons 3 days 4 hours 5 mins
// 6.5 secs`, negated as a whole by a trailing `ago`.
func parseVerbose(s string) (int64, int64, error) {
	words := strings.Fields(s)
	neg := false
	if n := len(words); n > 0 && strings.EqualFold(words[n-1], "ago") {
		neg, words = true, words[:n-1]
	}
	var a intervalAcc
	if len(words) == 1 && !neg {
		// A zero interval is `@ 0`: a bare number, seconds.
		return a.secondsOnly(words[0])
	}
	if len(words) == 0 || len(words)%2 != 0 {
		return 0, 0, errors.New("expected <number> <unit> pairs")
	}
	for i := 0; i < len(words); i += 2 {
		if err := a.addUnit(words[i+1], words[i]); err != nil {
			return 0, 0, err
		}
	}
	if neg {
		a.months, a.secs, a.nanos = -a.months, -a.secs, -a.nanos
	}
	return a.result()
}

// parseISO reads ISO 8601 with designators: `P1Y2M3DT4H5M6.5S`, each number
// signed on its own (PostgreSQL's iso_8601 style writes `P-1DT2H`), the
// whole optionally negated by a leading sign.
func parseISO(s string) (int64, int64, error) {
	neg := false
	switch s[0] {
	case '-':
		neg, s = true, s[1:]
	case '+':
		s = s[1:]
	}
	s = s[1:] // the P
	if s == "" {
		return 0, 0, errors.New("nothing after P")
	}
	datePart, timePart, hasT := strings.Cut(s, "T")
	if hasT && timePart == "" {
		return 0, 0, errors.New("nothing after T")
	}
	var a intervalAcc
	each := func(part string, units map[byte]string) error {
		for part != "" {
			i := 0
			for i < len(part) && (part[i] == '-' || part[i] == '+' || part[i] == '.' || (part[i] >= '0' && part[i] <= '9')) {
				i++
			}
			if i == len(part) {
				return fmt.Errorf("%q has no designator", part)
			}
			word, ok := units[part[i]]
			if !ok {
				return fmt.Errorf("%q is not a designator here", part[i])
			}
			if err := a.addUnit(word, part[:i]); err != nil {
				return err
			}
			part = part[i+1:]
		}
		return nil
	}
	if err := each(datePart, map[byte]string{'Y': "years", 'M': "months", 'W': "weeks", 'D': "days"}); err != nil {
		return 0, 0, err
	}
	if err := each(timePart, map[byte]string{'H': "hours", 'M': "minutes", 'S': "seconds"}); err != nil {
		return 0, 0, err
	}
	if neg {
		a.months, a.secs, a.nanos = -a.months, -a.secs, -a.nanos
	}
	return a.result()
}

// parseFields reads the postgres style (`1 year 2 mons 3 days -04:05:06.5`)
// and the sql_standard style (`+1-2 +3 +4:05:06.5`): `<number> <unit>` pairs,
// a `years-months` pair, a bare day count before a clock, and at most one
// `[+-]H:MM:SS[.f]` clock, last. A bare number alone is seconds.
//
// sql_standard writes one leading sign for a value whose fields all share it
// (`-1 2:00:00` is minus one day and two hours) and a sign on every field
// otherwise (`-1 +2:00:00`): a clock without a sign of its own after a
// negative day count is negative too.
func parseFields(s string) (int64, int64, error) {
	words := strings.Fields(s)
	var a intervalAcc
	negDays := false
	for i := 0; i < len(words); i++ {
		w := words[i]
		switch {
		case strings.Contains(w, ":"):
			if i != len(words)-1 {
				return 0, 0, errors.New("the clock must come last")
			}
			if negDays && w[0] != '-' && w[0] != '+' {
				w = "-" + w
			}
			if err := a.addClock(w); err != nil {
				return 0, 0, err
			}
		case i+1 < len(words) && !strings.Contains(words[i+1], ":") && isUnitWord(words[i+1]):
			if err := a.addUnit(words[i+1], w); err != nil {
				return 0, 0, err
			}
			i++
		case isYearMonth(w):
			neg := w[0] == '-'
			y, m, _ := strings.Cut(strings.TrimLeft(w, "+-"), "-")
			yn, err1 := strconv.ParseInt(y, 10, 64)
			mn, err2 := strconv.ParseInt(m, 10, 64)
			if err1 != nil || err2 != nil || yn > maxDurationSeconds/secondsPerYear {
				return 0, 0, errors.New("out of google.protobuf.Duration's ±10000 years")
			}
			total := yn*12 + mn
			if neg {
				total = -total
			}
			if err := a.addMonths("years-months", total, false); err != nil {
				return 0, 0, err
			}
		case len(words) == 1:
			return a.secondsOnly(w)
		case i+1 < len(words) && strings.Contains(words[i+1], ":"):
			// sql_standard's day count: a bare integer before the clock.
			if err := a.addUnit("days", w); err != nil {
				return 0, 0, err
			}
			negDays = w[0] == '-'

		default:
			return 0, 0, fmt.Errorf("%q is neither a number with a unit nor a clock", w)
		}
	}
	return a.result()
}

func (a *intervalAcc) secondsOnly(w string) (int64, int64, error) {
	if err := a.addUnit("seconds", w); err != nil {
		return 0, 0, err
	}
	return a.result()
}

func isUnitWord(w string) bool {
	_, _, _, ok := unitOf(w)
	return ok
}

func isYearMonth(w string) bool {
	t := strings.TrimLeft(w, "+-")
	if len(w)-len(t) > 1 {
		return false
	}
	y, m, ok := strings.Cut(t, "-")
	return ok && y != "" && m != "" && allDigits(y) && allDigits(m)
}

// addClock reads `[+-]H:MM:SS[.fraction]`; the sign covers the whole clock.
func (a *intervalAcc) addClock(w string) error {
	if err := a.once("clock"); err != nil {
		return err
	}
	neg := false
	switch w[0] {
	case '-':
		neg, w = true, w[1:]
	case '+':
		w = w[1:]
	}
	parts := strings.Split(w, ":")
	if len(parts) != 3 || parts[0] == "" || !allDigits(parts[0]) || len(parts[1]) != 2 || !allDigits(parts[1]) {
		return fmt.Errorf("%q is not a H:MM:SS clock", w)
	}
	secWhole, _, _ := strings.Cut(parts[2], ".")
	if len(secWhole) != 2 || !allDigits(secWhole) {
		return fmt.Errorf("%q is not a H:MM:SS clock", w)
	}
	h, err := strconv.ParseInt(parts[0], 10, 64)
	if err != nil || h > maxDurationSeconds/3600 {
		return errors.New("out of google.protobuf.Duration's ±10000 years")
	}
	m, _ := strconv.ParseInt(parts[1], 10, 64)
	sec, frac, _, err := decimal(parts[2])
	if err != nil {
		return err
	}
	total := h*3600 + m*60 + sec
	if neg {
		total, frac = -total, -frac
	}
	a.secs += total
	a.nanos += frac
	return nil
}
