package dqlbind

import (
	"database/sql"
	"fmt"
	"strconv"
	"time"

	"github.com/wandering-compiler/sdk/go/lib/w17time"
	timepb "github.com/wandering-compiler/sdk/go/pb/w17/time"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// The w17.time values (w17/time/time.proto) as generated storage code
// binds and scans them. A date, a time of day, a plain date-time and a
// month bind as the time.Time a driver writes into DATE / TIME /
// TIMESTAMP (the same values a Timestamp-carried DATE / TIME bound), so
// every engine takes them; a day of the year and a period bind as their
// stored text. Unset (nil) binds SQL NULL, never a zero value.
//
// A ZONED_DATETIME and a RANGE are two SQL values (the instant and the
// zone; the two bounds — PostgreSQL's lower() / upper() of its range):
// they bind as two parameters through their parts and scan through a
// pair of scanners (ZonedScan, RangeScan).

// DateOrNull binds a w17.time.Date.
func DateOrNull(d *timepb.Date) any {
	if d == nil {
		return nil
	}
	return w17time.DateTime(d)
}

// TimeOfDayOrNull binds a w17.time.TimeOfDay as its clock text
// ("09:30:00"): a TIME column takes it on every engine, and SQLite's
// TEXT column stores exactly that.
func TimeOfDayOrNull(t *timepb.TimeOfDay) any {
	if t == nil {
		return nil
	}
	return w17time.TimeOfDayText(t)
}

// PlainDateTimeOrNull binds a w17.time.PlainDateTime as its wall time.
func PlainDateTimeOrNull(p *timepb.PlainDateTime) any {
	if p == nil {
		return nil
	}
	return w17time.PlainDateTimeTime(p)
}

// YearMonthOrNull binds a w17.time.YearMonth as its month's first day.
func YearMonthOrNull(v *timepb.YearMonth) any {
	if v == nil {
		return nil
	}
	return w17time.YearMonthTime(v)
}

// MonthDayOrNull binds a w17.time.MonthDay as its stored "MM-DD".
func MonthDayOrNull(v *timepb.MonthDay) any {
	if v == nil {
		return nil
	}
	return w17time.MonthDayText(v)
}

// PeriodOrNull binds a w17.time.Period as its canonical ISO 8601 text.
func PeriodOrNull(p *timepb.Period) any {
	if p == nil {
		return nil
	}
	return w17time.FormatPeriod(p)
}

// ScanDate fills a w17.time.Date field from a DATE column; NULL leaves
// it nil.
func ScanDate(dst **timepb.Date) sql.Scanner {
	return timeInto(func(t *time.Time) {
		if t == nil {
			*dst = nil
			return
		}
		*dst = w17time.DateOf(*t)
	})
}

// ScanTimeOfDay fills a w17.time.TimeOfDay field from a TIME column (or
// SQLite's text).
func ScanTimeOfDay(dst **timepb.TimeOfDay) sql.Scanner {
	return timeInto(func(t *time.Time) {
		if t == nil {
			*dst = nil
			return
		}
		*dst = w17time.TimeOfDayOf(*t)
	})
}

// ScanPlainDateTime fills a w17.time.PlainDateTime field from a
// TIMESTAMP (without time zone) column: its wall time, whatever location
// the driver attached.
func ScanPlainDateTime(dst **timepb.PlainDateTime) sql.Scanner {
	return timeInto(func(t *time.Time) {
		if t == nil {
			*dst = nil
			return
		}
		*dst = w17time.PlainDateTimeOf(*t)
	})
}

// ScanYearMonth fills a w17.time.YearMonth field from its DATE column.
func ScanYearMonth(dst **timepb.YearMonth) sql.Scanner {
	return timeInto(func(t *time.Time) {
		if t == nil {
			*dst = nil
			return
		}
		*dst = w17time.YearMonthOf(*t)
	})
}

// ScanMonthDay fills a w17.time.MonthDay field from its "MM-DD" text.
func ScanMonthDay(dst **timepb.MonthDay) sql.Scanner {
	return textInto(func(s *string) error {
		if s == nil {
			*dst = nil
			return nil
		}
		v, err := w17time.ParseMonthDay(*s)
		*dst = v
		return err
	})
}

// ScanPeriod fills a w17.time.Period field from its ISO 8601 text.
func ScanPeriod(dst **timepb.Period) sql.Scanner {
	return textInto(func(s *string) error {
		if s == nil {
			*dst = nil
			return nil
		}
		v, err := w17time.ParsePeriod(*s)
		*dst = v
		return err
	})
}

// ZonedScan reads a ZONED_DATETIME's two columns into its field:
//
//	z := dqlbind.ZonedScan(&out.Meeting)
//	rows.Scan(…, z.Instant(), z.Zone(), …)
//
// A NULL instant leaves the field nil.
func ZonedScan(dst **timepb.ZonedDateTime) *Zoned { return &Zoned{dst: dst} }

// Zoned is ZonedScan's pair of scanners.
type Zoned struct {
	dst *(*timepb.ZonedDateTime)
}

// Instant scans the instant column.
func (z *Zoned) Instant() sql.Scanner {
	return timeInto(func(t *time.Time) {
		if t == nil {
			*z.dst = nil
			return
		}
		*z.dst = &timepb.ZonedDateTime{Instant: timestamppb.New(*t)}
	})
}

// Zone scans the zone column.
func (z *Zoned) Zone() sql.Scanner {
	return textInto(func(s *string) error {
		if s != nil && *z.dst != nil {
			(*z.dst).TimeZone = *s
		}
		return nil
	})
}

// RangeScan reads a RANGE's two bounds into its field: set is called
// with the scanned start and end (nil = unbounded) once both arrived.
//
//	r := dqlbind.DateRangeScan(&out.Stay)
//	rows.Scan(…, r.Start(), r.End(), …)
type RangeScan struct {
	parse  func(src any) (any, error)
	set    func(start, end any)
	start  any
}

// Start scans the start bound.
func (r *RangeScan) Start() sql.Scanner {
	return scanFunc(func(src any) error {
		if src == nil {
			r.start = nil
			return nil
		}
		v, err := r.parse(src)
		r.start = v
		return err
	})
}

// End scans the end bound and fills the field.
func (r *RangeScan) End() sql.Scanner {
	return scanFunc(func(src any) error {
		var end any
		if src != nil {
			v, err := r.parse(src)
			if err != nil {
				return err
			}
			end = v
		}
		r.set(r.start, end)
		return nil
	})
}

// DateRangeScan scans a w17.time.DateRange.
func DateRangeScan(dst **timepb.DateRange) *RangeScan {
	return &RangeScan{parse: parseTimeBound, set: func(s, e any) {
		out := &timepb.DateRange{}
		if s != nil {
			out.Start = w17time.DateOf(s.(time.Time))
		}
		if e != nil {
			out.End = w17time.DateOf(e.(time.Time))
		}
		*dst = out
	}}
}

// InstantRangeScan scans a w17.time.InstantRange.
func InstantRangeScan(dst **timepb.InstantRange) *RangeScan {
	return &RangeScan{parse: parseTimeBound, set: func(s, e any) {
		out := &timepb.InstantRange{}
		if s != nil {
			out.Start = timestamppb.New(s.(time.Time))
		}
		if e != nil {
			out.End = timestamppb.New(e.(time.Time))
		}
		*dst = out
	}}
}

// PlainDateTimeRangeScan scans a w17.time.PlainDateTimeRange.
func PlainDateTimeRangeScan(dst **timepb.PlainDateTimeRange) *RangeScan {
	return &RangeScan{parse: parseTimeBound, set: func(s, e any) {
		out := &timepb.PlainDateTimeRange{}
		if s != nil {
			out.Start = w17time.PlainDateTimeOf(s.(time.Time))
		}
		if e != nil {
			out.End = w17time.PlainDateTimeOf(e.(time.Time))
		}
		*dst = out
	}}
}

// Int32RangeScan scans a w17.time.Int32Range.
func Int32RangeScan(dst **timepb.Int32Range) *RangeScan {
	return &RangeScan{parse: parseIntBound, set: func(s, e any) {
		out := &timepb.Int32Range{}
		if s != nil {
			v := int32(s.(int64))
			out.Start = &v
		}
		if e != nil {
			v := int32(e.(int64))
			out.End = &v
		}
		*dst = out
	}}
}

// Int64RangeScan scans a w17.time.Int64Range.
func Int64RangeScan(dst **timepb.Int64Range) *RangeScan {
	return &RangeScan{parse: parseIntBound, set: func(s, e any) {
		out := &timepb.Int64Range{}
		if s != nil {
			v := s.(int64)
			out.Start = &v
		}
		if e != nil {
			v := e.(int64)
			out.End = &v
		}
		*dst = out
	}}
}

// DecimalRangeScan scans a w17.time.DecimalRange.
func DecimalRangeScan(dst **timepb.DecimalRange) *RangeScan {
	return &RangeScan{parse: parseTextBound, set: func(s, e any) {
		out := &timepb.DecimalRange{}
		if s != nil {
			v := s.(string)
			out.Start = &v
		}
		if e != nil {
			v := e.(string)
			out.End = &v
		}
		*dst = out
	}}
}

func parseTimeBound(src any) (any, error) { return parseSQLTime(src) }

func parseIntBound(src any) (any, error) {
	switch v := src.(type) {
	case int64:
		return v, nil
	case int32:
		return int64(v), nil
	case []byte:
		return strconv.ParseInt(string(v), 10, 64)
	case string:
		return strconv.ParseInt(v, 10, 64)
	}
	return nil, fmt.Errorf("dqlbind: cannot scan %T into a range bound", src)
}

func parseTextBound(src any) (any, error) {
	switch v := src.(type) {
	case string:
		return v, nil
	case []byte:
		return string(v), nil
	case float64:
		return strconv.FormatFloat(v, 'f', -1, 64), nil
	case int64:
		return strconv.FormatInt(v, 10), nil
	}
	return nil, fmt.Errorf("dqlbind: cannot scan %T into a decimal bound", src)
}

type scanFunc func(src any) error

func (f scanFunc) Scan(src any) error { return f(src) }

// timeInto scans a temporal column (any driver shape parseSQLTime
// knows) and hands fill the time, nil for NULL.
func timeInto(fill func(*time.Time)) sql.Scanner {
	return scanFunc(func(src any) error {
		if src == nil {
			fill(nil)
			return nil
		}
		t, err := parseSQLTime(src)
		if err != nil {
			return err
		}
		fill(&t)
		return nil
	})
}

// textInto scans a text column and hands fill the text, nil for NULL.
func textInto(fill func(*string) error) sql.Scanner {
	return scanFunc(func(src any) error {
		if src == nil {
			return fill(nil)
		}
		var s string
		switch v := src.(type) {
		case string:
			s = v
		case []byte:
			s = string(v)
		default:
			return fmt.Errorf("dqlbind: cannot scan %T into text", src)
		}
		return fill(&s)
	})
}
