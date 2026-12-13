package mf2

import (
	"regexp"
	"strings"
	"time"

	"github.com/wandering-compiler/sdk/go/internal/i18nformat"
	timepb "github.com/wandering-compiler/sdk/go/pb/w17/time"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// :date, :time and :datetime (Draft in the specification) format with
// the patterns of w17's frozen format table (go/internal/i18nformat formats.json, lib/i18n's table): a
// date as `date_format` (`short_date_format` for length=short), a time as
// `time_format` at the asked precision and clock, a date-time as
// `datetime_format`. Values render in UTC, as w17's formatting outside
// messages does (a value with an offset is converted; one without is
// already its wall time). The table carries no month or weekday names,
// so `fields` with a weekday or a long `length` render the numeric date.

// DateTimeValue is a resolved date/time value.
type DateTimeValue struct {
	At      i18nformat.CivilTime
	HasDate bool
	HasTime bool
	// Kind is the function that made it: date, time or datetime.
	Kind      string
	Length    string // short, medium, long
	Precision string // hour, minute, second
	Hour12    string // "", true, false
}

// dateLiteral is the specification's date/time literal (plus a bare time
// of day, which w17's TIME values are).
var dateLiteral = regexp.MustCompile(`^([0-9]{4}-(0[1-9]|1[0-2])-(0[1-9]|[12][0-9]|3[01])(T([01][0-9]|2[0-3]):[0-5][0-9](:[0-5][0-9](\.[0-9]{1,9})?)?(Z|[+-]([01][0-9]|2[0-3]):[0-5][0-9])?)?|([01][0-9]|2[0-3]):[0-5][0-9](:[0-5][0-9](\.[0-9]{1,9})?)?)$`)

// temporalOperand reads a date/time operand: a date/time value, a string
// date/time literal, a time.Time, or a w17.time value.
func temporalOperand(op Value) (*DateTimeValue, bool) {
	switch v := op.(type) {
	case *DateTimeValue:
		cp := *v
		return &cp, true
	case *StringValue:
		if !dateLiteral.MatchString(v.S) {
			return nil, false
		}
		c, ok := i18nformat.ParseTemporal(v.S)
		if !ok {
			return nil, false
		}
		return &DateTimeValue{At: c, HasDate: strings.Contains(v.S, "-"), HasTime: strings.Contains(v.S, ":")}, true
	case TimeValue:
		t := time.Time(v).UTC()
		return &DateTimeValue{At: civil(t), HasDate: true, HasTime: true}, true
	}
	return nil, false
}

func civil(t time.Time) i18nformat.CivilTime {
	return i18nformat.CivilTime{Year: t.Year(), Month: int(t.Month()), Day: t.Day(), Hour: t.Hour(), Minute: t.Minute(), Second: t.Second()}
}

// TimeValue is a time.Time argument (an instant).
type TimeValue time.Time

// FormatString implements Value: as :datetime.
func (t TimeValue) FormatString(locale string) (string, *Error) {
	v, _ := temporalOperand(t)
	v.Kind = "datetime"
	return v.FormatString(locale)
}

// Direction implements Value.
func (t TimeValue) Direction(locale string) Direction { return localeDirection(locale) }

// instantValue is an instant as a date/time value in UTC (formatted as
// :datetime, an ISO 8601 option string) — what the TypeScript, Python and
// Rust runtimes make of their own instants.
func instantValue(t time.Time) *DateTimeValue {
	return &DateTimeValue{At: civil(t.UTC()), HasDate: true, HasTime: true, Kind: "datetime"}
}

// temporalArg turns a time.Time or a w17.time value into a value.
func temporalArg(a any) (Value, bool) {
	switch x := a.(type) {
	case time.Time:
		return instantValue(x), true
	case *timestamppb.Timestamp:
		return instantValue(x.AsTime()), true
	case *timepb.Date:
		return &DateTimeValue{At: i18nformat.CivilTime{Year: int(x.GetYear()), Month: int(x.GetMonth()), Day: int(x.GetDay())}, HasDate: true, Kind: "date"}, true
	case *timepb.TimeOfDay:
		return &DateTimeValue{At: i18nformat.CivilTime{Hour: int(x.GetHours()), Minute: int(x.GetMinutes()), Second: int(x.GetSeconds())}, HasTime: true, Kind: "time"}, true
	case *timepb.PlainDateTime:
		return &DateTimeValue{At: i18nformat.CivilTime{Year: int(x.GetYear()), Month: int(x.GetMonth()), Day: int(x.GetDay()),
			Hour: int(x.GetHours()), Minute: int(x.GetMinutes()), Second: int(x.GetSeconds())}, HasDate: true, HasTime: true, Kind: "datetime"}, true
	case *timepb.ZonedDateTime:
		return instantValue(x.GetInstant().AsTime()), true
	}
	return nil, false
}

// FormatString implements Value.
func (d *DateTimeValue) FormatString(locale string) (string, *Error) {
	f := i18nformat.ResolveFormats(locale)
	date := f.DateFormat
	if d.Length == "short" {
		date = f.ShortDateFormat
	}
	tm := timePattern(f.TimeFormat, d.Precision, d.Hour12)
	switch d.Kind {
	case "date":
		return i18nformat.RenderTimePattern(date, d.At), nil
	case "time":
		return i18nformat.RenderTimePattern(tm, d.At), nil
	}
	shape := f.DateTimeFormat
	if shape == "" {
		shape = "{date} {time}"
	}
	out := strings.ReplaceAll(shape, "{date}", i18nformat.RenderTimePattern(date, d.At))
	return strings.ReplaceAll(out, "{time}", i18nformat.RenderTimePattern(tm, d.At)), nil
}

// Direction implements Value.
func (d *DateTimeValue) Direction(locale string) Direction { return localeDirection(locale) }

// OptionString implements OptionStringer: ISO 8601.
func (d *DateTimeValue) OptionString() (string, bool) {
	c := d.At
	date := pad(c.Year, 4) + "-" + pad(c.Month, 2) + "-" + pad(c.Day, 2)
	tm := pad(c.Hour, 2) + ":" + pad(c.Minute, 2) + ":" + pad(c.Second, 2)
	switch {
	case d.HasDate && d.HasTime:
		return date + "T" + tm, true
	case d.HasTime:
		return tm, true
	}
	return date, true
}

func pad(v, n int) string {
	s := ""
	for x := v; x > 0; x /= 10 {
		s = string(rune('0'+x%10)) + s
	}
	if s == "" {
		s = "0"
	}
	return strings.Repeat("0", max(0, n-len(s))) + s
}

// timePattern derives a time pattern at a precision (hour drops the
// minutes, second adds the seconds) and a clock (hour12 true / false
// switches between the H and h + A forms).
func timePattern(p, precision, hour12 string) string {
	switch hour12 {
	case "true":
		if !strings.Contains(p, "h") {
			p = strings.NewReplacer("HH", "hh", "H", "h").Replace(p)
			if !strings.Contains(p, "A") {
				p += " A"
			}
		}
	case "false":
		if strings.Contains(p, "h") {
			p = strings.NewReplacer("hh", "HH", "h", "H", " A", "", "A", "").Replace(p)
		}
	}
	switch precision {
	case "second":
		if !strings.Contains(p, "ss") {
			p = strings.Replace(p, "mm", "mm:ss", 1)
		}
	case "hour":
		p = strings.NewReplacer(":mm", "", ".mm", "", ":ss", "").Replace(p)
	}
	return p
}

func dateTimeFunction(kind string) Handler {
	return func(c *Call) (Value, []*Error) {
		if c.Operand == nil || c.Fallback {
			return nil, []*Error{bad(ErrBadOperand, "a date/time operand is required")}
		}
		v, ok := temporalOperand(c.Operand)
		if !ok {
			return nil, []*Error{bad(ErrBadOperand, "not a date/time")}
		}
		v.Kind = kind
		var errs []*Error
		pick := func(name string, allowed ...string) string {
			o, ok := c.Options[name]
			if !ok {
				return ""
			}
			s, _ := optionString(o)
			for _, a := range allowed {
				if s == a {
					return s
				}
			}
			errs = append(errs, bad(ErrBadOption, name+"="+s))
			return ""
		}
		lengthOpt, precisionOpt := "length", "precision"
		if kind == "datetime" {
			lengthOpt, precisionOpt = "dateLength", "timePrecision"
		}
		if kind != "time" {
			if s := pick(lengthOpt, "long", "medium", "short"); s != "" {
				v.Length = s
			}
			pick(map[string]string{"date": "fields", "datetime": "dateFields"}[kind],
				"weekday", "day-weekday", "month-day", "month-day-weekday", "year-month-day", "year-month-day-weekday")
		}
		if kind != "date" {
			if s := pick(precisionOpt, "hour", "minute", "second"); s != "" {
				v.Precision = s
			}
			pick("timeZoneStyle", "long", "short")
		}
		if s := pick("hour12", "true", "false"); s != "" {
			v.Hour12 = s
		}
		pick("timeZone", "input", "UTC")
		return v, errs
	}
}
