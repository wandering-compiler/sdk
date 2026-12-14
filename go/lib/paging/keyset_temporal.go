package paging

import (
	"github.com/wandering-compiler/sdk/go/lib/w17time"
	w17pb "github.com/wandering-compiler/sdk/go/pb/w17"
	timepb "github.com/wandering-compiler/sdk/go/pb/w17/time"
)

// A paged list ordered by a w17.time column carries the last row's value in
// its cursor as the very value the column binds in DQL (dqlbind's
// …OrNull), so the keyset comparison sees what a parameter would.

// FromDate wraps a w17.time.Date: its calendar day at midnight UTC, as a DATE
// column binds it.
func FromDate(d *timepb.Date) *w17pb.KeysetValue { return FromTime(w17time.DateTime(d)) }

// FromPlainDateTime wraps a w17.time.PlainDateTime: its wall time.
func FromPlainDateTime(p *timepb.PlainDateTime) *w17pb.KeysetValue {
	return FromTime(w17time.PlainDateTimeTime(p))
}

// FromYearMonth wraps a w17.time.YearMonth: its month's first day.
func FromYearMonth(v *timepb.YearMonth) *w17pb.KeysetValue {
	return FromTime(w17time.YearMonthTime(v))
}

// FromTimeOfDay wraps a w17.time.TimeOfDay: its clock text ("09:30:00").
func FromTimeOfDay(t *timepb.TimeOfDay) *w17pb.KeysetValue {
	return FromString(w17time.TimeOfDayText(t))
}

// FromMonthDay wraps a w17.time.MonthDay: its stored "MM-DD".
func FromMonthDay(v *timepb.MonthDay) *w17pb.KeysetValue { return FromString(w17time.MonthDayText(v)) }
