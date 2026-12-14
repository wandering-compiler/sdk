package paging

import (
	"testing"
	"time"

	timepb "github.com/wandering-compiler/sdk/go/pb/w17/time"
)

// Each w17.time sort key travels as the value its column binds.
func TestKeysetFromW17Time(t *testing.T) {
	if got := FromDate(&timepb.Date{Year: 2026, Month: 12, Day: 14}).GetTimeV().AsTime(); !got.Equal(time.Date(2026, 12, 14, 0, 0, 0, 0, time.UTC)) {
		t.Errorf("date = %v", got)
	}
	if got := FromYearMonth(&timepb.YearMonth{Year: 2026, Month: 2}).GetTimeV().AsTime(); !got.Equal(time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)) {
		t.Errorf("year-month = %v", got)
	}
	if got := FromPlainDateTime(&timepb.PlainDateTime{Year: 2026, Month: 1, Day: 2, Hours: 9, Minutes: 30}).GetTimeV().AsTime(); !got.Equal(time.Date(2026, 1, 2, 9, 30, 0, 0, time.UTC)) {
		t.Errorf("plain date-time = %v", got)
	}
	if got := FromTimeOfDay(&timepb.TimeOfDay{Hours: 9, Minutes: 30}).GetStringV(); got != "09:30:00" {
		t.Errorf("time of day = %q", got)
	}
	if got := FromMonthDay(&timepb.MonthDay{Month: 12, Day: 24}).GetStringV(); got != "12-24" {
		t.Errorf("month-day = %q", got)
	}
}
