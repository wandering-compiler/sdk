package dqlbind

import (
	"testing"
	"time"

	timepb "github.com/wandering-compiler/sdk/go/pb/w17/time"
	"google.golang.org/protobuf/proto"
)

func TestTemporalBinds_NilIsNull(t *testing.T) {
	for name, v := range map[string]any{
		"date": DateOrNull(nil), "time": TimeOfDayOrNull(nil), "plain": PlainDateTimeOrNull(nil),
		"month": YearMonthOrNull(nil), "monthday": MonthDayOrNull(nil), "period": PeriodOrNull(nil),
	} {
		if v != nil {
			t.Errorf("%s: nil bound %v", name, v)
		}
	}
	if got := TimeOfDayOrNull(&timepb.TimeOfDay{Hours: 9, Minutes: 30}); got != "09:30:00" {
		t.Errorf("time of day binds %v", got)
	}
	if got := PeriodOrNull(&timepb.Period{Weeks: 1}); got != "P1W" {
		t.Errorf("period binds %v", got)
	}
}

func TestTemporalScans_EveryDriverShape(t *testing.T) {
	var d *timepb.Date
	for _, src := range []any{time.Date(2026, 12, 13, 0, 0, 0, 0, time.UTC), "2026-12-13", []byte("2026-12-13")} {
		if err := ScanDate(&d).Scan(src); err != nil || !proto.Equal(d, &timepb.Date{Year: 2026, Month: 12, Day: 13}) {
			t.Errorf("date from %T: %v %v", src, d, err)
		}
	}
	if err := ScanDate(&d).Scan(nil); err != nil || d != nil {
		t.Errorf("NULL date: %v %v", d, err)
	}
	var tod *timepb.TimeOfDay
	if err := ScanTimeOfDay(&tod).Scan("09:30:00.25"); err != nil || tod.GetHours() != 9 || tod.GetNanos() != 250000000 {
		t.Errorf("time of day: %v %v", tod, err)
	}
	var md *timepb.MonthDay
	if err := ScanMonthDay(&md).Scan([]byte("12-24")); err != nil || md.GetDay() != 24 {
		t.Errorf("month day: %v %v", md, err)
	}
	var p *timepb.Period
	if err := ScanPeriod(&p).Scan("P1Y2M"); err != nil || p.GetMonths() != 2 {
		t.Errorf("period: %v %v", p, err)
	}
}

func TestZonedAndRangeScans(t *testing.T) {
	var z *timepb.ZonedDateTime
	zs := ZonedScan(&z)
	if err := zs.Instant().Scan(time.Date(2026, 12, 13, 9, 0, 0, 0, time.UTC)); err != nil {
		t.Fatal(err)
	}
	if err := zs.Zone().Scan("Europe/Prague"); err != nil {
		t.Fatal(err)
	}
	if z.GetTimeZone() != "Europe/Prague" || z.GetInstant().AsTime().Hour() != 9 {
		t.Errorf("zoned: %v", z)
	}
	zs = ZonedScan(&z)
	_ = zs.Instant().Scan(nil)
	_ = zs.Zone().Scan(nil)
	if z != nil {
		t.Errorf("NULL zoned: %v", z)
	}
	var r *timepb.Int64Range
	rs := Int64RangeScan(&r)
	if err := rs.Start().Scan(nil); err != nil {
		t.Fatal(err)
	}
	if err := rs.End().Scan([]byte("10")); err != nil {
		t.Fatal(err)
	}
	if r.Start != nil || r.GetEnd() != 10 {
		t.Errorf("range: %v", r)
	}
	var dr *timepb.DateRange
	ds := DateRangeScan(&dr)
	_ = ds.Start().Scan("2026-01-01")
	_ = ds.End().Scan(nil)
	if dr.GetStart().GetMonth() != 1 || dr.End != nil {
		t.Errorf("date range: %v", dr)
	}
}
