package dqlbind

import (
	"database/sql"
	"testing"
	"time"
)

// TestScanTimeValueIsScan: the boxless entry the PostgreSQL driver calls
// leaves the destination exactly as Scan with the same time.Time does.
func TestScanTimeValueIsScan(t *testing.T) {
	prague, err := time.LoadLocation("Europe/Prague")
	if err != nil {
		prague = time.FixedZone("CET", 3600)
	}
	for _, at := range []time.Time{
		{},
		time.Date(2024, 1, 2, 3, 4, 5, 123456000, time.UTC),
		time.Date(2024, 3, 31, 2, 30, 0, 0, prague),
		time.Date(-43, 3, 15, 0, 0, 0, 0, time.FixedZone("x", -9000)),
		time.Unix(1700000000, 1).In(time.Local),
	} {
		var a, b time.Time
		errA := ScanTime(&a).Scan(at)
		errB := ScanTime(&b).(interface{ ScanTimeValue(time.Time) error }).ScanTimeValue(at)
		if errA != nil || errB != nil || a != b {
			t.Errorf("ScanTime %v: Scan %v %v, ScanTimeValue %v %v", at, a, errA, b, errB)
		}
		var na, nb sql.NullTime
		errA = ScanNullTime(&na).Scan(at)
		errB = ScanNullTime(&nb).(interface{ ScanTimeValue(time.Time) error }).ScanTimeValue(at)
		if errA != nil || errB != nil || na != nb {
			t.Errorf("ScanNullTime %v: Scan %v %v, ScanTimeValue %v %v", at, na, errA, nb, errB)
		}
	}
}
