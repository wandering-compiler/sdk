package dqlbind

import (
	"database/sql"
	"testing"
	"time"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// A TIME / TIMETZ column read into a google.protobuf.Timestamp must be a
// Timestamp every JSON surface can carry: protojson refuses a year before
// 0001, so a time of day dated 0000-01-01 answered a 500 on REST, SSE and
// MCP, and the column was write-only over JSON. It is dated 1970-01-01 —
// the epoch day, so the Timestamp's seconds are the seconds since midnight.
func TestScanTime_TimeOfDayIsAValidTimestamp(t *testing.T) {
	for _, tc := range []struct {
		src  any
		want string // RFC 3339 as protojson writes it
	}{
		{"23:30:15.123456", "1970-01-01T23:30:15.123456Z"},
		{[]byte("23:30:15"), "1970-01-01T23:30:15Z"},
		{"23:30:15+02", "1970-01-01T21:30:15Z"},
		{"00:00:00", "1970-01-01T00:00:00Z"},
	} {
		var got time.Time
		if err := ScanTime(&got).Scan(tc.src); err != nil {
			t.Fatalf("%v: %v", tc.src, err)
		}
		ts := timestamppb.New(got)
		if err := ts.CheckValid(); err != nil {
			t.Errorf("%v: not a valid Timestamp: %v", tc.src, err)
			continue
		}
		b, err := protojson.Marshal(ts)
		if err != nil {
			t.Errorf("%v: protojson: %v", tc.src, err)
			continue
		}
		if string(b) != `"`+tc.want+`"` {
			t.Errorf("%v: JSON %s, want %q", tc.src, b, tc.want)
		}
		var nt sql.NullTime
		if err := ScanNullTime(&nt).Scan(tc.src); err != nil || !nt.Time.Equal(got) {
			t.Errorf("%v: the nullable scan disagrees: %v %v", tc.src, nt, err)
		}
	}
	// The valid neighbour: a dated value keeps its own date.
	var got time.Time
	if err := ScanTime(&got).Scan("2024-05-06 07:08:09"); err != nil || got.Year() != 2024 {
		t.Errorf("a timestamp text lost its date: %v %v", got, err)
	}
}
