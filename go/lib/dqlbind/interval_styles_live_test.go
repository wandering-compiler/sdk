package dqlbind

import (
	"context"
	"database/sql"
	"os"
	"strconv"
	"strings"
	"testing"

	"github.com/wandering-compiler/sdk/go/lib/pgdriver"
	"google.golang.org/protobuf/types/known/durationpb"
)

// Every IntervalStyle a server (or a role, or a database) can be set to,
// against every shape of value PostgreSQL writes differently: zero, a clock
// alone, days alone, days and a clock with one sign and with mixed signs,
// years-months alone and mixed with days-time, fractions. The scan of each
// cell must equal PostgreSQL's own EXTRACT(EPOCH FROM v) (microseconds).
func TestDuration_EveryIntervalStyleLive(t *testing.T) {
	dsn := os.Getenv("W17_PG_DSN")
	if dsn == "" {
		if os.Getenv("W17_REQUIRE_LIVE_MIGRATOR") == "1" {
			t.Fatal("W17_REQUIRE_LIVE_MIGRATOR=1 but W17_PG_DSN is not set")
		}
		t.Skip("W17_PG_DSN not set")
	}
	db, err := sql.Open(pgdriver.DriverName, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()

	values := []string{
		"0", "0.5 seconds", "-0.5 seconds", "1.5 seconds", "-1.5 seconds",
		"2 hours", "-2 hours", "2 hours 3 minutes 4.25 seconds", "-2 hours -3 minutes -4.25 seconds",
		"1 day", "-1 day", "3 days", "-3 days",
		"1 day 2 hours", "-1 day -2 hours", "-3 days -4 hours", "-1 day -2 hours -0.5 seconds",
		"1 day -2 hours", "-1 day 2 hours", "-1 day +2.5 seconds",
		"1 year", "-1 year", "1 year 2 months", "-1 year -2 months", "1 year -2 months", "-1 month",
		"1 year 2 months 3 days 4 hours 5 minutes 6.5 seconds",
		"-1 year -2 months -3 days -4 hours -5 minutes -6.5 seconds",
		"-1 year 2 months -3 days 4 hours", "1 month -1 day", "1 month 1 day -1 second",
		"87660000 hours", "-87660000 hours", "0.000001 seconds", "-0.000001 seconds",
	}
	for _, style := range []string{"postgres", "postgres_verbose", "sql_standard", "iso_8601"} {
		if _, err := conn.ExecContext(ctx, "SET IntervalStyle = "+style); err != nil {
			t.Fatal(err)
		}
		for _, v := range values {
			var text, epoch string
			var got *durationpb.Duration
			row := conn.QueryRowContext(ctx, "SELECT $1::interval::text, EXTRACT(EPOCH FROM $1::interval)::text, $1::interval", v)
			if err := row.Scan(&text, &epoch, ScanDuration(&got)); err != nil {
				t.Errorf("%s %q (%q): %v", style, v, text, err)
				continue
			}
			ws, wn := epochSecNanos(t, epoch)
			if got.GetSeconds() != ws || int64(got.GetNanos()) != wn {
				t.Errorf("%s %q: text %q scanned to %ds %dns, EXTRACT(EPOCH) says %s", style, v, text, got.GetSeconds(), got.GetNanos(), epoch)
			}
		}
	}
}

func epochSecNanos(t *testing.T, s string) (int64, int64) {
	t.Helper()
	neg := strings.HasPrefix(s, "-")
	s = strings.TrimPrefix(s, "-")
	w, f, _ := strings.Cut(s, ".")
	secs, err := strconv.ParseInt(w, 10, 64)
	if err != nil {
		t.Fatalf("epoch %q: %v", s, err)
	}
	var nanos int64
	if f != "" {
		nanos, _ = strconv.ParseInt((f + "000000000")[:9], 10, 64)
	}
	if neg {
		return -secs, -nanos
	}
	return secs, nanos
}
