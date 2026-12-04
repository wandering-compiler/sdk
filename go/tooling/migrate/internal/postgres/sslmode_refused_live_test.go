package postgres

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"
)

// A DSN that names no sslmode is defaulted to require; against a server that
// offers no TLS (a local one, a compose stack) the applier's refusal must say
// how to get past it — sslmode=disable or PGSSLMODE — not only pgx's bare
// "server refused TLS connection". The valid neighbour, the same DSN with
// sslmode=disable, connects.
func TestNew_ATLSRefusalNamesTheWayOut_Live(t *testing.T) {
	dsn := os.Getenv("W17_PG_DSN")
	if dsn == "" {
		if os.Getenv("W17_REQUIRE_LIVE_MIGRATOR") == "1" {
			t.Fatal("W17_REQUIRE_LIVE_MIGRATOR=1 but W17_PG_DSN is not set — refusing to skip-green")
		}
		t.Skip("W17_PG_DSN not set — live Postgres applier test skipped")
	}
	t.Setenv("PGSSLMODE", "")
	bare := stripSSLMode(dsn)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	a, err := New(ctx, bare)
	if err == nil {
		_ = a.Close()
		t.Skip("the live server offers TLS: nothing is refused")
	}
	if !strings.Contains(err.Error(), "sslmode=disable") || !strings.Contains(err.Error(), "PGSSLMODE") {
		t.Errorf("the refusal names no way past it: %v", err)
	}
	a, err = New(ctx, bare+sep(bare)+"sslmode=disable")
	if err != nil {
		t.Fatalf("the same DSN with sslmode=disable: %v", err)
	}
	_ = a.Close()
}

func stripSSLMode(dsn string) string {
	head, q, ok := strings.Cut(dsn, "?")
	if !ok {
		return dsn
	}
	var keep []string
	for _, kv := range strings.Split(q, "&") {
		if !strings.HasPrefix(kv, "sslmode=") {
			keep = append(keep, kv)
		}
	}
	if len(keep) == 0 {
		return head
	}
	return head + "?" + strings.Join(keep, "&")
}

func sep(dsn string) string {
	if strings.Contains(dsn, "?") {
		return "&"
	}
	return "?"
}
