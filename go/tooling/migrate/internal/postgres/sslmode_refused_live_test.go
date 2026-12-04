package postgres

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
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
	if offersTLS(ctx, bare) {
		t.Skip("the live server offers TLS: nothing is refused")
	}
	a, err := New(ctx, bare)
	if err == nil {
		_ = a.Close()
		t.Fatal("a DSN naming no sslmode connected in plaintext to a server without TLS")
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

// offersTLS reports whether the server behind dsn accepts a TLS connection:
// against one that does, a DSN naming no sslmode connects, and there is no
// refusal to test.
func offersTLS(ctx context.Context, dsn string) bool {
	sep := "?"
	if strings.Contains(dsn, "?") {
		sep = "&"
	}
	c, err := pgx.Connect(ctx, dsn+sep+"sslmode=require")
	if err != nil {
		return false
	}
	_ = c.Close(ctx)
	return true
}
