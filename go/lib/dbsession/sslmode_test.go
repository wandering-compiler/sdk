package dbsession

import (
	"errors"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
)

// A DSN that does not say how to use TLS gets lib/pq's default, `require`:
// pgx's own default is `prefer`, which falls back to plaintext when the
// server does not offer TLS. Observed through pgx's parsed config: no
// fallback without TLS may remain. An operator's explicit value is kept.
func TestApplyPGDSNParams_DefaultsSSLModeRequire(t *testing.T) {
	t.Setenv("PGSSLMODE", "")
	plaintextFallback := func(dsn string) bool {
		t.Helper()
		cfg, err := pgx.ParseConfig(ApplyPGDSNParams(dsn))
		if err != nil {
			t.Fatalf("%s: %v", dsn, err)
		}
		if cfg.TLSConfig == nil {
			return true
		}
		for _, fb := range cfg.Fallbacks {
			if fb.TLSConfig == nil {
				return true
			}
		}
		return false
	}
	for _, dsn := range []string{
		"postgres://u:pw@db:5432/app",
		"postgres://u:pw@db:5432/app?application_name=x",
		"host=db user=u dbname=app",
	} {
		if plaintextFallback(dsn) {
			t.Errorf("%q: may connect without TLS after ApplyPGDSNParams (%q)", dsn, ApplyPGDSNParams(dsn))
		}
	}
	// The valid neighbour: an operator's own choice stands.
	for _, dsn := range []string{
		"postgres://u:pw@db:5432/app?sslmode=disable",
		"host=db user=u dbname=app sslmode=disable",
	} {
		if !plaintextFallback(dsn) {
			t.Errorf("%q: the operator's sslmode=disable was overruled (%q)", dsn, ApplyPGDSNParams(dsn))
		}
	}
}

// PGSSLMODE is how libpq-style tooling says it without touching the DSN;
// pgx reads it, and a default the DSN gains must not overrule it.
func TestApplyPGDSNParams_KeepsPGSSLMODE(t *testing.T) {
	t.Setenv("PGSSLMODE", "disable")
	cfg, err := pgx.ParseConfig(ApplyPGDSNParams("postgres://u:pw@db:5432/app"))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.TLSConfig != nil {
		t.Errorf("PGSSLMODE=disable was overruled")
	}
}

// A connection refused for want of TLS names the way past it only when the
// sslmode was w17's default; an operator's own sslmode (in the DSN or
// PGSSLMODE) and every other failure are reported as they are.
func TestPGConnectError_NamesTheWayPastTheDefaultOnly(t *testing.T) {
	refused := errors.New("failed to connect: tls error: server refused TLS connection")
	t.Setenv("PGSSLMODE", "")
	for _, dsn := range []string{"postgres://u@db/app", "host=db user=u"} {
		if got := PGConnectError(dsn, refused); !strings.Contains(got.Error(), "sslmode=disable") || !errors.Is(got, refused) {
			t.Errorf("%q: %v", dsn, got)
		}
	}
	for _, dsn := range []string{"postgres://u@db/app?sslmode=require", "host=db user=u sslmode=verify-full"} {
		if got := PGConnectError(dsn, refused); got != refused {
			t.Errorf("%q names its sslmode: %v", dsn, got)
		}
	}
	other := errors.New("password authentication failed")
	if got := PGConnectError("postgres://u@db/app", other); got != other {
		t.Errorf("another failure: %v", got)
	}
	if PGConnectError("postgres://u@db/app", nil) != nil {
		t.Error("nil is not an error")
	}
	t.Setenv("PGSSLMODE", "require")
	if got := PGConnectError("postgres://u@db/app", refused); got != refused {
		t.Errorf("PGSSLMODE names the sslmode: %v", got)
	}
}
