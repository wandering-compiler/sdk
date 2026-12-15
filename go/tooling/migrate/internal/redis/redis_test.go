package redis_test

import (
	"context"
	"strings"
	"testing"

	"github.com/wandering-compiler/sdk/go/tooling/migrate/internal/redis"
)

func TestNew_EmptyDSNRefuses(t *testing.T) {
	_, err := redis.New(context.Background(), "")
	if err == nil || !strings.Contains(err.Error(), "dsn is empty") {
		t.Errorf("expected empty-dsn error, got %v", err)
	}
}

func TestNew_BadSchemeRefuses(t *testing.T) {
	_, err := redis.New(context.Background(), "postgres://x")
	if err == nil {
		t.Errorf("expected scheme error, got nil")
	}
}

// TestParseDSN_Minimal — bare host yields default port 6379, db 0,
// no auth.
func TestParseDSN_Minimal(t *testing.T) {
	got, err := redis.ParseDSN("redis://localhost")
	if err != nil {
		t.Fatalf("ParseDSN: %v", err)
	}
	if a := got.Options.InitAddress; len(a) != 1 || a[0] != "localhost:6379" {
		t.Errorf("InitAddress = %q, want [localhost:6379]", a)
	}
	if got.Options.SelectDB != 0 {
		t.Errorf("SelectDB = %d, want 0", got.Options.SelectDB)
	}
	if !got.Options.ForceSingleClient {
		t.Error("a DSN without cluster=true must open a single-server client")
	}
	if got.Options.Username != "" || got.Options.Password != "" {
		t.Errorf("expected no auth; got user=%q pass=%q", got.Options.Username, got.Options.Password)
	}
}

// TestParseDSN_FullURL — every URL component lands on Options:
// userinfo → Username/Password, port → InitAddress, /N → SelectDB.
func TestParseDSN_FullURL(t *testing.T) {
	got, err := redis.ParseDSN("redis://alice:s3cret@redis-host:6380/3")
	if err != nil {
		t.Fatalf("ParseDSN: %v", err)
	}
	if a := got.Options.InitAddress; len(a) != 1 || a[0] != "redis-host:6380" {
		t.Errorf("InitAddress = %q", a)
	}
	if got.Options.Username != "alice" {
		t.Errorf("Username = %q", got.Options.Username)
	}
	if got.Options.Password != "s3cret" {
		t.Errorf("Password = %q", got.Options.Password)
	}
	if got.Options.SelectDB != 3 {
		t.Errorf("SelectDB = %d, want 3", got.Options.SelectDB)
	}
}

// TestParseDSN_TLS — `rediss://` populates Options.TLSConfig.
func TestParseDSN_TLS(t *testing.T) {
	got, err := redis.ParseDSN("rediss://localhost:6380")
	if err != nil {
		t.Fatalf("ParseDSN: %v", err)
	}
	if got.Options.TLSConfig == nil {
		t.Errorf("rediss:// should set TLSConfig; got nil")
	}
}

// TestParseDSN_NonNumericDB — lib/redis refuses non-numeric
// DB segments.
func TestParseDSN_NonNumericDB(t *testing.T) {
	_, err := redis.ParseDSN("redis://localhost/notnumeric")
	if err == nil {
		t.Errorf("expected non-numeric DB error, got nil")
	}
}

// TestParseDSN_ClusterRefused — the tool scans, locks and snapshots one
// server, so a DSN naming a cluster is refused by name, by ParseDSN, New
// and NewSnapshotter alike.
func TestParseDSN_ClusterRefused(t *testing.T) {
	const dsn = "redis://localhost:7000?cluster=true"
	if _, err := redis.ParseDSN(dsn); err == nil || !strings.Contains(err.Error(), "cluster=true is not supported") {
		t.Errorf("ParseDSN(cluster) = %v, want the cluster refusal", err)
	}
	if _, err := redis.New(context.Background(), dsn); err == nil || !strings.Contains(err.Error(), "cluster=true is not supported") {
		t.Errorf("New(cluster) = %v, want the cluster refusal", err)
	}
	if _, err := redis.NewSnapshotter(dsn); err == nil || !strings.Contains(err.Error(), "cluster=true is not supported") {
		t.Errorf("NewSnapshotter(cluster) = %v, want the cluster refusal", err)
	}
	// cluster=false is the default spelled out: accepted.
	if _, err := redis.ParseDSN("redis://localhost?cluster=false"); err != nil {
		t.Errorf("ParseDSN(cluster=false): %v", err)
	}
}

// TestParseDSN_UnknownOptionRefused — an option the shared DSN parser does
// not know is refused, naming it (go-redis refused it too).
func TestParseDSN_UnknownOptionRefused(t *testing.T) {
	if _, err := redis.ParseDSN("redis://localhost?frobnicate=1"); err == nil || !strings.Contains(err.Error(), "frobnicate") {
		t.Errorf("ParseDSN(unknown option) = %v, want a refusal naming it", err)
	}
}

func TestParseDSN_BadScheme(t *testing.T) {
	_, err := redis.ParseDSN("memcache://x")
	if err == nil {
		t.Errorf("expected scheme error, got nil")
	}
}

func TestParseDSN_MalformedURL(t *testing.T) {
	_, err := redis.ParseDSN("://broken")
	if err == nil {
		t.Errorf("expected parse error, got nil")
	}
}

func TestFilterComments_Strips(t *testing.T) {
	in := `# w17: this is a comment
SET foo bar
# another comment

ZADD w17:migrations 1 ts-1`
	want := `SET foo bar
ZADD w17:migrations 1 ts-1`
	if got := redis.FilterComments(in); got != want {
		t.Errorf("got %q\nwant %q", got, want)
	}
}

func TestFilterComments_AllComments(t *testing.T) {
	in := "# w17: only-comment\n# another\n\n"
	if got := redis.FilterComments(in); got != "" {
		t.Errorf("all-comment script should yield empty, got %q", got)
	}
}

func TestFilterComments_PreservesIndentation(t *testing.T) {
	in := "  EVAL 'return KEYS[1]' 1 foo"
	got := redis.FilterComments(in)
	if !strings.HasPrefix(got, "  EVAL") {
		t.Errorf("indentation lost: %q", got)
	}
}

// TestParseArgv_Bare — bare tokens split on whitespace.
func TestParseArgv_Bare(t *testing.T) {
	argv, err := redis.ParseArgv("HSET w17:migrations 20260429T120000Z abc123")
	if err != nil {
		t.Fatalf("ParseArgv: %v", err)
	}
	want := []string{"HSET", "w17:migrations", "20260429T120000Z", "abc123"}
	if !equalSlices(argv, want) {
		t.Errorf("got %v, want %v", argv, want)
	}
}

// TestParseArgv_DoubleQuotedLuaScript — Lua bodies are double-
// quoted; single quotes inside (Lua string literals) are
// preserved verbatim.
func TestParseArgv_DoubleQuotedLuaScript(t *testing.T) {
	in := `EVAL "local cursor = '0'; return cursor" 0 'users:*'`
	argv, err := redis.ParseArgv(in)
	if err != nil {
		t.Fatalf("ParseArgv: %v", err)
	}
	want := []string{"EVAL", "local cursor = '0'; return cursor", "0", "users:*"}
	if !equalSlices(argv, want) {
		t.Errorf("got %v, want %v", argv, want)
	}
}

// TestParseArgv_EmptyAndWhitespace — empty input → nil argv;
// whitespace-only → nil argv. Caller treats both as no-op.
func TestParseArgv_EmptyAndWhitespace(t *testing.T) {
	for _, in := range []string{"", "   ", "\t\t"} {
		argv, err := redis.ParseArgv(in)
		if err != nil {
			t.Errorf("ParseArgv(%q): unexpected error %v", in, err)
		}
		if argv != nil {
			t.Errorf("ParseArgv(%q) = %v, want nil", in, argv)
		}
	}
}

// TestParseArgv_UnbalancedQuoteRefuses — emit doesn't generate
// escape sequences, so unbalanced quotes can't be valid input.
func TestParseArgv_UnbalancedQuoteRefuses(t *testing.T) {
	for _, in := range []string{
		`EVAL "unclosed`,
		`EVAL 'unclosed`,
	} {
		_, err := redis.ParseArgv(in)
		if err == nil {
			t.Errorf("ParseArgv(%q): expected unbalanced-quote error", in)
		}
	}
}

// TestParseArgv_AdjacentQuoted — `foo"bar"baz` joins as a single
// token. The emitter doesn't produce this shape; the parser
// accepts it for robustness.
func TestParseArgv_AdjacentQuoted(t *testing.T) {
	argv, err := redis.ParseArgv(`SET key "value"`)
	if err != nil {
		t.Fatalf("ParseArgv: %v", err)
	}
	want := []string{"SET", "key", "value"}
	if !equalSlices(argv, want) {
		t.Errorf("got %v, want %v", argv, want)
	}
}

func equalSlices(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
