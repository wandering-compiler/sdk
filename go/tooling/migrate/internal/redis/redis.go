// Package redis is the production Redis Applier. Talks to Redis
// via the native Go client (`github.com/redis/rueidis`); no
// shell-out, no `redis-cli` dep on the deploy host.
//
// The migrator's `emit/redis` produces redis-cli-style command
// text — one command per line, with bare tokens / double-quoted
// Lua scripts / single-quoted key patterns. The Applier
// tokenises each line via `ParseArgv` and dispatches it as an
// arbitrary command (`B().Arbitrary(argv[0]).Args(argv[1:]...)`),
// which accepts any Redis command as an argv. EVAL scripts go
// through the same path — `EVAL script numkeys keys... args...`
// is the canonical shape.
//
// DSN form: `redis://[user:pass@]host[:port][/db][?param=value]`
// (or `rediss://…` for TLS). `lib/redis` parses it — userinfo,
// options, db index — and validates the options the same way for
// every Redis client of the SDK. A DSN with `cluster=true` is
// refused: the tool scans, locks and snapshots one server.
//
// Comment filtering: emit drops `# w17:` markers as no-op
// audit-trail entries. Redis would reject them as commands; we
// strip via FilterComments before tokenising.
package redis

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/redis/rueidis"

	"github.com/wandering-compiler/sdk/go/internal/redisclient"
	"github.com/wandering-compiler/sdk/go/lib/dsnredact"
	applyfetchpb "github.com/wandering-compiler/sdk/go/pb/applyfetch"
	"github.com/wandering-compiler/sdk/go/tooling/datamigrate"
	"github.com/wandering-compiler/sdk/go/tooling/migrate"
)

// Applier wraps a single-server rueidis client. Lazy-connect: New
// parses the DSN + builds the client (which, when the server
// cannot be reached yet, dials again on the first command), so `--dry-run` flows that
// build the Applier but never call Apply don't require live
// connectivity.
type Applier struct {
	client rueidis.Client

	// parallelOverride is the operator-supplied
	// `--parallel <N>` from the CLI. 0 = no override; YAML
	// data migrations fall back to the migration's project-
	// side `parallel:` field, then to datamigrate.DefaultParallel.
	// Only meaningful for YAML data migrations;
	// command-style bodies ignore it.
	parallelOverride int

	// Run-lock tunables. 0 = use the runlock
	// package defaults; tests set them small to exercise the
	// heartbeat / TTL paths without real-time waits.
	lockTTL  time.Duration
	lockBeat time.Duration

	// held is the run lock this applier took, if any. Every write asks
	// it first (stillHeld), so a run that lost its lock stops before
	// the next write instead of racing whoever took it over.
	held *redisRunLock
}

var _ migrate.Applier = (*Applier)(nil)
var _ migrate.Schemaless = (*Applier)(nil)
var _ migrate.Wiper = (*Applier)(nil)

// New parses the DSN (refusing `cluster=true`) + builds the client.
// Returns a usable Applier even when the server is unreachable
// — the first Apply / AppliedHead surfaces the connection error
// (matches the previous redis-cli shape, where the exec failed
// at command time).
func New(_ context.Context, dsn string) (*Applier, error) {
	if dsn == "" {
		return nil, fmt.Errorf("redis.New: dsn is empty")
	}
	if _, err := ParseDSN(dsn); err != nil {
		return nil, fmt.Errorf("redis.New: %w", err)
	}
	client, err := redisclient.OpenDriver(dsn)
	if err != nil {
		return nil, fmt.Errorf("redis.New: %w", dsnredact.Err(err))
	}
	return &Applier{client: client}, nil
}

// AppliedHead returns the newest applied-migration timestamp by
// reading `HKEYS w17:migrations` and picking the max-by-lex
// member. The bookkeeping hash is populated by
// `applied.Redis()`: every successful migration
// HSETs `w17:migrations <ts> <hex(sha256)>`. Empty / missing
// hash → empty string (= "no migrations applied yet"), which
// the orchestrator interprets as "run every pending
// migration". w17's YYYYMMDDTHHMMSSZ id format is lex-sortable
// == chrono-sortable, so max-lex == newest.
func (a *Applier) AppliedHead(ctx context.Context) (string, error) {
	keys, err := a.client.Do(ctx, a.client.B().Hkeys().Key("w17:migrations").Build()).AsStrSlice()
	if err != nil {
		// HKeys against a missing key yields an empty slice, not
		// an error — anything coming through here is a real
		// connection / auth problem worth surfacing.
		return "", fmt.Errorf("redis HKEYS w17:migrations: %w", err)
	}
	var head string
	for _, k := range keys {
		if k > head {
			head = k
		}
	}
	return head, nil
}

// Apply pipes the migration's command bodies through the Redis
// client. up_post_tx is honoured the same way as up_sql (Redis
// has no transactional vs non-transactional distinction; the
// migrator emits both fields uniformly).
//
// Bodies whose up_sql is a YAML data
// migration dispatch through applyYAMLDataMigration instead —
// per-key SCAN+GET+modify+SET loop driven by the parsed
// Operations[]. Detection via lib/datamigrate.LooksLikeYAML.
func (a *Applier) Apply(ctx context.Context, m *applyfetchpb.Migration) error {
	if datamigrate.LooksLikeYAML([]byte(m.GetUpSql())) {
		return a.applyYAMLDataMigration(ctx, m)
	}
	if err := a.run(ctx, m.GetUpSql()); err != nil {
		return fmt.Errorf("redis apply up_sql: %w", err)
	}
	if pt := m.GetUpPostTx(); pt != "" {
		if err := a.run(ctx, pt); err != nil {
			return fmt.Errorf("redis apply up_post_tx: %w", err)
		}
	}
	return nil
}

// Rollback runs the migration's down payload. Order: down_pre_tx
// first (per the apply-direction inverse), then down_sql.
// applied.Redis() injects the HDEL bookkeeping erase into
// down_sql; the user's down body (e.g. SCAN+UNLINK) lives
// alongside.
//
// YAML data migration bodies (forward up_sql is YAML)
// dispatch through rollbackYAMLDataMigration. The down body is
// either an auto-derived YAML inverse (RENAME swap, ADD
// reverses to REMOVE) or a `# w17:irreversible:` comment block
// — the latter is refused (no override).
func (a *Applier) Rollback(ctx context.Context, m *applyfetchpb.Migration) error {
	if datamigrate.LooksLikeYAML([]byte(m.GetUpSql())) {
		return a.rollbackYAMLDataMigration(ctx, m)
	}
	if err := a.run(ctx, m.GetDownPreTx()); err != nil {
		return fmt.Errorf("redis rollback down_pre_tx: %w", err)
	}
	if err := a.run(ctx, m.GetDownSql()); err != nil {
		return fmt.Errorf("redis rollback down_sql: %w", err)
	}
	return nil
}

// Wipe flushes the connected logical DB (migrate.Wiper) — the dev
// fresh-build primitive. FLUSHDB drops every key in this DB only (not
// the whole server), leaving it empty.
func (a *Applier) Wipe(ctx context.Context, _ []string) error {
	if err := a.client.Do(ctx, a.client.B().Flushdb().Build()).Error(); err != nil {
		return fmt.Errorf("redis Wipe: %w", err)
	}
	return nil
}

// Close shuts the client + its connections.
func (a *Applier) Close() error {
	if a.client == nil {
		return nil
	}
	a.client.Close()
	return nil
}

// SetParallelOverride installs the operator's `--parallel <N>`
// CLI value. Forwarded by the factory at construction. 0 = no
// override (fall through to the YAML migration's `parallel:`
// field, then datamigrate.DefaultParallel).
//
// Only consulted by YAML data migrations; the
// command-style migration path runs sequentially regardless.
func (a *Applier) SetParallelOverride(n int) {
	a.parallelOverride = n
}

// run tokenises script line-by-line and dispatches each as an
// arbitrary command. Empty / comment-only lines are
// skipped (matches the redis-cli stdin behaviour: blank lines
// are no-ops). Unbalanced-quote errors from ParseArgv surface
// as Apply errors with the offending line included.
func (a *Applier) run(ctx context.Context, script string) error {
	cmds := FilterComments(script)
	if cmds == "" {
		return nil
	}
	for _, line := range strings.Split(cmds, "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		argv, err := ParseArgv(line)
		if err != nil {
			return fmt.Errorf("parse: %w", err)
		}
		if len(argv) == 0 {
			continue
		}
		if err := a.do(ctx, argv); err != nil {
			return fmt.Errorf("exec %q: %w", line, err)
		}
	}
	return nil
}

// do dispatches one argv to the client as an arbitrary command:
// the name is argv[0], the rest are its arguments. The client is a
// single-server one, so the command needs no key slot (Keys).
//
// The command is a write as far as the client knows, so it is
// never retried: a line that may have run must not run twice.
//
// `Nil` results are treated as success: e.g. a GET of a missing
// key replies nil, which is not a failure of the migration.
func (a *Applier) do(ctx context.Context, argv []string) error {
	if err := a.stillHeld(); err != nil {
		return err
	}
	// The command builder panics on these two; refuse them as errors.
	if argv[0] == "" {
		return errors.New("empty command name")
	}
	if strings.HasSuffix(strings.ToUpper(argv[0]), "SUBSCRIBE") {
		return fmt.Errorf("%s is not a migration command", argv[0])
	}
	cmd := a.client.B().Arbitrary(argv[0]).Args(argv[1:]...).Build()
	if err := a.client.Do(ctx, cmd).Error(); err != nil {
		if rueidis.IsRedisNil(err) {
			return nil
		}
		return err
	}
	return nil
}

// FilterComments strips `# w17:` no-op marker lines + blank
// lines from a script. Exposed for tests + for any callers
// that want the same hygiene.
func FilterComments(script string) string {
	var out strings.Builder
	for _, line := range strings.Split(script, "\n") {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" || strings.HasPrefix(trimmed, "#") {
			continue
		}
		out.WriteString(line)
		out.WriteByte('\n')
	}
	return strings.TrimRight(out.String(), "\n")
}

// SchemalessStore marks this dialect's store as holding no SQL schema —
// see migrate.Schemaless. A live-base sync may skip it in silence; there
// is nothing to observe and nothing an unobserved plan could freeze.
func (a *Applier) SchemalessStore() {}
