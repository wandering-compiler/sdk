// Package migratecli is the `migrate` subcommand a generated storage binary
// mounts, so the binary that OWNS a database is the thing that migrates it.
//
// Why it is not `w17ctl`'s job any more: applying a migration needs the
// database, and a production database is deliberately unreachable from
// anywhere but its own network — `infra/services/console/prod/compose.yaml`
// says it in as many words ("No published ports: reachable only on the
// overlay"). So the applier has to RUN where the database lives, and the
// thing already running there, already holding the DSNs, is the storage
// bundle. Everything else about the design follows from that one constraint.
//
// It carries no compiler knowledge and cannot: a migration body is native SQL
// the console lowered at generate time, and this package's whole job is to
// hand those bytes to a driver. The apply closure has ZERO private srcgo and
// zero DQL packages in it — the same closure `w17ctl` links today, mounted
// somewhere else.
package migratecli

import (
	"context"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/wandering-compiler/sdk/go/lib/filegc"
	applyfetchpb "github.com/wandering-compiler/sdk/go/pb/applyfetch"
	"github.com/wandering-compiler/sdk/go/tooling/migrate"
	"github.com/wandering-compiler/sdk/go/tooling/migrate/binroots"
	"github.com/wandering-compiler/sdk/go/tooling/migrate/factory"
)

// Options is what the generated binary knows and this package does not.
type Options struct {
	// Connections the calling bundle owns. A storage bundle migrates ITS
	// connections and no others — two bundles in one project each hold a
	// different slice of the lock, and a bundle reaching past its own would
	// apply DDL for a database it does not serve and cannot test against.
	//
	// Empty means every connection in the lock, which is what a single-bundle
	// project wants and what a test harness passes.
	Connections []string

	// Domains the calling bundle serves — the w17 domain(s) whose storage
	// tier this binary is. `fixtures apply` seeds these domains' fixtures and
	// no others: the image ships the project's WHOLE rendered fixtures tree,
	// and without this a run with no --domain seeded every domain's rows into
	// this bundle's store — failing on a table that store does not have, or
	// writing silently into a same-named one. A --domain naming any other
	// domain is refused.
	//
	// Empty means the bundle's identity is unknown (a binary generated before
	// the field existed, or a test harness): every domain is in scope, and
	// what keeps another store's rows out is the connection the renderer
	// recorded beside each seed.
	Domains []string

	// Dialects maps each of Connections to its store's dialect ("postgres",
	// "mysql", "sqlite", "redis", …), as the generated bundle declares it.
	// Seeding reads it to tell a store that can take a fixture from one that
	// cannot WITHOUT that store's DSN: a binary serving app-postgres and
	// app-mysql, run with only the Postgres DSN set, must still know that an
	// old render's "app-mysql" names a store no seed goes to. Absent entries
	// (and a nil map, from a binary generated before the field) fall back to
	// the DSN's scheme, where one is set.
	Dialects map[string]string

	// GC is what `<binary> gc` collects: the bundle's file fields with a
	// retention, per connection, and how to open each database and store
	// (lib/filegc). Nil when the bundle has none — `gc` then says so.
	GC *filegc.Config

	// Out is the progress sink. Defaults to os.Stdout.
	Out io.Writer

	// Getenv reads the DSN + console variables. Nil means os.Getenv, which is
	// what a deployed binary uses.
	//
	// It exists so a harness can drive the REAL entry point rather than a
	// reimplementation of it: the alternative is t.Setenv, which is process
	// global and rules out running two fixtures at once. A seam that lets the
	// migration suite exercise this code path instead of a copy of it is worth
	// one field.
	Getenv func(string) string
}

// getenv resolves the environment reader.
func (o Options) getenv() func(string) string {
	if o.Getenv != nil {
		return o.Getenv
	}
	return os.Getenv
}

// Dispatch is the ONE branch a generated main needs. argv is os.Args[1:]; it
// reports whether the first word was a built-in root and, if so, what running
// it did.
//
// One entry point rather than a branch per root, because the alternative was
// tried: the migrate branch was written into the thin-entry template and the
// kv and mixed bundles — which render their own func main — shipped carrying
// the connection list and NO branch to act on it. A root added here now
// reaches every flavour that already calls Dispatch, instead of reaching the
// flavours somebody remembered.
func Dispatch(ctx context.Context, argv []string, opts Options) (bool, error) {
	if len(argv) == 0 {
		return false, nil
	}
	switch argv[0] {
	case binroots.Migrate:
		return true, Main(ctx, argv[1:], opts)
	case binroots.Fixtures:
		return true, Fixtures(ctx, argv[1:], opts)
	case binroots.GC:
		return true, filegc.Main(ctx, argv[1:], opts.GC, out(opts), os.Stderr)
	case "-h", "--help", "help":
		// A binary asked for help must not answer by binding a port. A
		// consumer ran `<binary> --help` inside a container, read "starting
		// on :50051", and concluded the binary ignored its arguments
		// entirely — which sent them looking for a way to apply a schema
		// that this binary does have.
		//
		// A FLAG still falls through: the generated main has its own, and
		// this package must not interpret them.
		fmt.Fprint(out(opts),
			"usage: <binary> [command]\n\n"+
				"  migrate    apply / fetch / roll back / report this bundle's migrations\n"+
				"  fixtures   apply the rendered seed data\n"+
				"  gc         delete uploaded files no row references, after their retention\n"+
				"  health     probe this binary's listeners (a container HEALTHCHECK)\n"+
				"  check-config  check this service's configuration and connect to the servers it names\n\n"+
				"Run a command with --help for its flags. With no command the bundle\n"+
				"starts its server, which is what a container image does by default.\n")
		return true, nil
	}
	// A VERB this package does not know is an error, not a server start.
	//
	// It used to fall through, and the cost was not a confusing message — it
	// was a stack that never came up and never said why. A consumer's compose
	// step ran `<binary> schema apply …` after that verb was removed; the
	// binary bound :50051 and sat there, and the step it gated on
	// `service_completed_successfully` waited forever.
	// Without the right env var the same call printed a DSN error instead,
	// which sent them looking at configuration.
	//
	// The test is the leading dash, and it is exact: flags belong to the
	// generated main and keep falling through, while a bare word is a command
	// and this package owns the command table. "Start the server" is what NO
	// argument means, not what any argument means.
	if !strings.HasPrefix(argv[0], "-") {
		return true, fmt.Errorf(
			"unknown command %q\n\n"+
				"  migrate    apply / fetch / roll back / report this bundle's migrations\n"+
				"  fixtures   apply the rendered seed data\n"+
				"  gc         delete uploaded files no row references, after their retention\n"+
				"  health     probe this binary's listeners (a container HEALTHCHECK)\n"+
				"  check-config  check this service's configuration and connect to the servers it names\n\n"+
				"With NO command the bundle starts its server, which is what a container\n"+
				"image does by default. There is no `schema` command: a generated binary\n"+
				"carries its migrations, so there is no schema for it to read.",
			argv[0])
	}
	return false, nil
}

// out resolves the writer the roots print to, so --help lands where every
// other line from this package does.
func out(opts Options) io.Writer {
	if opts.Out != nil {
		return opts.Out
	}
	return os.Stdout
}

// Main runs `migrate <subcommand>`; args are the tokens AFTER the `migrate`
// word. Returns an error the caller reports and exits non-zero on.
func Main(ctx context.Context, args []string, opts Options) error {
	out := opts.Out
	if out == nil {
		out = os.Stdout
	}
	if len(args) == 0 {
		return usageErr("")
	}
	switch args[0] {
	case "apply":
		return runApply(ctx, args[1:], opts, out)
	case "fetch":
		return runFetch(ctx, args[1:], opts, out)
	case "rollback":
		return runRollback(ctx, args[1:], opts, out)
	case "status":
		return runStatus(ctx, args[1:], opts, out)
	case "-h", "--help", "help":
		fmt.Fprint(out, usage)
		return nil
	default:
		return usageErr(args[0])
	}
}

// Fixtures runs `fixtures <subcommand>`; args are the tokens AFTER the
// `fixtures` word.
//
// A sibling of `migrate` rather than a verb under it. Seeding and migrating
// are the same KIND of operation — a console-rendered artefact executed
// against a database this binary owns — but they are not stages of one
// another: a deploy migrates on every release and seeds on almost none, and
// burying the rarer one inside the routine one invites running it by reflex.
func Fixtures(ctx context.Context, args []string, opts Options) error {
	out := opts.Out
	if out == nil {
		out = os.Stdout
	}
	if len(args) == 0 {
		return fmt.Errorf("fixtures: a subcommand is required (apply or adopt)\n\n%s", fixturesUsage)
	}
	switch args[0] {
	case "-h", "--help", "help":
		fmt.Fprint(out, fixturesUsage)
		return nil
	}
	return runFixtures(ctx, args, opts, out)
}

const fixturesUsage = `usage: <binary> fixtures <command> [flags]

  apply    seed the rendered fixtures into a database this bundle owns
  adopt    record that a database copied from another environment is this one's

fixtures apply

Apply the project's rendered fixtures to a database this bundle owns. The
whole group runs as ONE transaction: fixtures reference each other across
files, so a half-applied group is a state no fixture describes.

  --lock PATH        lock file naming this bundle's connections (default w17/lock.yaml)
  --fixtures DIR     directory of rendered seeds (default w17/fixtures)
  --fetch            render over the wire instead of reading DIR; needs W17_CONSOLE_ADDR
  --console ADDR     console endpoint; overrides W17_CONSOLE_ADDR
  --group GROUP      fixture group to seed; omitted = the default group
  --domain DOMAIN    seed just this domain; omitted = the domain(s) this binary
                     serves. A domain the binary does not serve is refused:
                     its rows belong in the store that domain's bundle owns
  --connection CONN  which owned connection to seed (needed if the bundle serves
                     several and the render does not name the store)
  --dry-run          list what would be applied, apply nothing
  --timeout DUR      deadline for the whole seed (default W17_SEED_TIMEOUT, else
                     10m; 0 = none): a seed waiting longer is blocked on
                     another session's lock
  --allow-stale      seed even when the rendered seeds no longer match the
                     fixtures beside them or the schema they were rendered
                     against (refused by default: a stale render seeds
                     yesterday's rows, or today's in the wrong order)

A deployed environment (W17_ENV names it) takes the default group and its own,
env/<environment>. Its first seed records the name on the database (in the
comment of w17_migrations), and from then on the database refuses env/<other>
and dev, whoever runs the command. What any other group means is the project's
to decide. A database nobody recorded, seeded without W17_ENV, takes every
group: that is a local stack.

A binary seeds ITS OWN store and nothing else. The image carries every
domain's rendered fixtures, so two rules keep another domain's rows out: the
default scope is the domain(s) this binary serves, and a fixture whose render
names a connection this binary does not serve is refused (or, when the
binary's own domains are unknown and no --domain was given, skipped with a
note). Each domain's fixtures are seeded by that domain's binary.

The DSN comes from W17_TARGET_<CONNECTION>, never a flag.

fixtures adopt --from ENV [--connection CONN] [--lock PATH] [--timeout DUR]

For a database restored from ENV's backup into this environment: it still says
it is ENV's, and refuses this environment's own group. adopt records it as
W17_ENV's. It changes no row: the ones ENV had are still there.
`

const usage = `usage: <binary> migrate <command> [flags]

  apply    apply every pending migration up to each connection's pinned target
  fetch    download artefacts from the console into --migrations, apply nothing
  rollback run the DOWN bodies of everything applied above --to, in reverse
  status   report what is applied and what is pending, and change nothing

Seeding is "<binary> fixtures apply", a sibling of this command rather than a
verb under it — see "<binary> fixtures --help".

flags (apply):
  --lock PATH         lock file holding the per-connection targets (default w17/lock.yaml)
  --migrations DIR    directory of artefacts a fetch produced (default w17/migrations)
  --console ADDR      console endpoint; overrides W17_CONSOLE_ADDR
  --fetch             pull the set from the console and apply it WITHOUT writing
                      to disk; ignores --migrations. Needs W17_CONSOLE_ADDR +
                      W17_TOKEN, and W17_DPOP_KEY (the path of the device key
                      the token was issued for) when the console binds tokens
                      to a device key; unset, the token goes as a plain bearer
  --dry-run           print what would apply, apply nothing
  --checks            run each pending migration's pre-apply data checks (the
                      planner's NEEDS_CONFIRM probes) before it, and refuse it
                      with the check's name, row count and rationale when one
                      finds rows. Off by default — each probe is a table scan.
                      W17_MIGRATE_CHECKS=1 turns it on for every apply
  --log-format text|json
  --parallel N        worker count for KV data migrations; 0 = the migration's own

flags (status): those of apply, plus
  --exit-code         exit non-zero while anything is pending — for a deploy
                      that reads the one-off task's exit code, not its output

flags (rollback):
  --to MIGRATION_ID   highest id to KEEP applied. REQUIRED and has no default:
                      rollback is destructive, and an omitted value that meant
                      "everything" would be one forgotten flag away from an
                      empty database. Pass --to="" to mean everything, and mean it.
  --checks            run each migration's DOWN checks (the planner's probes for
                      a rollback that would refuse or lose data) before its down
                      body, and refuse it when one finds rows — as apply --checks
                      does forward. Off by default; W17_MIGRATE_CHECKS=1 turns it
                      on for every rollback too

Database DSNs are read from W17_TARGET_<CONNECTION> environment variables,
never from flags — a credential in a flag lands in shell history and in every
process listing on the host.

"apply --fetch" is the one-step form for a container with no writable disk.
"fetch" then "apply" stays available for an operator who wants to look at the
artefacts in between, and for a deployment that would rather not hold a
console credential at all. "fetch" writes the console's list of replaced
migrations (w17-replaced.json) beside the artefacts; ship it with them, so
"apply" refuses a database whose applied migration was replaced.
`

func usageErr(got string) error {
	if got == "" {
		return fmt.Errorf("migrate: a subcommand is required (apply, fetch, rollback, status)\n\n%s", usage)
	}
	if got == binroots.Fixtures {
		return fmt.Errorf("migrate: seeding is its own command — run `fixtures apply`, not `migrate fixtures`\n\n%s", fixturesUsage)
	}
	return fmt.Errorf("migrate: unknown subcommand %q (want apply, fetch, rollback, status)\n\n%s", got, usage)
}

// applyFlags is the flag set apply and status share; status ignores the ones
// that only mean something when something is actually run.
type applyFlags struct {
	lock       string
	migrations string
	fixtures   string
	console    string
	domain     string
	group      string
	connection string
	to         string
	from       string
	toSet      bool
	fetch      bool
	dryRun     bool
	allowNoDSN bool
	// allowStale: fixtures apply seeds from a render older than its fixtures
	// or rendered against another schema.
	allowStale bool
	// verb is the subcommand these flags were parsed for.
	verb      string
	logFormat string
	parallel  int
	fake      bool
	// checks: apply runs each migration's pre-apply checks first.
	checks bool
	// exitCode: status fails while anything is pending.
	exitCode bool
	lockWait time.Duration
	// timeout: the deadline of an apply, rollback or fixtures apply run;
	// 0 = none.
	timeout time.Duration
	// timeoutSet: --timeout was given (fixtures apply has its own default).
	timeoutSet bool
}

func parseFlags(name string, args []string, out io.Writer) (applyFlags, error) {
	f := applyFlags{verb: name}
	fs := flag.NewFlagSet("migrate "+name, flag.ContinueOnError)
	fs.SetOutput(out)
	fs.StringVar(&f.lock, "lock", "w17/lock.yaml", "lock file holding per-connection targets")
	fs.StringVar(&f.migrations, "migrations", "w17/migrations", "directory of fetched artefacts")
	fs.StringVar(&f.console, "console", "", "console endpoint; overrides W17_CONSOLE_ADDR")
	fs.StringVar(&f.to, "to", "", "rollback only: highest migration id to KEEP applied")
	fs.StringVar(&f.from, "from", "", "fixtures adopt only: the environment the database is recorded as today")
	fs.StringVar(&f.fixtures, "fixtures", "w17/fixtures", "fixtures only: directory of rendered seeds a render step produced")
	fs.StringVar(&f.domain, "domain", "", "fixtures only: seed just this domain (empty = the domain(s) this binary serves); another domain is refused")
	fs.StringVar(&f.group, "group", "", "fixtures only: fixture group to seed; empty = the default group")
	fs.StringVar(&f.connection, "connection", "", "fixtures only: which owned connection to seed; needed when the bundle serves more than one")
	fs.BoolVar(&f.fetch, "fetch", false, "pull artefacts from the console and apply in memory (no disk)")
	fs.BoolVar(&f.dryRun, "dry-run", false, "print pending migrations without applying")
	fs.BoolVar(&f.checks, "checks", false, "apply/rollback: run each migration's data checks for that direction before its body and refuse it when one finds rows (also W17_MIGRATE_CHECKS=1)")
	fs.BoolVar(&f.fake, "fake", false, "apply only: RECORD each pending migration without running it — for a database that already holds what they describe. Each is checked against the database first and refused if it does not match")
	fs.BoolVar(&f.allowStale, "allow-stale", false, "fixtures only: seed from rendered seeds that no longer match the fixtures beside them or the schema they were rendered against (the deliberate override — a stale render seeds yesterday's rows)")
	fs.BoolVar(&f.allowNoDSN, "allow-no-dsn", false, "fixtures only: succeed instead of failing when NO owned connection has a DSN (opt in to doing nothing)")
	fs.StringVar(&f.logFormat, "log-format", "text", "per-migration log line format: text or json")
	fs.BoolVar(&f.exitCode, "exit-code", false, "status only: exit non-zero while anything is pending (for a deploy that can read an exit code, not the output)")
	fs.IntVar(&f.parallel, "parallel", 0, "worker count for KV data migrations; 0 = the migration's own")
	fs.DurationVar(&f.lockWait, "lock-wait", migrate.DefaultLockWait, "apply/rollback: how long to wait for another run's migration lock before giving up; 0 = fail at once")
	fs.DurationVar(&f.timeout, "timeout", defaultRunTimeout, "apply/rollback/fixtures apply: deadline for the whole run, after which it stops (a long migration needs more; fixtures apply defaults to W17_SEED_TIMEOUT, else 10m); 0 = no deadline")
	if err := fs.Parse(args); err != nil {
		return f, fmt.Errorf("migrate %s: %w", name, err)
	}
	if f.logFormat != "text" && f.logFormat != "json" {
		return f, fmt.Errorf("migrate %s: --log-format must be text or json, got %q", name, f.logFormat)
	}
	// "." and "./" are the natural way to write "no group" and read as such;
	// our own published recipe used `--group .` and produced the registry key
	// `./acl-roles`, which matched nothing. Normalised
	// here rather than at each reader, so the listing and the lookup agree.
	f.group = strings.TrimSuffix(strings.TrimSpace(f.group), "/")
	if f.group == "." {
		f.group = ""
	}
	fs.Visit(func(fl *flag.Flag) {
		switch fl.Name {
		case "to":
			f.toSet = true
		case "timeout":
			f.timeoutSet = true
		}
	})
	// Read only by `fixtures apply`. Elsewhere it would be accepted and do
	// nothing, and its name promises the one thing apply, status and
	// rollback deliberately never do: carry on without a DSN.
	if f.allowNoDSN && name != "fixtures apply" {
		return f, fmt.Errorf("migrate %s: --allow-no-dsn applies only to `fixtures apply`\n"+
			"  why: only seeding has a do-nothing mode for a missing DSN; `migrate %s` would silently ignore the flag (apply, status and rollback need the DSN of every connection the lock pins)\n"+
			"  fix: drop --allow-no-dsn",
			name, name)
	}
	// Every verb shares this flag set, and each reads only part of it. A
	// flag set on a verb that does not read it used to be accepted and
	// ignored — `status --fake`, `apply --to 20260101…`, `apply --domain
	// billing` all ran as if it had not been given, and the operator who
	// typed it was told nothing.
	var stray error
	fs.Visit(func(fl *flag.Flag) {
		if stray != nil || flagVerbs[fl.Name][name] {
			return
		}
		var on []string
		for _, v := range verbOrder {
			if flagVerbs[fl.Name][v] {
				on = append(on, "`"+v+"`")
			}
		}
		stray = fmt.Errorf("migrate %s: --%s has no effect on `%s`\n"+
			"  why: it is read only by %s; here it would be accepted and ignored\n"+
			"  fix: drop --%s, or run the verb it belongs to",
			name, fl.Name, name, strings.Join(on, ", "), fl.Name)
	})
	if stray != nil {
		return f, stray
	}
	return f, nil
}

// verbOrder lists the verbs parseFlags serves, for messages.
var verbOrder = []string{"apply", "status", "rollback", "fetch", "fixtures apply", "fixtures adopt"}

// flagVerbs names, per flag, the verbs that read it. A flag missing a verb
// here is refused on that verb rather than silently ignored.
var flagVerbs = map[string]map[string]bool{
	"lock":         {"apply": true, "status": true, "rollback": true, "fetch": true, "fixtures apply": true, "fixtures adopt": true},
	"migrations":   {"apply": true, "status": true, "rollback": true, "fetch": true},
	"console":      {"apply": true, "status": true, "rollback": true, "fetch": true, "fixtures apply": true},
	"fetch":        {"apply": true, "status": true, "rollback": true, "fixtures apply": true},
	"parallel":     {"apply": true, "rollback": true},
	"lock-wait":    {"apply": true, "rollback": true},
	"timeout":      {"apply": true, "rollback": true, "fixtures apply": true, "fixtures adopt": true},
	"dry-run":      {"apply": true, "rollback": true, "fixtures apply": true},
	"log-format":   {"apply": true, "rollback": true},
	"fake":         {"apply": true},
	"checks":       {"apply": true, "rollback": true},
	"exit-code":    {"status": true},
	"to":           {"rollback": true},
	"fixtures":     {"fixtures apply": true},
	"domain":       {"fixtures apply": true},
	"group":        {"fixtures apply": true},
	"connection":   {"fixtures apply": true, "fixtures adopt": true},
	"from":         {"fixtures adopt": true},
	"allow-stale":  {"fixtures apply": true},
	"allow-no-dsn": {"fixtures apply": true},
}

func runApply(ctx context.Context, args []string, opts Options, out io.Writer) error {
	f, err := parseFlags("apply", args, out)
	if err != nil {
		return err
	}
	cfg, err := buildConfig(ctx, f, opts, out)
	if err != nil {
		return err
	}
	cfg.DryRun = f.dryRun
	cfg.LogFormat = f.logFormat
	cfg.Fake = f.fake
	cfg.Checks = f.checks || checksFromEnv(opts.getenv())
	cfg.LockWait = lockWaitOf(f.lockWait)
	if f.fake && f.dryRun {
		// Both mean "do not run the body", and they disagree about the
		// ledger: one writes the row, the other writes nothing. Silently
		// picking either would make a rehearsal indistinguishable from the
		// real thing.
		return fmt.Errorf("migrate apply: --fake and --dry-run are different questions — --dry-run prints what WOULD happen, --fake records it. Pick one")
	}
	ctx, cancel := runContext(ctx, f.timeout)
	defer cancel()
	return migrate.Run(ctx, cfg)
}

func runStatus(ctx context.Context, args []string, opts Options, out io.Writer) error {
	f, err := parseFlags("status", args, out)
	if err != nil {
		return err
	}
	cfg, err := buildConfig(ctx, f, opts, out)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	pending, err := migrate.Plan(ctx, cfg)
	if err != nil {
		return err
	}
	return reportStatus(out, pending, f.exitCode)
}

// reportStatus prints the plan; with exitCode a pending migration is an error,
// for a deploy that sees the one-off task's exit code and not its output.
func reportStatus(out io.Writer, pending []migrate.Pending, exitCode bool) error {
	if len(pending) == 0 {
		fmt.Fprintln(out, "migrate status: up to date — nothing pending")
		return nil
	}
	fmt.Fprintf(out, "migrate status: %d migration(s) pending\n", len(pending))
	for _, p := range pending {
		fmt.Fprintf(out, "  %-24s %s\n", p.Connection, p.Migration.GetId())
	}
	if exitCode {
		return fmt.Errorf("migrate status: %d migration(s) pending (--exit-code)", len(pending))
	}
	return nil
}

// runRollback runs the down bodies of everything applied above --to, newest
// first.
//
// It lives here for the same reason apply does — it writes to the database, so
// it runs where the database is. It is if anything the stronger case: a
// rollback is the operation you reach for when something is already wrong, and
// needing a second tool installed somewhere with network reach to the database
// is exactly the wrong moment to discover it is missing.
func runRollback(ctx context.Context, args []string, opts Options, out io.Writer) error {
	f, err := parseFlags("rollback", args, out)
	if err != nil {
		return err
	}
	// --to is REQUIRED, and the empty string is a legal VALUE of it rather
	// than its absence. Defaulting an omitted --to to "" would make "roll back
	// everything" the behaviour of forgetting a flag.
	if !f.toSet {
		return fmt.Errorf(
			"migrate rollback: --to is required\n" +
				"  --to <id>  roll back everything applied ABOVE that id, keeping it\n" +
				"  --to \"\"    roll back everything currently applied\n" +
				"  why: no default. The value that means \"undo all of it\" must be typed,\n" +
				"       not arrived at by leaving a flag off a destructive command.")
	}
	cfg, err := buildConfig(ctx, f, opts, out)
	if err != nil {
		return err
	}
	ctx, cancel := runContext(ctx, f.timeout)
	defer cancel()
	return migrate.RunRollback(ctx, migrate.RollbackConfig{
		Targets:       cfg.Targets,
		MigrationsDir: cfg.MigrationsDir,
		MigrationsFS:  cfg.MigrationsFS,
		ApplierFor:    cfg.ApplierFor,
		Out:           out,
		DryRun:        f.dryRun,
		LogFormat:     f.logFormat,
		ToMigrationID: f.to,
		LockWait:      lockWaitOf(f.lockWait),
		Checks:        f.checks || checksFromEnv(opts.getenv()),
	})
}

// warnUnpinned names, out loud, every connection this binary serves that the
// lock pins no migration for.
//
// Such a connection used to be skipped in silence: `status` printed "up to
// date — nothing pending", `apply` succeeded, and when the connection had
// tables its database stayed EMPTY under a green deploy (for example, a
// domain whose schema had never been generated).
//
// It WARNS rather than refuses because the binary cannot tell the two cases
// apart. A Postgres connection with tables and a pin missing is that
// failure; a Redis connection with nothing to migrate is unpinned
// legitimately, forever. The lock carries no dialect and the binary no
// schema — refusing here blocked the second to catch the first (the first
// version of this did, and an e2e over a Redis connection caught it).
//
// The strict gate lives where the truth is: `w17ctl migrate check
// --generated` asks the console, which knows every connection's schema, and
// fails when one has changes no migration covers or a migration the lock
// does not pin. The warning sends the reader there.
//
// Rollback and fixtures do not warn: rolling back nothing is correct, and
// seeding needs a database, not a pin.
func warnUnpinned(verb string, targets []migrate.ConnTarget, lockPath string, out io.Writer) {
	for _, t := range targets {
		if t.TargetMigrationID != "" {
			continue
		}
		fmt.Fprintf(out, "migrate %s: WARNING %s pins no migration for %s, which this binary serves — nothing is applied to it.\n"+
			"  If it has tables, its database stays EMPTY: the lock never received its migration.\n"+
			"  check: `w17ctl migrate check --generated` (CI identity) fails when that is the case; a connection with nothing to migrate (often Redis/KV) is fine.\n",
			verb, lockPath, t.Connection)
	}
}

// buildConfig assembles the orchestrator config from the lock, the owned
// connection set, and the environment's DSNs.
func buildConfig(ctx context.Context, f applyFlags, opts Options, out io.Writer) (migrate.Config, error) {
	lk, err := migrate.LoadLockView(f.lock)
	if err != nil {
		return migrate.Config{}, fmt.Errorf("migrate: %w", err)
	}
	targets := ownedTargets(lk.ConnTargets(), opts.Connections)
	// FIRST, before a DSN is resolved or anything is fetched: when a later
	// step fails on something else (a pinned connection's missing DSN, no
	// console address for --fetch), the unpinned warning is already out and
	// may be the actual answer. apply and status only.
	if f.verb == "apply" || f.verb == "status" {
		warnUnpinned(f.verb, targets, f.lock, out)
	}
	if len(targets) == 0 {
		// Not an error worth failing a deploy over on its own, but it must not
		// read as success either: a bundle that migrates nothing because it
		// matched no connection is a wiring mistake, and "nothing pending" is
		// exactly what it would otherwise print.
		return migrate.Config{}, fmt.Errorf(
			"migrate: none of this bundle's connections (%s) appear in %s\n"+
				"  why: the binary migrates the connections it serves; a name that is not in the lock\n"+
				"       is either a stale build or the wrong lock for this deployment",
			strings.Join(opts.Connections, ", "), f.lock,
		)
	}
	if err := refuseSharedDSNVariable("migrate", targets); err != nil {
		return migrate.Config{}, err
	}
	specs, err := dsnSpecs(targets, opts.getenv())
	if err != nil {
		return migrate.Config{}, err
	}
	cfg := migrate.Config{
		Targets:    targets,
		ApplierFor: factory.FromTargets(specs, factory.WithParallel(f.parallel)),
		Out:        out,
	}
	if !f.fetch {
		cfg.MigrationsDir = f.migrations
		if f.verb == "apply" || f.verb == "status" {
			if err := warnNoReplacedList(f.verb, targets, f.migrations, out); err != nil {
				return migrate.Config{}, err
			}
		}
		return cfg, nil
	}
	// --fetch: the artefacts arrive over the wire and never land anywhere.
	// They still go through the loader, so the content-hash check that guards
	// the on-disk path guards this one identically.
	dsns := make(map[string]string, len(specs))
	for _, sp := range specs {
		dsns[sp.Connection] = sp.DSN
	}
	heads := appliedHeads(ctx, targets, cfg.ApplierFor, func(conn string) string { return dsns[conn] })
	migs, replaced, err := fetchMigrationsReporting(ctx, lk.ProjectID, targets, heads, consoleAddrOf(f.console, opts.getenv()))
	if err != nil {
		return migrate.Config{}, err
	}
	cfg.Replaced = replaced
	fmt.Fprintf(out, "migrate: fetched %d migration(s) from the console (in memory; nothing written)\n", len(migs))
	set, err := migrate.MigrationSetFS(migs)
	if err != nil {
		return migrate.Config{}, fmt.Errorf("migrate: %w", err)
	}
	cfg.MigrationsFS = set
	return cfg, nil
}

// runFetch downloads the artefacts and writes them, applying nothing. The
// separate step an operator uses when they want to read what is about to run.
func runFetch(ctx context.Context, args []string, opts Options, out io.Writer) error {
	f, err := parseFlags("fetch", args, out)
	if err != nil {
		return err
	}
	lk, err := migrate.LoadLockView(f.lock)
	if err != nil {
		return fmt.Errorf("migrate fetch: %w", err)
	}
	targets := ownedTargets(lk.ConnTargets(), opts.Connections)
	ctx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	heads := fetchHeads(ctx, targets, opts.getenv())
	migs, replaced, err := fetchMigrationsReporting(ctx, lk.ProjectID, targets, heads, consoleAddrOf(f.console, opts.getenv()))
	if err != nil {
		return err
	}
	// The console's replaced list travels with the artefacts, so `apply
	// --migrations` refuses a replaced head exactly as `apply --fetch` does.
	// Recorded for every connection that was fetched, replaced or not.
	//
	// Written BEFORE the artefacts: a fetch interrupted between the two left
	// artefacts without the list that guards them, while a list naming a
	// migration not written yet is harmless — nothing applies what is not
	// there.
	var fetched []string
	for _, t := range targets {
		if t.TargetMigrationID != "" {
			fetched = append(fetched, t.Connection)
		}
	}
	if len(fetched) > 0 {
		if err := migrate.WriteReplaced(f.migrations, fetched, replaced); err != nil {
			return fmt.Errorf("migrate fetch: write the replaced list: %w", err)
		}
	}
	for _, m := range migs {
		if err := migrate.WriteMigration(f.migrations, m); err != nil {
			return fmt.Errorf("migrate fetch: write %s/%s: %w", m.GetConnection(), m.GetId(), err)
		}
	}
	fmt.Fprintf(out, "migrate fetch: %d migration(s) written to %s\n", len(migs), f.migrations)
	if len(heads) > 0 {
		fmt.Fprintf(out, "migrate fetch: reported the applied head of %d database(s) to the console\n", len(heads))
	}
	return nil
}

// fetchHeads reads, for `migrate fetch`, the applied head of every pinned
// connection whose DSN this environment holds, so the console's replace guard
// hears from a deployment that fetches to disk as it does from `apply
// --fetch`. A fetch on a workstation holds no DSN and reports nothing; a
// database that cannot be read is skipped, as appliedHeads always does — the
// report is best effort, and the apply that follows reads the head again.
//
// Bounded on its own, so a database that does not answer delays the fetch by
// at most headReadBudget rather than by the whole fetch timeout.
func fetchHeads(ctx context.Context, targets []migrate.ConnTarget, getenv func(string) string) []*applyfetchpb.AppliedHead {
	var specs []factory.TargetSpec
	dsns := map[string]string{}
	for _, t := range targets {
		if t.TargetMigrationID == "" {
			continue
		}
		dsn := getenv(migrate.TargetEnvVar(t.Connection))
		if dsn == "" {
			continue
		}
		specs = append(specs, factory.TargetSpec{Connection: t.Connection, DSN: dsn})
		dsns[t.Connection] = dsn
	}
	if len(specs) == 0 {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, headReadBudget)
	defer cancel()
	var held []migrate.ConnTarget
	for _, t := range targets {
		if _, ok := dsns[t.Connection]; ok {
			held = append(held, t)
		}
	}
	return appliedHeads(ctx, held, factory.FromTargets(specs), func(conn string) string { return dsns[conn] })
}

// headReadBudget bounds fetchHeads.
const headReadBudget = 30 * time.Second

// warnNoReplacedList names the pinned connections a migration directory
// carries no replaced list for (migrate.ReplacedFileName).
//
// Such a directory was fetched by a binary from before the list was written,
// or assembled by hand. It still applies — a replaced head between two chain
// migrations is refused from the ids alone — but a replaced FIRST migration
// cannot be told from an unknown past without the list, so the operator is
// told which guard is missing and how to get it back. A list that is there
// but unreadable refuses: it would otherwise read as "nothing replaced".
func warnNoReplacedList(verb string, targets []migrate.ConnTarget, dir string, out io.Writer) error {
	var pinned []string
	for _, t := range targets {
		if t.TargetMigrationID != "" {
			pinned = append(pinned, t.Connection)
		}
	}
	if len(pinned) == 0 || dir == "" {
		return nil
	}
	missing, err := migrate.UnrecordedConnections(os.DirFS(dir), pinned)
	if err != nil {
		return fmt.Errorf("migrate %s: %s: %w", verb, dir, err)
	}
	if len(missing) == 0 {
		return nil
	}
	fmt.Fprintf(out, "migrate %s: WARNING %s carries no replaced list (%s) for %s.\n"+
		"  The console's list of migrations replaced by `w17ctl migrate replace` is what refuses a database whose applied head was the FIRST migration on its connection and was then replaced; without it that database gets the replacement on top of the replaced migration.\n"+
		"  fix: re-run `migrate fetch` into this directory with this binary (it writes the list), or apply with --fetch.\n",
		verb, dir, migrate.ReplacedFileName, strings.Join(missing, ", "))
	return nil
}

// ownedTargets narrows the lock's connections to the ones this bundle serves.
// An empty owned set means "all", for a single-bundle project or a test.
func ownedTargets(all []migrate.ConnTarget, owned []string) []migrate.ConnTarget {
	if len(owned) == 0 {
		return all
	}
	want := make(map[string]struct{}, len(owned))
	for _, c := range owned {
		want[c] = struct{}{}
	}
	out := make([]migrate.ConnTarget, 0, len(owned))
	for _, t := range all {
		if _, ok := want[t.Connection]; ok {
			out = append(out, t)
		}
	}
	return out
}

// refuseSharedDSNVariable refuses a connection set in which two DIFFERENT
// connections read their DSN from the same variable.
//
// The variable name folds case and turns `-` into `_`, so `app-db` and
// `app_db` (or `App_DB`) are two connections in the lock and one variable in
// the environment. Both would then be opened against whichever database that
// variable names, and the second connection's migrations would run against
// the first one's store. Nothing downstream could notice: each applier sees
// a DSN that works.
//
// A connection listed twice under the SAME name is a different mistake,
// refused by planning with its own message.
func refuseSharedDSNVariable(verb string, targets []migrate.ConnTarget) error {
	byVar := map[string]string{}
	var clashes []string
	for _, t := range targets {
		v := migrate.TargetEnvVar(t.Connection)
		prev, seen := byVar[v]
		switch {
		case !seen:
			byVar[v] = t.Connection
		case prev != t.Connection:
			clashes = append(clashes, fmt.Sprintf("%s and %s → %s", prev, t.Connection, v))
		}
	}
	if len(clashes) == 0 {
		return nil
	}
	return fmt.Errorf(
		"%s: two connections read their DSN from the same variable: %s\n"+
			"  why: the variable name ignores case and treats `-` as `_`, so both connections would be\n"+
			"       opened against one database\n"+
			"  fix: rename one of the connections so the names differ after that folding",
		verb, strings.Join(clashes, "; "))
}

// dsnSpecs reads each pinned connection's DSN from the environment.
//
// Unpinned connections are skipped rather than demanded: a connection with no
// target has never been schema-pushed, so there is nothing to apply and
// insisting on its DSN would block a deploy on a database nobody is migrating.
func dsnSpecs(targets []migrate.ConnTarget, getenv func(string) string) ([]factory.TargetSpec, error) {
	var specs []factory.TargetSpec
	var missing []string
	for _, t := range targets {
		if t.TargetMigrationID == "" {
			continue
		}
		dsn := getenv(migrate.TargetEnvVar(t.Connection))
		if dsn == "" {
			missing = append(missing, t.Connection)
			continue
		}
		specs = append(specs, factory.TargetSpec{Connection: t.Connection, DSN: dsn})
	}
	if len(missing) > 0 {
		names := make([]string, 0, len(missing))
		for _, c := range missing {
			names = append(names, c+" → "+migrate.TargetEnvVar(c))
		}
		return nil, fmt.Errorf(
			"migrate: no DSN for connection(s): %s\n"+
				"  fix: set each variable to that connection's database URL",
			strings.Join(names, ", "),
		)
	}
	return specs, nil
}

// seedSpecs resolves the DSNs a SEEDING run can use, and differs from
// dsnSpecs in both directions because seeding is a different question.
//
//   - A connection with no pinned migration is INCLUDED. Nothing to apply is
//     why the migration path skips it, but it still has a database and a
//     fixture still belongs in it. Reusing the migration rule reported "none
//     of this bundle's connections has a DSN" on a project that had simply
//     never pushed a schema — the example this whole change exists to seed.
//   - A connection with no DSN is DROPPED rather than fatal. A bundle serving
//     a database and a KV store is handed one DSN when only the database is
//     being seeded, and demanding the other would refuse the run over a store
//     nobody was going to write to. What is fatal is having nothing left, and
//     the caller says so naming everything it looked at.
func seedSpecs(targets []migrate.ConnTarget, getenv func(string) string) (specs []factory.TargetSpec, withoutDSN []string) {
	for _, t := range targets {
		dsn := getenv(migrate.TargetEnvVar(t.Connection))
		if dsn == "" {
			withoutDSN = append(withoutDSN, t.Connection+" → "+migrate.TargetEnvVar(t.Connection))
			continue
		}
		specs = append(specs, factory.TargetSpec{Connection: t.Connection, DSN: dsn})
	}
	return specs, withoutDSN
}

// requireSomeDSN refuses a run in which NOT ONE of the bundle's connections
// has a DSN.
//
// Without it the command prints a note and exits 0, and a step that cannot
// fail looks more finished than a step nobody wrote. That is not theoretical:
// wired into a compose chain behind `condition:
// service_completed_successfully`, the dependent service starts over a
// database with no schema and no rows, and the run is green. An early
// "success" here has been taken as proof a new path worked while the database
// was still being built by an old initdb and both new steps were no-ops.
//
// SOME, not every: a project with several connections may legitimately point
// one run at one database, and failing on the others' absent DSNs would break
// that. Nothing set at all is different in kind — it is the shape of a
// variable nobody exported, and the command cannot even tell whether there
// was work to do.
//
// --allow-no-dsn opts back in to doing nothing, because "run this step only
// where it applies" is a real need; it just has to be SAID rather than
// inferred from silence.
func requireSomeDSN(cmd string, specs []factory.TargetSpec, withoutDSN []string, allow bool) error {
	if allow || len(specs) > 0 || len(withoutDSN) == 0 {
		return nil
	}
	return fmt.Errorf(
		"%s: this bundle owns %d connection(s) and NONE of them has a DSN\n"+
			"  missing: %s\n"+
			"  why: with no DSN there is nothing to connect to, so this step would do nothing and still succeed —\n"+
			"       behind `condition: service_completed_successfully` that starts the next service over an empty database\n"+
			"  fix: export the variable(s) above, or pass --allow-no-dsn to say that doing nothing is intended",
		cmd, len(withoutDSN), join(withoutDSN))
}

// join renders a connection list for a message. Lived beside the schema
// command until that command was removed with the artefact it read.
func join(names []string) string { return strings.Join(names, ", ") }

// consoleAddrOf lets --console override the environment, without giving the
// TOKEN a flag too.
//
// The asymmetry is the point: an address is routing and belongs in a command
// line, a credential is not and does not. A --token flag would put the secret
// in shell history and in every process listing on the host, which is the same
// reason DSNs are env-only.
func consoleAddrOf(flagVal string, getenv func(string) string) func(string) string {
	if flagVal == "" {
		return getenv
	}
	return func(k string) string {
		if k == envConsoleAddr {
			return flagVal
		}
		return getenv(k)
	}
}

// defaultRunTimeout is an apply or rollback run's deadline when --timeout is
// not given.
const defaultRunTimeout = 30 * time.Minute

// defaultSeedTimeout is a `fixtures apply` run's deadline when --timeout is not
// given. A seed is one transaction of upserts: minutes is generous, and a seed
// that waits longer is waiting on somebody else's lock, not working.
const defaultSeedTimeout = 10 * time.Minute

// runContext gives an apply or rollback run its deadline. A run stopped by it
// stops mid-migration: Postgres rolls the body back (a skirt resumes from its
// cursor), MySQL may stop mid-DDL — so a migration known to run long needs a
// longer --timeout, not a retry. 0 is no deadline.
//
// "Rolls the body back" assumes the server can be reached to be told. Over a
// partitioned link the client gives up and the cancel request never arrives,
// so the server runs the body it already received on until it notices the
// client is gone — for the Postgres lock session (which is the body session)
// that is its keepalive bound, about a minute on a direct connection, longer
// behind a pooler (see the postgres run lock). The lock is held until then, so
// nobody else applies meanwhile.
func runContext(ctx context.Context, d time.Duration) (context.Context, context.CancelFunc) {
	if d <= 0 {
		return context.WithCancel(ctx)
	}
	return context.WithTimeout(ctx, d)
}

// lockWaitOf maps the --lock-wait flag onto migrate's LockWait: the flag's
// 0 is "do not wait", which migrate spells as a negative wait (its 0 is
// the default).
func lockWaitOf(d time.Duration) time.Duration {
	if d <= 0 {
		return -1
	}
	return d
}

// checksFromEnv reads the deploy-wide setting for --checks:
// W17_MIGRATE_CHECKS=1 (or true) runs the checks on every apply and rollback
// of this environment without changing the command line.
func checksFromEnv(getenv func(string) string) bool {
	switch strings.ToLower(strings.TrimSpace(getenv("W17_MIGRATE_CHECKS"))) {
	case "1", "true", "yes", "on":
		return true
	}
	return false
}
