package migratecli

import (
	"context"
	"strings"
	"testing"
	"time"

	applyfetchpb "github.com/wandering-compiler/sdk/go/pb/applyfetch"
	"github.com/wandering-compiler/sdk/go/tooling/migrate"
)

// deadlineSeeder records the deadline of the context a seed was handed.
type deadlineSeeder struct {
	recordingSeeder
	deadline time.Time
	has      bool
}

func (d *deadlineSeeder) ExecSeed(ctx context.Context, stmts []migrate.SeedStmt) error {
	d.deadline, d.has = ctx.Deadline()
	return d.recordingSeeder.ExecSeed(ctx, stmts)
}

func runFixturesWithDeadline(t *testing.T, extra ...string) (*deadlineSeeder, error) {
	t.Helper()
	return runFixturesWithDeadlineEnv(t, nil, extra...)
}

func runFixturesWithDeadlineEnv(t *testing.T, env envMap, extra ...string) (*deadlineSeeder, error) {
	t.Helper()
	rec := &deadlineSeeder{}
	withSeeder(t, rec)
	dir := seedDir(t, migrate.FixtureSeed{Domain: "app", Name: "base",
		Statements: []*applyfetchpb.SeedStmt{seedStmt("INSERT INTO base")}})
	lock := writeLock(t, migrate.LockConnection{Name: "app-postgres", TargetMigrationID: "ts-1"})
	var out strings.Builder
	args := append([]string{"apply", "--lock", lock, "--fixtures", dir}, extra...)
	all := envMap{"W17_TARGET_APP_POSTGRES": "postgres://x/y"}
	for k, v := range env {
		all[k] = v
	}
	err := runFixtures(context.Background(), args, Options{Getenv: all.get, Out: &out}, &out)
	return rec, err
}

// A seed runs as a deploy step (the swarm deploy script, the Azure seed job,
// the compose one-shot seed) that the next service waits on. Without a
// deadline a seed blocked behind an application transaction that never ends
// held that step — and everything after it — forever.
func TestFixturesApply_RunDeadlineIsTheOperators(t *testing.T) {
	rec, err := runFixturesWithDeadline(t, "--timeout", "90s")
	if err != nil {
		t.Fatalf("runFixtures --timeout 90s: %v", err)
	}
	if !rec.has {
		t.Fatal("the seed ran on a context with no deadline")
	}
	if left := time.Until(rec.deadline); left > 90*time.Second || left < 80*time.Second {
		t.Errorf("seed deadline is %v away, want the operator's 90s", left)
	}
}

// Without --timeout a seed still has a deadline of its own.
func TestFixturesApply_HasADefaultDeadline(t *testing.T) {
	rec, err := runFixturesWithDeadline(t)
	if err != nil {
		t.Fatalf("runFixtures: %v", err)
	}
	if !rec.has {
		t.Fatal("the seed ran on a context with no deadline")
	}
	if left := time.Until(rec.deadline); left > defaultSeedTimeout || left < defaultSeedTimeout-10*time.Second {
		t.Errorf("seed deadline is %v away, want the default %v", left, defaultSeedTimeout)
	}
}

// --timeout 0 is the operator saying "no deadline", as on apply.
func TestFixturesApply_TimeoutZeroIsNoDeadline(t *testing.T) {
	rec, err := runFixturesWithDeadline(t, "--timeout", "0")
	if err != nil {
		t.Fatalf("runFixtures --timeout 0: %v", err)
	}
	if rec.has {
		t.Errorf("--timeout 0 still set a deadline (%v)", time.Until(rec.deadline))
	}
}

// The deploy steps run `<binary> fixtures apply` with no --timeout, and the
// generated scripts are not the operator's to edit: W17_SEED_TIMEOUT in the
// step's environment is how a seed that legitimately runs longer than the
// default gets its time.
func TestFixturesApply_DeadlineFromTheEnvironment(t *testing.T) {
	rec, err := runFixturesWithDeadlineEnv(t, envMap{"W17_SEED_TIMEOUT": "45m"})
	if err != nil {
		t.Fatalf("runFixtures W17_SEED_TIMEOUT=45m: %v", err)
	}
	if !rec.has {
		t.Fatal("the seed ran on a context with no deadline")
	}
	if left := time.Until(rec.deadline); left > 45*time.Minute || left < 45*time.Minute-10*time.Second {
		t.Errorf("seed deadline is %v away, want W17_SEED_TIMEOUT's 45m", left)
	}
}

// The flag is the more specific statement: it wins over the variable.
func TestFixturesApply_TimeoutFlagBeatsTheEnvironment(t *testing.T) {
	rec, err := runFixturesWithDeadlineEnv(t, envMap{"W17_SEED_TIMEOUT": "45m"}, "--timeout", "90s")
	if err != nil {
		t.Fatalf("runFixtures: %v", err)
	}
	if left := time.Until(rec.deadline); !rec.has || left > 90*time.Second || left < 80*time.Second {
		t.Errorf("seed deadline is %v away (set=%v), want the flag's 90s", left, rec.has)
	}
}

// W17_SEED_TIMEOUT=0 is "no deadline", as --timeout 0 is.
func TestFixturesApply_EnvironmentZeroIsNoDeadline(t *testing.T) {
	rec, err := runFixturesWithDeadlineEnv(t, envMap{"W17_SEED_TIMEOUT": "0"})
	if err != nil {
		t.Fatalf("runFixtures W17_SEED_TIMEOUT=0: %v", err)
	}
	if rec.has {
		t.Errorf("W17_SEED_TIMEOUT=0 still set a deadline (%v)", time.Until(rec.deadline))
	}
}

// A value that is not a duration is refused before anything is seeded,
// naming the variable — never silently replaced by the default.
func TestFixturesApply_UnparsableEnvironmentTimeoutIsRefused(t *testing.T) {
	rec, err := runFixturesWithDeadlineEnv(t, envMap{"W17_SEED_TIMEOUT": "ten minutes"})
	if err == nil || !strings.Contains(err.Error(), "W17_SEED_TIMEOUT") {
		t.Fatalf("runFixtures W17_SEED_TIMEOUT=\"ten minutes\" = %v, want a refusal naming the variable", err)
	}
	if len(rec.calls) != 0 {
		t.Errorf("seeded %d times before refusing the variable", len(rec.calls))
	}
}
