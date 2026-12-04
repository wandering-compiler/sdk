package migrate

import (
	"context"
	"strings"
	"testing"

	applyfetchpb "github.com/wandering-compiler/sdk/go/pb/applyfetch"
)

// headRewindingFake: the plan sees ts-1 applied; by the time the run lock is
// held another run has rolled it back. It is a Postgres applier, and it
// records every script it is sent — schema prep included.
type headRewindingFake struct {
	covFake
	locked  bool
	scripts []string
}

func (f *headRewindingFake) IsPostgres() bool { return true }

func (f *headRewindingFake) AppliedHead(context.Context) (string, error) {
	if f.locked {
		return "", nil
	}
	return "ts-1", nil
}

func (f *headRewindingFake) AcquireRunLock(context.Context) (RunLock, error) {
	f.locked = true
	return noopHeld{}, nil
}

func (f *headRewindingFake) Apply(ctx context.Context, m *applyfetchpb.Migration) error {
	f.scripts = append(f.scripts, m.GetUpSql())
	return f.covFake.Apply(ctx, m)
}

// A run refused because the head moved backward while it queued for the lock
// says "nothing the plan decided still describes the database" — and must
// have written nothing, the namespaces its migrations live in included.
// Schema prep ran before the head was read under the lock, so the refused
// run left an empty schema behind.
func TestRun_ARunRefusedForABackwardHeadCreatesNoSchema(t *testing.T) {
	m1 := minted(&applyfetchpb.Migration{Id: "ts-1", Connection: "main", UpSql: "CREATE TABLE a (id BIGINT);", DownSql: "-- down"})
	m2 := minted(&applyfetchpb.Migration{Id: "ts-2", Connection: "main", UpSql: `CREATE TABLE "billing"."b" (id BIGINT);`, DownSql: "-- down",
		PrevContentSha256: m1.GetContentSha256(), ManifestJson: `{"required_schemas":["billing"]}`})
	m2 = minted(m2)
	dir := seedMigs(t, m1, m2)
	fake := &headRewindingFake{}
	err := Run(context.Background(), Config{
		Targets: tgts(tgt("main", m2.GetId(), m2.GetContentSha256())), MigrationsDir: dir,
		ApplierFor: func(string) (Applier, error) { return fake, nil },
	})
	if err == nil || !strings.Contains(err.Error(), "rolled back while this one waited") {
		t.Fatalf("Run = %v, want the backward-head refusal", err)
	}
	for _, s := range fake.scripts {
		if strings.Contains(s, "CREATE SCHEMA") {
			t.Fatalf("a run refused for a backward head created a schema first:\n%s", s)
		}
	}
	if len(fake.scripts) != 0 {
		t.Errorf("a refused run sent %d script(s): %q", len(fake.scripts), fake.scripts)
	}
}

// The neighbour: the head the plan saw is still there under the lock, and the
// namespace is created before the migration that needs it.
func TestRun_AnUnmovedHeadStillPreparesItsSchema(t *testing.T) {
	m1 := minted(&applyfetchpb.Migration{Id: "ts-1", Connection: "main", UpSql: "CREATE TABLE a (id BIGINT);", DownSql: "-- down"})
	m2 := minted(&applyfetchpb.Migration{Id: "ts-2", Connection: "main", UpSql: `CREATE TABLE "billing"."b" (id BIGINT);`, DownSql: "-- down",
		PrevContentSha256: m1.GetContentSha256(), ManifestJson: `{"required_schemas":["billing"]}`})
	m2 = minted(m2)
	dir := seedMigs(t, m1, m2)
	fake := &steadyPGFake{headRewindingFake{}}
	if err := Run(context.Background(), Config{
		Targets: tgts(tgt("main", m2.GetId(), m2.GetContentSha256())), MigrationsDir: dir,
		ApplierFor: func(string) (Applier, error) { return fake, nil },
	}); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if len(fake.scripts) < 2 || !strings.Contains(fake.scripts[0], `CREATE SCHEMA "billing"`) || !strings.Contains(fake.scripts[len(fake.scripts)-1], `"billing"."b"`) {
		t.Fatalf("scripts = %q, want the schema prep then the migration", fake.scripts)
	}
}

type steadyPGFake struct{ headRewindingFake }

func (f *steadyPGFake) AppliedHead(context.Context) (string, error) { return "ts-1", nil }

func (f *steadyPGFake) AcquireRunLock(context.Context) (RunLock, error) { return noopHeld{}, nil }
