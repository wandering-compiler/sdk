package migratecli

import (
	"context"
	"strings"
	"testing"

	applyfetchpb "github.com/wandering-compiler/sdk/go/pb/applyfetch"
	"github.com/wandering-compiler/sdk/go/tooling/migrate"
)

// markedSeeder is a store that remembers its environment.
type markedSeeder struct {
	recordingSeeder
	env     string
	markErr error
}

func (m *markedSeeder) Environment(context.Context) (string, error) { return m.env, nil }
func (m *markedSeeder) MarkEnvironment(_ context.Context, env, from string) (string, error) {
	if m.markErr != nil {
		return "", m.markErr
	}
	if m.env == from {
		m.env = env
	}
	return m.env, nil
}

// runMarked runs `fixtures <args>` against store as W17_ENV=running, over a
// render holding one fixture in each group.
func runMarked(t *testing.T, store *markedSeeder, running string, args ...string) (string, error) {
	t.Helper()
	withSeeder(t, store)
	lock := writeLock(t, migrate.LockConnection{Name: "app-postgres", TargetMigrationID: "ts-1"})
	all := append(append([]string{}, args...), "--lock", lock)
	if args[0] == "apply" {
		var seeds []migrate.FixtureSeed
		for _, n := range []string{"roles", "env/prod/clients", "env/staging/clients", "dev/users", "demo/users"} {
			seeds = append(seeds, migrate.FixtureSeed{Domain: "app", Name: n, Statements: []*applyfetchpb.SeedStmt{seedStmt("INSERT " + n)}})
		}
		all = append(all, "--fixtures", seedDir(t, seeds...))
	}
	var out strings.Builder
	err := runFixtures(context.Background(), all,
		Options{Getenv: envMap{"W17_TARGET_APP_POSTGRES": "postgres://x/y", "W17_ENV": running}.get, Out: &out}, &out)
	return out.String(), err
}

func TestFixturesApply_TheDatabaseTakesItsOwnEnvironmentsGroupOnly(t *testing.T) {
	for _, c := range []struct {
		name, recorded, running, group string
		refused                        string // "" = seeded
	}{
		{"own group", "prod", "prod", "env/prod", ""},
		{"default group", "prod", "prod", "", ""},
		{"a group of the project's", "prod", "prod", "demo", ""},
		{"another environment's, by hand", "prod", "", "env/staging", "recorded as environment prod's"},
		{"another environment's, in the container", "", "prod", "env/staging", "runs as environment prod"},
		{"staging's container on production's database", "prod", "staging", "env/staging", "check the DSN"},
		{"the local stack's, by hand", "prod", "", "dev", "local stack's"},
		{"the local stack's, in the container", "", "prod", "dev", "local stack's"},
		{"the local stack's container on production's database", "prod", "dev", "dev", "local stack's"},
		{"a local stack", "", "dev", "dev", ""},
		{"a local stack, an environment's group", "", "", "env/prod", ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			store := &markedSeeder{env: c.recorded}
			out, err := runMarked(t, store, c.running, "apply", "--group", c.group)
			if c.refused == "" {
				if err != nil || len(store.calls) != 1 {
					t.Fatalf("seeded %d time(s), err %v\n%s", len(store.calls), err, out)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), c.refused) {
				t.Fatalf("err = %v, want a refusal saying %q", err, c.refused)
			}
			if len(store.calls) != 0 {
				t.Fatal("refused, and the rows were written")
			}
		})
	}
}

func TestFixturesApply_TheFirstSeedRecordsTheEnvironment(t *testing.T) {
	store := &markedSeeder{}
	if out, err := runMarked(t, store, "prod", "apply"); err != nil || !strings.Contains(out, "recorded as environment prod's") {
		t.Fatalf("err %v\n%s", err, out)
	}
	if store.env != "prod" {
		t.Fatalf("recorded %q", store.env)
	}
	// Another environment's default group goes in, with a word, and never
	// rewrites the record.
	out, err := runMarked(t, store, "staging", "apply")
	if err != nil || store.env != "prod" || !strings.Contains(out, "fixtures adopt --from prod") {
		t.Fatalf("err %v, recorded %q\n%s", err, store.env, out)
	}
	// A render without rows for the run still records it.
	store = &markedSeeder{}
	if _, err := runMarked(t, store, "prod", "apply", "--domain", "other"); err != nil || store.env != "prod" {
		t.Fatalf("nothing to seed: err %v, recorded %q", err, store.env)
	}
	// Neither a local stack nor a dry run records anything.
	for _, c := range [][]string{{"dev", "apply"}, {"", "apply"}, {"prod", "apply", "--dry-run"}} {
		store = &markedSeeder{}
		if _, err := runMarked(t, store, c[0], c[1:]...); err != nil || store.env != "" {
			t.Errorf("%v: err %v, recorded %q", c, err, store.env)
		}
	}
}

// A role that may not write the record still seeds its own environment.
func TestFixturesApply_AStoreThatCannotBeRecordedIsSeeded(t *testing.T) {
	store := &markedSeeder{markErr: migrate.ErrEnvironmentNotRecordable}
	out, err := runMarked(t, store, "prod", "apply", "--group", "env/prod")
	if err != nil || len(store.calls) != 1 || !strings.Contains(out, "is not recorded as environment prod's") {
		t.Fatalf("err %v, %d call(s)\n%s", err, len(store.calls), out)
	}
}

func TestFixturesAdopt(t *testing.T) {
	for _, c := range []struct {
		name, recorded, running string
		args                    []string
		want                    string // recorded afterwards
		refused                 string
	}{
		{"a copy of production", "prod", "staging", []string{"--from", "prod"}, "staging", ""},
		{"again", "staging", "staging", []string{"--from", "prod"}, "staging", ""},
		{"not that one's", "prod", "staging", []string{"--from", "test"}, "prod", "recorded as environment prod's, not test's"},
		{"never recorded", "", "staging", []string{"--from", "prod"}, "", "nothing to adopt"},
		{"outside a deployed environment", "prod", "", []string{"--from", "prod"}, "prod", "names no deployed environment"},
		{"without --from", "prod", "staging", nil, "prod", "--from is required"},
		{"another connection", "prod", "staging", []string{"--from", "prod", "--connection", "x"}, "prod", "no store to adopt"},
	} {
		t.Run(c.name, func(t *testing.T) {
			store := &markedSeeder{env: c.recorded}
			out, err := runMarked(t, store, c.running, append([]string{"adopt"}, c.args...)...)
			if (c.refused == "") != (err == nil) || (err != nil && !strings.Contains(err.Error(), c.refused)) {
				t.Fatalf("err = %v, want %q\n%s", err, c.refused, out)
			}
			if store.env != c.want {
				t.Fatalf("recorded %q, want %q", store.env, c.want)
			}
		})
	}
}
