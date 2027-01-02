package migratecli

import (
	"context"
	"fmt"
	"io"

	"github.com/wandering-compiler/sdk/go/tooling/migrate"
	"github.com/wandering-compiler/sdk/go/tooling/migrate/factory"
)

// recordEnvironment records the running environment on every store of this
// bundle that carries no name yet. Every one, not the one being seeded: a
// store without fixtures of its own is as much this environment's.
//
// It never fails the seed. A store it cannot record (a role that does not own
// the ledger) is as it was before there was a record, and the seed's own check
// still knows the running environment.
func recordEnvironment(ctx context.Context, specs []factory.TargetSpec, running string, out io.Writer) {
	if running == "" {
		return
	}
	for _, sp := range specs {
		if !factory.SeedCandidate(sp.DSN) {
			continue
		}
		if err := func() error {
			ap, err := newApplierFor(specs)(sp.Connection)
			if err != nil {
				return err
			}
			defer func() { _ = ap.Close() }()
			ec, ok := ap.(migrate.EnvironmentCapable)
			if !ok {
				return nil
			}
			// Read first: marking locks the ledger, and all but the first
			// deploy have nothing to write.
			now, err := ec.Environment(ctx)
			if err != nil || now != "" {
				return err
			}
			now, err = ec.MarkEnvironment(ctx, running, "")
			if err == nil && now == running {
				fmt.Fprintf(out, "fixtures: %s recorded as environment %s's\n", sp.Connection, running)
			}
			return err
		}(); err != nil {
			fmt.Fprintf(out, "fixtures: note: %s is not recorded as environment %s's: %v\n", sp.Connection, running, err)
		}
	}
}

// checkTargetEnvironment refuses a group the database itself may not take.
func checkTargetEnvironment(ctx context.Context, store any, conn, group, running string, out io.Writer) error {
	ec, ok := store.(migrate.EnvironmentCapable)
	if !ok {
		return nil
	}
	recorded, err := ec.Environment(ctx)
	if err != nil {
		return fmt.Errorf("fixtures: which environment %s belongs to: %w", conn, err)
	}
	if err := migrate.CheckFixtureGroup(group, recorded, running); err != nil {
		return fmt.Errorf("%w\n  connection: %s", err, conn)
	}
	if recorded != "" && running != "" && recorded != running {
		fmt.Fprintf(out, "fixtures: note: %s is recorded as environment %s's and this process runs as %s: check the DSN, or run `fixtures adopt --from %s` if the database was copied on purpose\n",
			conn, recorded, running, recorded)
	}
	return nil
}

// runAdopt implements `<binary> fixtures adopt --from <environment>`.
func runAdopt(ctx context.Context, args []string, opts Options, out io.Writer) error {
	f, err := parseFlags("fixtures adopt", args, out)
	if err != nil {
		return err
	}
	running := migrate.DeployedEnvironment(opts.getenv())
	if running == "" {
		return fmt.Errorf("fixtures adopt: %s names no deployed environment\n"+
			"  why: a database is adopted by the environment it now serves, which is the one this command runs in\n"+
			"  fix: run it in that environment's container", migrate.EnvVarEnvironment)
	}
	if f.from == "" {
		return fmt.Errorf("fixtures adopt: --from is required: the environment the database is recorded as today")
	}
	ctx, cancel := runContext(ctx, f.timeout)
	defer cancel()
	lk, err := migrate.LoadLockView(f.lock)
	if err != nil {
		return fmt.Errorf("fixtures adopt: %w", err)
	}
	targets := ownedTargets(lk.ConnTargets(), opts.Connections)
	if err := refuseSharedDSNVariable("fixtures adopt", targets); err != nil {
		return err
	}
	specs, withoutDSN := seedSpecs(targets, opts.getenv())
	if err := requireSomeDSN("fixtures adopt", specs, withoutDSN, false); err != nil {
		return err
	}
	adopted := 0
	for _, sp := range specs {
		if (f.connection != "" && sp.Connection != f.connection) || !factory.SeedCandidate(sp.DSN) {
			continue
		}
		done, err := adopt(ctx, specs, sp.Connection, running, f.from, out)
		if err != nil {
			return fmt.Errorf("fixtures adopt: %s: %w", sp.Connection, err)
		}
		if done {
			adopted++
		}
	}
	if adopted == 0 {
		return fmt.Errorf("fixtures adopt: no store to adopt (this bundle's, with a DSN: %s): only PostgreSQL takes fixtures", connectionNames(specs))
	}
	return nil
}

// adopt records one store as running's. false: the store holds no record.
func adopt(ctx context.Context, specs []factory.TargetSpec, conn, running, from string, out io.Writer) (bool, error) {
	ap, err := newApplierFor(specs)(conn)
	if err != nil {
		return false, err
	}
	defer func() { _ = ap.Close() }()
	ec, ok := ap.(migrate.EnvironmentCapable)
	if !ok {
		return false, nil
	}
	now, err := ec.Environment(ctx)
	if err != nil {
		return false, err
	}
	if now == running {
		fmt.Fprintf(out, "fixtures adopt: %s is environment %s's already\n", conn, running)
		return true, nil
	}
	if now == from {
		if now, err = ec.MarkEnvironment(ctx, running, from); err != nil {
			return false, err
		}
		if now == running {
			fmt.Fprintf(out, "fixtures adopt: %s was environment %s's and is %s's now\n", conn, from, running)
			return true, nil
		}
	}
	if now == "" {
		return false, fmt.Errorf("no environment is recorded on it, so there is nothing to adopt: the next deploy's seed records %s", running)
	}
	return false, fmt.Errorf("it is recorded as environment %s's, not %s's", now, from)
}
