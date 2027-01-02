package migrate

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strings"
)

// Which environment a database belongs to, and which fixtures it may take.
//
// A group of fixtures is a directory name, and nothing in a rendered seed says
// where its rows belong: staging's OAuth client has the right schema and the
// right statements for production's database too. So a database carries the
// name of its environment, recorded by the first deploy that seeds it, and a
// seed of another environment's group is refused.
//
// The name lives in the COMMENT of the migration ledger. A table of its own
// would be schema drift to every release that does not know it: a rollback to
// one, and its drift gate refuses the next migration. The ledger is outside
// every fingerprint, and its comment travels in a dump, so a copy of a
// production database still says it is production's.

// EnvVarEnvironment is the variable a deployed container's environment name
// arrives in.
const EnvVarEnvironment = "W17_ENV"

// EnvironmentCapable is a store that remembers which environment it belongs to.
type EnvironmentCapable interface {
	// Environment is the recorded name; "" when none is.
	Environment(ctx context.Context) (string, error)
	// MarkEnvironment records env when the store's recorded name is still
	// `from` ("" = none recorded), and returns the name recorded afterwards.
	// ErrEnvironmentNotRecordable when the store cannot hold one.
	MarkEnvironment(ctx context.Context, env, from string) (string, error)
}

// ErrEnvironmentNotRecordable: the store has no ledger yet, or the role may
// not write its comment.
var ErrEnvironmentNotRecordable = errors.New("the environment's name cannot be recorded")

// devGroup is the fixture group of the local stack.
const devGroup = "dev"

// envGroupPrefix starts the groups that belong to one environment.
const envGroupPrefix = "env/"

var environmentNameRe = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`)

// DeployedEnvironment is the deployed environment W17_ENV names, "" for the
// development stack (unset, `dev`, `local`) and for a value that is no name.
func DeployedEnvironment(getenv func(string) string) string {
	v := strings.TrimSpace(getenv(EnvVarEnvironment))
	if v == "dev" || v == "local" || !environmentNameRe.MatchString(v) {
		return ""
	}
	return v
}

// GroupEnvironment is the environment a fixture group belongs to: `prod` for
// env/prod and everything below it, "" for a group of no single environment.
func GroupEnvironment(group string) string {
	rest, ok := strings.CutPrefix(group, envGroupPrefix)
	if !ok {
		return ""
	}
	env, _, _ := strings.Cut(rest, "/")
	return env
}

// CheckFixtureGroup refuses a fixture group that does not belong in the
// database: another environment's, or the local stack's `dev`. recorded is the
// name the database carries, running the one the process was deployed with
// (DeployedEnvironment); "" is unknown, and with both unknown every group
// passes, as on a local stack.
func CheckFixtureGroup(group, recorded, running string) error {
	for _, known := range []struct{ env, says string }{
		{recorded, "the database is recorded as environment " + recorded + "'s"},
		{running, "this process runs as environment " + running + " (" + EnvVarEnvironment + ")"},
	} {
		if known.env == "" {
			continue
		}
		if group == devGroup || strings.HasPrefix(group, devGroup+"/") {
			return fmt.Errorf("fixtures: group %s is the local stack's, and a deployed environment never takes it\n"+
				"  why: %s\n"+
				"  fix: rows every environment needs go in the default group, rows of this one in %s%s",
				group, known.says, envGroupPrefix, known.env)
		}
		if of := GroupEnvironment(group); of != "" && of != known.env {
			msg := fmt.Sprintf("fixtures: group %s holds the rows of environment %s alone\n  why: %s", group, of, known.says)
			if running == of {
				msg += fmt.Sprintf("\n  fix: check the DSN; when this database was copied from %s on purpose and is %s's now, run `fixtures adopt --from %s` once",
					recorded, of, recorded)
			} else {
				msg += fmt.Sprintf("\n  fix: seed it where it belongs, or use --group %s%s", envGroupPrefix, known.env)
			}
			return errors.New(msg)
		}
	}
	return nil
}

// environmentMark starts the line of the ledger's comment that holds the name.
const environmentMark = "w17:environment="

// EnvironmentOfComment reads the recorded name out of the ledger's comment.
func EnvironmentOfComment(comment string) string {
	for _, line := range strings.Split(comment, "\n") {
		if v, ok := strings.CutPrefix(strings.TrimSpace(line), environmentMark); ok && environmentNameRe.MatchString(v) {
			return v
		}
	}
	return ""
}

// CommentWithEnvironment is the ledger's comment with env recorded in it.
// Lines somebody else wrote there stay.
func CommentWithEnvironment(comment, env string) (string, error) {
	if !environmentNameRe.MatchString(env) {
		return "", fmt.Errorf("%q is not an environment name", env)
	}
	var keep []string
	for _, line := range strings.Split(comment, "\n") {
		if line != "" && !strings.HasPrefix(strings.TrimSpace(line), environmentMark) {
			keep = append(keep, line)
		}
	}
	return strings.Join(append(keep, environmentMark+env), "\n"), nil
}

// LedgerCommentSQL reads the ledger's comment on PostgreSQL: one row, NULL
// when there is no ledger or no comment.
const LedgerCommentSQL = `SELECT obj_description(to_regclass('w17_migrations')::oid, 'pg_class')`
