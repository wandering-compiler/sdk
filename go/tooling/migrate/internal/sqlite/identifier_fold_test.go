package sqlite

import (
	"context"
	"path/filepath"
	"strings"
	"testing"

	applyfetchpb "github.com/wandering-compiler/sdk/go/pb/applyfetch"
)

// foldBody is a migration body as the migrator renders the identifier fold of
// users.username (unique) on SQLite: the directive and its guard inside the
// body's transaction, then the ledger write the fold must not outlive.
const foldBody = "BEGIN;\n" +
	"-- users.username becomes an identifier\n" +
	`-- w17:identifier-fold {"v":1,"table":"users","column":"username","select":"SELECT \"id\", \"username\" FROM \"users\"","update":"UPDATE \"users\" SET \"username\" = ? WHERE \"id\" = ?","key":1,"scopes":[[]],"max_len":16}` + "\n" +
	"SELECT w17_identifier_fold_needs_the_w17_migration_applier();\n" +
	"CREATE TABLE marker (x INTEGER);\n" +
	"COMMIT;\n"

func foldApplier(t *testing.T, rows ...string) *Applier {
	t.Helper()
	ctx := context.Background()
	a, err := New(ctx, "sqlite://"+filepath.Join(t.TempDir(), "fold.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = a.Close() })
	if _, err := a.db.ExecContext(ctx, `CREATE TABLE users (id INTEGER PRIMARY KEY, username VARCHAR(16) UNIQUE)`); err != nil {
		t.Fatal(err)
	}
	for i, u := range rows {
		if _, err := a.db.ExecContext(ctx, `INSERT INTO users (id, username) VALUES (?, ?)`, i+1, u); err != nil {
			t.Fatal(err)
		}
	}
	return a
}

func usernames(t *testing.T, a *Applier) []string {
	t.Helper()
	rows, err := a.db.QueryContext(context.Background(), `SELECT username FROM users ORDER BY id`)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	var out []string
	for rows.Next() {
		var s string
		if err := rows.Scan(&s); err != nil {
			t.Fatal(err)
		}
		out = append(out, s)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

// The fold rewrites every stored spelling to its canonical form, inside the
// body's transaction, and the rest of the body runs after it.
func TestApply_IdentifierFoldRewritesTheStoredValues(t *testing.T) {
	a := foldApplier(t, "Alice", "ｂob", "carol")
	if err := a.Apply(context.Background(), &applyfetchpb.Migration{Id: "m1", UpSql: foldBody}); err != nil {
		t.Fatalf("apply: %v", err)
	}
	if got := strings.Join(usernames(t, a), ","); got != "alice,bob,carol" {
		t.Errorf("usernames = %s, want alice,bob,carol", got)
	}
	if countTables(t, a, "marker") != 1 {
		t.Error("the statements after the fold did not run")
	}
}

// Two rows folding to one value would merge two identities: refused, and the
// body's transaction leaves nothing — no value folded, no later statement.
func TestApply_IdentifierFoldRefusesACollisionAndChangesNothing(t *testing.T) {
	a := foldApplier(t, "Alice", "ALICE", "Bob")
	err := a.Apply(context.Background(), &applyfetchpb.Migration{Id: "m1", UpSql: foldBody})
	if err == nil || !strings.Contains(err.Error(), "(1) and (2)") || !strings.Contains(err.Error(), "nothing was changed") {
		t.Fatalf("err = %v, want the collision refusal naming rows 1 and 2", err)
	}
	if strings.Contains(err.Error(), "Alice") || strings.Contains(err.Error(), "alice") {
		t.Errorf("the refusal carries the values (the deploy log must not): %v", err)
	}
	if got := strings.Join(usernames(t, a), ","); got != "Alice,ALICE,Bob" {
		t.Errorf("usernames = %s: the refused fold changed rows", got)
	}
	if countTables(t, a, "marker") != 0 {
		t.Error("the body went on after the refusal")
	}
	// The applier carries on: the next body runs on a clean session.
	if err := a.Apply(context.Background(), &applyfetchpb.Migration{Id: "m2", UpSql: "BEGIN;\nCREATE TABLE after (x INTEGER);\nCOMMIT;\n"}); err != nil {
		t.Fatalf("the next migration after a refused fold: %v", err)
	}
}

// A runtime that predates the directive sees a comment and the guard — and the
// guard fails the migration rather than letting it apply without the fold.
func TestApply_TheGuardFailsWithoutTheApplier(t *testing.T) {
	a := foldApplier(t, "Alice")
	if _, err := a.db.ExecContext(context.Background(), foldBody); err == nil {
		t.Fatal("the body ran without the applier's fold: the guard did not fail")
	}
}
