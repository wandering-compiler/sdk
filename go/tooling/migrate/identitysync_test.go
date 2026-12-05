package migrate_test

import (
	"context"
	"testing"

	"github.com/wandering-compiler/sdk/go/tooling/migrate"
)

// renderedSync is the identity sync as the renderer writes it into a seed,
// for a given quoted column and table.
func renderedSync(col, table string) string {
	return "SELECT setval(\n\t\t\tseq,\n\t\t\tGREATEST((SELECT COALESCE(MAX(" + col + "), 0) FROM " + table + "), 1),\n\t\t\t(SELECT COUNT(*) > 0 FROM " + table + ")\n\t\t) FROM pg_get_serial_sequence($1, $2) AS seq WHERE seq IS NOT NULL"
}

func TestSeedStatementSQL_GuardsTheRenderedIdentitySync(t *testing.T) {
	for _, tc := range []struct{ name, col, table string }{
		{"bare table", `"id"`, `"people"`},
		{"schema-qualified table", `"id"`, `"billing"."accounts"`},
		{"identifiers with a quote and a dot", `"we""ird"`, `"my.schema"."ta""ble"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := migrate.SeedStatementSQL(renderedSync(tc.col, tc.table))
			if want := migrate.GuardedIdentitySyncSQL(tc.col, tc.table); got != want {
				t.Fatalf("rendered identity sync not replaced by the guarded one:\n got %q\nwant %q", got, want)
			}
		})
	}
}

// Everything else a seed carries runs as rendered, byte for byte.
func TestSeedStatementSQL_LeavesEveryOtherStatementAlone(t *testing.T) {
	for _, sql := range []string{
		`INSERT INTO "people" ("id", "name") VALUES ($1, $2) ON CONFLICT ("id") DO UPDATE SET "name" = EXCLUDED."name"`,
		`DELETE FROM "people" WHERE "org" IN ($1) AND "id" NOT IN ($2)`,
		`SELECT setval('people_id_seq', 10)`,
		// Two different tables in one statement is not what the renderer writes.
		"SELECT setval(\n\t\t\tseq,\n\t\t\tGREATEST((SELECT COALESCE(MAX(\"id\"), 0) FROM \"a\"), 1),\n\t\t\t(SELECT COUNT(*) > 0 FROM \"b\")\n\t\t) FROM pg_get_serial_sequence($1, $2) AS seq WHERE seq IS NOT NULL",
		// Trailing text after the statement.
		renderedSync(`"id"`, `"people"`) + "; DROP TABLE people",
		// The guarded form itself is not rewritten again.
		migrate.GuardedIdentitySyncSQL(`"id"`, `"people"`),
	} {
		if got := migrate.SeedStatementSQL(sql); got != sql {
			t.Errorf("statement changed:\n  in  %q\n  out %q", sql, got)
		}
	}
}

type recordingTx struct{ sqls []string }

func (r *recordingTx) Exec(_ context.Context, sql string, _ ...any) error {
	r.sqls = append(r.sqls, sql)
	return nil
}

// ExecSeedFiles is what every applier runs a seed through, so the guard is
// asserted there, on both its single-fixture and multi-fixture paths.
func TestExecSeedFiles_RunsTheRenderedIdentitySyncGuarded(t *testing.T) {
	upsert := `INSERT INTO "people" ("id") VALUES ($1) ON CONFLICT ("id") DO NOTHING`
	sync := renderedSync(`"id"`, `"people"`)
	guarded := migrate.GuardedIdentitySyncSQL(`"id"`, `"people"`)
	for _, files := range [][]string{{"app/a", "app/a"}, {"app/a", "app/b"}} {
		tx := &recordingTx{}
		stmts := []migrate.SeedStmt{
			{SQL: upsert, Args: []any{1}, File: files[0]},
			{SQL: sync, Args: []any{`"people"`, "id"}, File: files[1]},
		}
		if err := migrate.ExecSeedFiles(context.Background(), tx, stmts, nil); err != nil {
			t.Fatal(err)
		}
		var sawUpsert, sawGuarded bool
		for _, s := range tx.sqls {
			switch s {
			case upsert:
				sawUpsert = true
			case guarded:
				sawGuarded = true
			case sync:
				t.Errorf("files %v: the unguarded identity sync was executed", files)
			}
		}
		if !sawUpsert || !sawGuarded {
			t.Errorf("files %v: executed %q, want the upsert and the guarded sync", files, tx.sqls)
		}
	}
}
