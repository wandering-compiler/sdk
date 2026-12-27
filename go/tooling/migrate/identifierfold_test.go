package migrate

import (
	"context"
	"database/sql"
	"strings"
	"testing"
)

// fakeBody records what ExecBody runs and answers the fold's query.
type fakeBody struct {
	scripts []string
	execs   [][]any
	rows    [][]sql.NullString
	missing string // a key no row answers to
}

func (f *fakeBody) ExecScript(_ context.Context, q string) error {
	f.scripts = append(f.scripts, q)
	return nil
}

func (f *fakeBody) Exec(_ context.Context, _ string, args ...any) (int64, error) {
	f.execs = append(f.execs, args)
	if f.missing != "" && args[1] == f.missing {
		return 0, nil
	}
	return 1, nil
}

func (f *fakeBody) QueryText(context.Context, string) ([][]sql.NullString, error) {
	return f.rows, nil
}

func ns(s string) sql.NullString { return sql.NullString{String: s, Valid: true} }

var null = sql.NullString{}

const directive = `-- w17:identifier-fold {"v":1,"table":"members","column":"handle","select":"SELECT id, org, handle FROM members","update":"UPDATE members SET handle = ? WHERE id = ?","key":1,"scopes":[[1]],"max_len":8}`

func body(d string) string {
	return "BEGIN;\n" + d + "\nSELECT w17_identifier_fold_needs_the_w17_migration_applier();\nCOMMIT;\n"
}

// A body without a directive is one script, exactly as before.
func TestExecBody_APlainBodyIsOneScript(t *testing.T) {
	f := &fakeBody{}
	if err := ExecBody(context.Background(), f, "BEGIN;\nSELECT 1;\nCOMMIT;\n"); err != nil {
		t.Fatal(err)
	}
	if len(f.scripts) != 1 {
		t.Errorf("scripts = %q", f.scripts)
	}
}

// The directive and its guard are replaced by the fold; the guard never
// reaches the database, the SQL around it does, in order.
func TestExecBody_RunsTheFoldInPlaceOfTheDirective(t *testing.T) {
	f := &fakeBody{rows: [][]sql.NullString{
		{ns("1"), ns("acme"), ns("Alice")},
		{ns("2"), ns("acme"), ns("bob")},
		{ns("3"), ns("other"), ns("ALICE")}, // another org: no collision
		{ns("4"), null, ns("alice")},        // NULL in the key: never collides
		{ns("5"), ns("acme"), null},         // NULL value: left alone
	}}
	if err := ExecBody(context.Background(), f, body(directive)); err != nil {
		t.Fatal(err)
	}
	if len(f.scripts) != 2 || !strings.HasPrefix(f.scripts[0], "BEGIN;") || !strings.Contains(f.scripts[1], "COMMIT;") {
		t.Fatalf("scripts = %q", f.scripts)
	}
	for _, s := range f.scripts {
		if strings.Contains(s, "w17_identifier_fold_needs") {
			t.Errorf("the guard reached the database: %q", s)
		}
	}
	// Only the rows whose value changes are written: 1 and 3.
	if len(f.execs) != 2 || f.execs[0][0] != "alice" || f.execs[0][1] != "1" || f.execs[1][0] != "alice" || f.execs[1][1] != "3" {
		t.Errorf("updates = %v", f.execs)
	}
}

// An update that reaches no row fails the migration: the value would stay as
// it was under an applied one.
func TestExecBody_AnUpdateOfNoRowFails(t *testing.T) {
	f := &fakeBody{missing: "2", rows: [][]sql.NullString{{ns("1"), ns("acme"), ns("Alice")}, {ns("2"), ns("acme"), ns("Bob")}}}
	err := ExecBody(context.Background(), f, body(directive))
	if err == nil || !strings.Contains(err.Error(), "was not updated by its primary key") {
		t.Fatalf("err = %v", err)
	}
	if len(f.scripts) != 1 {
		t.Errorf("the body went on after the failure: %q", f.scripts)
	}
}

// Two rows of one unique scope folding to one value: refused before any write,
// naming the rows by key only.
func TestExecBody_ACollisionIsRefusedBeforeAnyWrite(t *testing.T) {
	f := &fakeBody{rows: [][]sql.NullString{
		{ns("1"), ns("acme"), ns("Alice")},
		{ns("2"), ns("acme"), ns("ａlice")},
		{ns("3"), ns("acme"), ns("carol")},
	}}
	err := ExecBody(context.Background(), f, body(directive))
	if err == nil || !strings.Contains(err.Error(), "(1) and (2)") {
		t.Fatalf("err = %v", err)
	}
	if len(f.execs) != 0 {
		t.Errorf("a refused fold wrote %v", f.execs)
	}
	if len(f.scripts) != 1 {
		t.Errorf("the body went on after the refusal: %q", f.scripts)
	}
	if strings.Contains(err.Error(), "lice") {
		t.Errorf("the refusal carries the values: %v", err)
	}
}

// A folded value longer than the column allows is refused too (ß → ss).
func TestExecBody_AValueFoldedPastTheBoundIsRefused(t *testing.T) {
	f := &fakeBody{rows: [][]sql.NullString{{ns("7"), ns("acme"), ns("ßßßßß")}}}
	err := ExecBody(context.Background(), f, body(directive))
	if err == nil || !strings.Contains(err.Error(), "longer than 8") || !strings.Contains(err.Error(), "(7)") {
		t.Fatalf("err = %v", err)
	}
	if len(f.execs) != 0 {
		t.Errorf("wrote %v", f.execs)
	}
}

// A directive that cannot run is never skipped: no guard after it, a version
// this applier does not know, or a body it cannot read.
func TestExecBody_AMalformedDirectiveIsRefused(t *testing.T) {
	for name, b := range map[string]string{
		"no guard":    "BEGIN;\n" + directive + "\nCOMMIT;\n",
		"newer":       body(strings.Replace(directive, `"v":1`, `"v":2`, 1)),
		"broken json": body(`-- w17:identifier-fold {"v":1,`),
		"no key":      body(strings.Replace(directive, `"key":1`, `"key":0`, 1)),
	} {
		f := &fakeBody{}
		if err := ExecBody(context.Background(), f, b); err == nil {
			t.Errorf("%s: accepted", name)
		}
		if len(f.scripts) != 0 {
			t.Errorf("%s: ran SQL before refusing: %q", name, f.scripts)
		}
	}
}
