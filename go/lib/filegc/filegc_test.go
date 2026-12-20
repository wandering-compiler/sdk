package filegc

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	_ "modernc.org/sqlite"
)

// The schema below is what the migration installs on SQLite for a table
// `docs` with two GC columns (file, cover) and a table `copies` whose file
// column has no retention. The platform's emitter tests pin the emitted SQL
// and run it against all three dialects; this copy only gives Run a
// database to work on.
const testSchema = `
CREATE TABLE "w17_gc" (
    "id"           INTEGER PRIMARY KEY AUTOINCREMENT,
    "store"        TEXT NOT NULL,
    "object_key"   TEXT NOT NULL,
    "table_name"   TEXT NOT NULL,
    "column_name"  TEXT NOT NULL,
    "released_at"  TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
    "processed_at" TEXT,
    "outcome"      TEXT,
    "attempts"     INTEGER NOT NULL DEFAULT 0,
    "last_error"   TEXT
);
CREATE INDEX "w17_gc_key" ON "w17_gc" ("store", "object_key");
CREATE TABLE "docs" ("id" INTEGER PRIMARY KEY, "file" TEXT, "cover" TEXT);
CREATE TABLE "copies" ("id" INTEGER PRIMARY KEY, "file" TEXT);
CREATE TRIGGER "w17_gc_docs_d" AFTER DELETE ON "docs" BEGIN
  INSERT INTO "w17_gc" ("store", "object_key", "table_name", "column_name")
    SELECT 'up', OLD."file", 'docs', 'file' WHERE OLD."file" IS NOT NULL AND OLD."file" <> '';
  INSERT INTO "w17_gc" ("store", "object_key", "table_name", "column_name")
    SELECT 'up', OLD."cover", 'docs', 'cover' WHERE OLD."cover" IS NOT NULL AND OLD."cover" <> '';
END;
CREATE TRIGGER "w17_gc_docs_u" AFTER UPDATE OF "file", "cover" ON "docs" BEGIN
  INSERT INTO "w17_gc" ("store", "object_key", "table_name", "column_name")
    SELECT 'up', OLD."file", 'docs', 'file' WHERE OLD."file" IS NOT NULL AND OLD."file" <> '' AND OLD."file" IS NOT NEW."file";
  INSERT INTO "w17_gc" ("store", "object_key", "table_name", "column_name")
    SELECT 'up', OLD."cover", 'docs', 'cover' WHERE OLD."cover" IS NOT NULL AND OLD."cover" <> '' AND OLD."cover" IS NOT NEW."cover";
END;
`

type memStore struct {
	mu      sync.Mutex
	objects map[string]bool
	fail    error
	deletes []string
	// calls counts every Delete, failed or not; onDelete runs before each.
	calls    int
	onDelete func(key string)
}

func (m *memStore) Delete(_ context.Context, key string) error {
	if m.onDelete != nil {
		m.onDelete(key)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.calls++
	if m.fail != nil {
		return m.fail
	}
	m.deletes = append(m.deletes, key)
	delete(m.objects, key)
	return nil
}

func durp(d time.Duration) *time.Duration { return &d }

// noFloor is a run with no minimum retention: the tests below release a
// handle and collect it in the same second.
func noFloor() Options { return Options{MinRetention: durp(0)} }

func (m *memStore) has(key string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.objects[key]
}

func openTestDB(t *testing.T) *sql.DB {
	t.Helper()
	db, err := sql.Open("sqlite", "file:"+filepath.Join(t.TempDir(), "gc.db")+"?_pragma=foreign_keys(1)")
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = db.Close() })
	if _, err := db.Exec(testSchema); err != nil {
		t.Fatal(err)
	}
	return db
}

func testConn(retention time.Duration) Connection {
	refs := []Column{{Table: "docs", Column: "file"}, {Table: "docs", Column: "cover"}, {Table: "copies", Column: "file"}}
	return Connection{
		Name:    "app-sqlite",
		Dialect: SQLite,
		Fields: []Field{
			{Column: Column{Table: "docs", Column: "file"}, Store: "up", Paths: []string{"files"}, Retention: retention},
			{Column: Column{Table: "docs", Column: "cover"}, Store: "up", Paths: []string{"covers"}, Retention: retention, Variants: []string{"thumb", "card"}},
		},
		Refs: map[string][]Column{"up": refs},
	}
}

func exec(t *testing.T, db *sql.DB, q string, args ...any) {
	t.Helper()
	if _, err := db.Exec(q, args...); err != nil {
		t.Fatalf("%s: %v", q, err)
	}
}

type gcRow struct {
	key, outcome, lastError string
	processed               bool
	attempts                int
}

func rows(t *testing.T, db *sql.DB) []gcRow {
	t.Helper()
	rs, err := db.Query(`SELECT object_key, COALESCE(outcome, ''), COALESCE(last_error, ''), processed_at IS NOT NULL, attempts FROM w17_gc ORDER BY id`)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rs.Close() }()
	var out []gcRow
	for rs.Next() {
		var r gcRow
		if err := rs.Scan(&r.key, &r.outcome, &r.lastError, &r.processed, &r.attempts); err != nil {
			t.Fatal(err)
		}
		out = append(out, r)
	}
	if err := rs.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

func storeWith(keys ...string) *memStore {
	m := &memStore{objects: map[string]bool{}}
	for _, k := range keys {
		m.objects[k] = true
	}
	return m
}

func opener(m *memStore) func(context.Context, string) (Deleter, error) {
	return func(_ context.Context, store string) (Deleter, error) {
		if store != "up" {
			return nil, errors.New("unknown store " + store)
		}
		return m, nil
	}
}

func TestRun_DeletesReleasedObjectsAndTheirVariants(t *testing.T) {
	db := openTestDB(t)
	st := storeWith("files/a", "covers/c", "covers/c~thumb", "covers/c~card", "files/b")
	exec(t, db, `INSERT INTO docs (id, file, cover) VALUES (1, 'files/a', 'covers/c'), (2, 'files/b', NULL)`)
	exec(t, db, `DELETE FROM docs WHERE id = 1`)                   // releases files/a and covers/c
	exec(t, db, `UPDATE docs SET cover = 'covers/x' WHERE id = 2`) // releases nothing: cover was null

	rep, err := Run(context.Background(), db, testConn(0), opener(st), noFloor())
	if err != nil {
		t.Fatal(err)
	}
	if rep.Deleted != 2 || rep.Referenced != 0 || rep.Failed != 0 {
		t.Fatalf("report = %+v, want 2 deleted", rep)
	}
	for _, k := range []string{"files/a", "covers/c", "covers/c~thumb", "covers/c~card"} {
		if st.has(k) {
			t.Errorf("%s still in the store", k)
		}
	}
	if !st.has("files/b") {
		t.Error("files/b, still referenced by row 2, was deleted")
	}
	got := rows(t, db)
	if len(got) != 2 {
		t.Fatalf("w17_gc has %d rows, want 2: %+v", len(got), got)
	}
	for _, r := range got {
		if !r.processed || r.outcome != OutcomeDeleted {
			t.Errorf("row %+v not marked deleted", r)
		}
	}
}

func TestRun_OverwriteAndNullRelease(t *testing.T) {
	db := openTestDB(t)
	st := storeWith("files/a", "files/b")
	exec(t, db, `INSERT INTO docs (id, file) VALUES (1, 'files/a')`)
	exec(t, db, `UPDATE docs SET file = 'files/b' WHERE id = 1`) // overwrite: releases a
	exec(t, db, `UPDATE docs SET file = 'files/b' WHERE id = 1`) // same value: releases nothing
	exec(t, db, `UPDATE docs SET file = NULL WHERE id = 1`)      // null: releases b
	exec(t, db, `UPDATE docs SET file = '' WHERE id = 1`)        // from null: nothing

	rep, err := Run(context.Background(), db, testConn(0), opener(st), noFloor())
	if err != nil {
		t.Fatal(err)
	}
	if rep.Deleted != 2 || len(rows(t, db)) != 2 {
		t.Fatalf("report = %+v rows = %+v, want 2 deleted", rep, rows(t, db))
	}
}

func TestRun_KeepsAHandleAnotherRowStillReferences(t *testing.T) {
	db := openTestDB(t)
	st := storeWith("files/a")
	exec(t, db, `INSERT INTO docs (id, file) VALUES (1, 'files/a')`)
	exec(t, db, `INSERT INTO copies (id, file) VALUES (1, 'files/a')`) // a column with no retention
	exec(t, db, `DELETE FROM docs WHERE id = 1`)

	rep, err := Run(context.Background(), db, testConn(0), opener(st), noFloor())
	if err != nil {
		t.Fatal(err)
	}
	if rep.Referenced != 1 || rep.Deleted != 0 {
		t.Fatalf("report = %+v, want 1 referenced", rep)
	}
	if !st.has("files/a") {
		t.Fatal("a referenced object was deleted")
	}
	if r := rows(t, db)[0]; r.outcome != OutcomeReferenced || !r.processed {
		t.Fatalf("row = %+v, want referenced", r)
	}
	// The copy goes too: the second release is queued and collected.
	exec(t, db, `DELETE FROM copies`)
	exec(t, db, `INSERT INTO docs (id, file) VALUES (2, 'files/a')`)
	exec(t, db, `DELETE FROM docs WHERE id = 2`)
	rep, err = Run(context.Background(), db, testConn(0), opener(st), noFloor())
	if err != nil || rep.Deleted != 1 || st.has("files/a") {
		t.Fatalf("second run: report %+v err %v, in store %v", rep, err, st.has("files/a"))
	}
}

func TestRun_LeavesRowsThatAreNotDue(t *testing.T) {
	db := openTestDB(t)
	st := storeWith("files/a")
	exec(t, db, `INSERT INTO docs (id, file) VALUES (1, 'files/a')`)
	exec(t, db, `DELETE FROM docs`)
	rep, err := Run(context.Background(), db, testConn(time.Hour), opener(st), Options{})
	if err != nil {
		t.Fatal(err)
	}
	if rep != (Report{Connection: "app-sqlite"}) || !st.has("files/a") {
		t.Fatalf("report = %+v, want nothing decided", rep)
	}
	if r := rows(t, db)[0]; r.processed {
		t.Fatal("a row not yet due was decided")
	}
	// Backdate the release past the retention: now it is due.
	exec(t, db, `UPDATE w17_gc SET released_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-2 hours')`)
	rep, err = Run(context.Background(), db, testConn(time.Hour), opener(st), Options{})
	if err != nil || rep.Deleted != 1 {
		t.Fatalf("report = %+v err %v, want 1 deleted", rep, err)
	}
}

func TestRun_StoreFailureIsRecordedAndRetried(t *testing.T) {
	db := openTestDB(t)
	st := storeWith("files/a")
	st.fail = errors.New("bucket unreachable")
	exec(t, db, `INSERT INTO docs (id, file) VALUES (1, 'files/a')`)
	exec(t, db, `DELETE FROM docs`)

	rep, err := Run(context.Background(), db, testConn(0), opener(st), noFloor())
	if err == nil || rep.Failed != 1 {
		t.Fatalf("report = %+v err %v, want 1 failed and an error", rep, err)
	}
	r := rows(t, db)[0]
	if r.processed || r.attempts != 1 || !strings.Contains(r.lastError, "bucket unreachable") {
		t.Fatalf("row = %+v, want pending with attempts 1 and the error", r)
	}
	st.fail = nil
	rep, err = Run(context.Background(), db, testConn(0), opener(st), noFloor())
	if err != nil || rep.Deleted != 1 || st.has("files/a") {
		t.Fatalf("retry: report %+v err %v", rep, err)
	}
	r = rows(t, db)[0]
	if r.outcome != OutcomeDeleted || r.attempts != 1 || !strings.Contains(r.lastError, "bucket unreachable") {
		t.Fatalf("row = %+v, want deleted, keeping the earlier attempt's record", r)
	}
}

func TestRun_RefusesAHandleOutsideTheFieldsNamespace(t *testing.T) {
	db := openTestDB(t)
	st := storeWith("other/secret", "files/../other/secret")
	exec(t, db, `INSERT INTO docs (id, file) VALUES (1, 'other/secret'), (2, 'files/../other/secret')`)
	exec(t, db, `DELETE FROM docs`)
	rep, err := Run(context.Background(), db, testConn(0), opener(st), noFloor())
	if err != nil {
		t.Fatal(err)
	}
	if rep.Refused != 2 || rep.Deleted != 0 || len(st.deletes) != 0 {
		t.Fatalf("report = %+v deletes = %v, want 2 refused and nothing deleted", rep, st.deletes)
	}
	for _, r := range rows(t, db) {
		if r.outcome != OutcomeRefused || r.lastError == "" {
			t.Errorf("row = %+v, want refused with a reason", r)
		}
	}
}

func TestRun_CountsPendingRowsOfAColumnNoLongerCollected(t *testing.T) {
	db := openTestDB(t)
	exec(t, db, `INSERT INTO w17_gc (store, object_key, table_name, column_name) VALUES ('up', 'files/z', 'gone', 'file')`)
	rep, err := Run(context.Background(), db, testConn(0), opener(storeWith()), noFloor())
	if err != nil || rep.PendingUnknown != 1 {
		t.Fatalf("report = %+v err %v, want 1 pending unknown", rep, err)
	}
	if rows(t, db)[0].processed {
		t.Fatal("a row of an unknown column was decided")
	}
}

func TestRun_BatchesAndNeverDeletesQueueRows(t *testing.T) {
	db := openTestDB(t)
	st := storeWith()
	for i := 1; i <= 7; i++ {
		k := "files/k" + string(rune('0'+i))
		st.objects[k] = true
		exec(t, db, `INSERT INTO docs (id, file) VALUES (?, ?)`, i, k)
	}
	exec(t, db, `DELETE FROM docs`)
	rep, err := Run(context.Background(), db, testConn(0), opener(st), Options{Batch: 3, MinRetention: durp(0)})
	if err != nil || rep.Deleted != 7 || len(st.objects) != 0 {
		t.Fatalf("report = %+v err %v left %v", rep, err, st.objects)
	}
	if n := len(rows(t, db)); n != 7 {
		t.Fatalf("w17_gc has %d rows, want all 7 kept", n)
	}
	// A second run decides nothing and changes nothing.
	rep, err = Run(context.Background(), db, testConn(0), opener(st), Options{Batch: 3, MinRetention: durp(0)})
	if err != nil || rep != (Report{Connection: "app-sqlite"}) {
		t.Fatalf("second run: %+v %v", rep, err)
	}
}

func TestUnderAny(t *testing.T) {
	for key, want := range map[string]bool{
		"files/a":            true,
		"files/ab/cd/x":      true,
		"files":              false,
		"filesx/a":           false,
		"files/../covers/a":  false,
		"files//a":           false,
		"/files/a":           false,
		"files/./a":          false,
		"covers/c~thumb/../": false,
	} {
		if got := underAny(key, []string{"/files/"}); got != want {
			t.Errorf("underAny(%q) = %v, want %v", key, got, want)
		}
	}
}

func TestMain_WritesTheScheduledRunRecordAndASummary(t *testing.T) {
	db := openTestDB(t)
	st := storeWith("files/a")
	exec(t, db, `INSERT INTO docs (id, file) VALUES (1, 'files/a')`)
	exec(t, db, `DELETE FROM docs`)
	conn := testConn(0)
	conn.Open = func(context.Context) (*sql.DB, error) { return noCloseDB(t, db), nil }
	var stdout, stderr bytes.Buffer
	err := Main(context.Background(), []string{"--timeout", "1m", "--min-retention", "0s"}, &Config{Connections: []Connection{conn}, OpenStore: opener(st)}, &stdout, &stderr)
	if err != nil {
		t.Fatalf("Main: %v\n%s", err, stderr.String())
	}
	if !strings.Contains(stderr.String(), "gc: warning: --min-retention 0s is below the 1h0m0s floor") {
		t.Errorf("a lowered floor went unsaid:\n%s", stderr.String())
	}
	// The lines the e2e runner's scheduledRecord reads.
	started := regexp.MustCompile(`(?m)^[^:\n]*: scheduled run of "gc" started \(trace ([0-9a-f]{32})\)$`).FindStringSubmatch(stderr.String())
	finished := regexp.MustCompile(`(?m)^[^:\n]*: scheduled run finished in \S+ \(trace ([0-9a-f]{32})\)$`).FindStringSubmatch(stderr.String())
	if started == nil || finished == nil || started[1] != finished[1] {
		t.Fatalf("record lines missing or under two traces:\n%s", stderr.String())
	}
	var sum Summary
	if err := json.Unmarshal(stdout.Bytes(), &sum); err != nil {
		t.Fatalf("stdout is not one summary: %v\n%s", err, stdout.String())
	}
	if sum.Deleted != 1 || len(sum.Connections) != 1 || sum.Connections[0].Connection != "app-sqlite" {
		t.Fatalf("summary = %+v", sum)
	}
}

func TestMain_FailedDeleteFailsTheRun(t *testing.T) {
	db := openTestDB(t)
	st := storeWith("files/a")
	st.fail = errors.New("denied")
	exec(t, db, `INSERT INTO docs (id, file) VALUES (1, 'files/a')`)
	exec(t, db, `DELETE FROM docs`)
	conn := testConn(0)
	conn.Open = func(context.Context) (*sql.DB, error) { return noCloseDB(t, db), nil }
	var stdout, stderr bytes.Buffer
	if err := Main(context.Background(), []string{"--min-retention", "0s"}, &Config{Connections: []Connection{conn}, OpenStore: opener(st)}, &stdout, &stderr); err == nil {
		t.Fatal("a run with a failed delete succeeded")
	}
	if !regexp.MustCompile(`(?m)^gc: scheduled run failed \(exit 1\) in \S+ \(trace [0-9a-f]{32}\)$`).MatchString(stderr.String()) {
		t.Fatalf("no failed line:\n%s", stderr.String())
	}
}

func TestMain_Refusals(t *testing.T) {
	var out bytes.Buffer
	for name, c := range map[string]struct {
		args []string
		cfg  *Config
		want string
	}{
		"no config":          {nil, nil, "no file field with a retention"},
		"unknown connection": {[]string{"--connection", "x"}, &Config{Connections: []Connection{{Name: "a"}}}, `--connection "x"`},
		"positional":         {[]string{"now"}, &Config{Connections: []Connection{{Name: "a"}}}, "unexpected argument"},
		"bad timeout":        {[]string{"--timeout", "0s"}, &Config{Connections: []Connection{{Name: "a"}}}, "must be positive"},
		"negative floor":     {[]string{"--min-retention", "-1s"}, &Config{Connections: []Connection{{Name: "a"}}}, "must not be negative"},
	} {
		err := Main(context.Background(), c.args, c.cfg, &out, &out)
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: err = %v, want %q", name, err, c.want)
		}
	}
}

// noCloseDB hands Main a pool it may close without closing the test's.
func noCloseDB(t *testing.T, db *sql.DB) *sql.DB {
	t.Helper()
	var name string
	if err := db.QueryRow(`SELECT file FROM pragma_database_list WHERE name = 'main'`).Scan(&name); err != nil {
		t.Fatal(err)
	}
	other, err := sql.Open("sqlite", "file:"+name)
	if err != nil {
		t.Fatal(err)
	}
	return other
}
