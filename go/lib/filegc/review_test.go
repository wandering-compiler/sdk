package filegc

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"strings"
	"testing"
	"time"
)

const day = 24 * time.Hour

// backdate moves one queue row's release into the past.
func backdate(t *testing.T, db *sql.DB, id int, ago string) {
	t.Helper()
	exec(t, db, `UPDATE w17_gc SET released_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now', ?) WHERE id = ?`, "-"+ago, id)
}

// A handle two rows held is released twice. It is due only when the LAST
// release has passed its retention: deleting it on the first one's would
// leave a restore inside the second release's retention with a row whose
// file is gone.
func TestRun_ASharedHandleWaitsForItsLastRelease(t *testing.T) {
	db := openTestDB(t)
	st := storeWith("files/s")
	exec(t, db, `INSERT INTO docs (id, file) VALUES (1, 'files/s'), (2, 'files/s')`)
	exec(t, db, `DELETE FROM docs WHERE id = 1`) // w17_gc row 1
	exec(t, db, `DELETE FROM docs WHERE id = 2`) // w17_gc row 2
	backdate(t, db, 1, "15 days")
	backdate(t, db, 2, "2 days") // 13 days after the first

	rep, err := Run(context.Background(), db, testConn(14*day), opener(st), Options{})
	if err != nil {
		t.Fatal(err)
	}
	if rep.Deleted != 0 || rep.Deferred != 1 || !st.has("files/s") {
		t.Fatalf("report = %+v, in store %v; want the due row deferred and the file kept", rep, st.has("files/s"))
	}
	if r := rows(t, db)[0]; r.processed {
		t.Fatalf("row 1 = %+v, want it pending for a later run", r)
	}

	backdate(t, db, 2, "15 days")
	rep, err = Run(context.Background(), db, testConn(14*day), opener(st), Options{})
	if err != nil || rep.Deleted != 2 || st.has("files/s") {
		t.Fatalf("after the last release passed: report %+v err %v, in store %v", rep, err, st.has("files/s"))
	}
}

// A release by a column that is not a GC column any more has no retention
// of its own; it holds the handle for the longest retention of the store.
func TestRun_AReleaseOfAColumnNoLongerCollectedHoldsTheHandle(t *testing.T) {
	db := openTestDB(t)
	st := storeWith("files/u")
	exec(t, db, `INSERT INTO docs (id, file) VALUES (1, 'files/u')`)
	exec(t, db, `DELETE FROM docs`) // row 1
	exec(t, db, `INSERT INTO w17_gc (store, object_key, table_name, column_name) VALUES ('up', 'files/u', 'gone', 'file')`)
	backdate(t, db, 1, "20 days")
	backdate(t, db, 2, "1 days")
	rep, err := Run(context.Background(), db, testConn(14*day), opener(st), Options{})
	if err != nil || rep.Deleted != 0 || rep.Deferred != 1 || !st.has("files/u") {
		t.Fatalf("report %+v err %v, in store %v; want the file kept", rep, err, st.has("files/u"))
	}
}

// One batch of each field per round: a backlog on the first field cannot
// spend the run's time before the second field's rows are read.
func TestRun_IsFairAcrossFields(t *testing.T) {
	db := openTestDB(t)
	st := storeWith()
	for i := 1; i <= 5; i++ {
		k := "covers/c" + string(rune('0'+i))
		st.objects[k] = true
		exec(t, db, `INSERT INTO docs (id, cover) VALUES (?, ?)`, i, k)
	}
	st.objects["files/f"] = true
	exec(t, db, `INSERT INTO docs (id, file) VALUES (9, 'files/f')`)
	exec(t, db, `DELETE FROM docs`)

	conn := testConn(0)
	conn.Fields[1].Variants = nil // one Delete per row
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	st.onDelete = func(string) {
		st.mu.Lock()
		n := st.calls
		st.mu.Unlock()
		if n == 2 { // the run's time is up as the third delete starts
			cancel()
		}
	}
	_, _ = Run(ctx, db, conn, opener(st), Options{Batch: 1, MinRetention: durp(0)})
	if st.has("files/f") {
		t.Fatalf("the second field's row was never reached: deletes %v", st.deletes)
	}
	for _, r := range rows(t, db) {
		if r.key == "files/f" && r.outcome != OutcomeDeleted {
			t.Fatalf("files/f row = %+v, want deleted", r)
		}
	}
}

// The original goes before its variants: a variant is rendered from the
// original on request, so a variant deleted first could be rendered again by
// a request in between and outlive everything.
func TestRun_DeletesTheOriginalBeforeItsVariants(t *testing.T) {
	db := openTestDB(t)
	st := storeWith("covers/c", "covers/c~thumb", "covers/c~card")
	exec(t, db, `INSERT INTO docs (id, cover) VALUES (1, 'covers/c')`)
	exec(t, db, `DELETE FROM docs`)
	if _, err := Run(context.Background(), db, testConn(0), opener(st), noFloor()); err != nil {
		t.Fatal(err)
	}
	if want := []string{"covers/c", "covers/c~thumb", "covers/c~card"}; strings.Join(st.deletes, " ") != strings.Join(want, " ") {
		t.Fatalf("deletes = %v, want %v", st.deletes, want)
	}
}

// "immediately" waits for the floor: a release younger than
// DefaultMinRetention is never collected by a run that keeps the default.
func TestRun_FloorsEveryRetention(t *testing.T) {
	db := openTestDB(t)
	st := storeWith("files/a")
	exec(t, db, `INSERT INTO docs (id, file) VALUES (1, 'files/a')`)
	exec(t, db, `DELETE FROM docs`)
	rep, err := Run(context.Background(), db, testConn(0), opener(st), Options{})
	if err != nil || rep.Deleted != 0 || !st.has("files/a") {
		t.Fatalf("report %+v err %v: a release seconds old was collected under the default floor", rep, err)
	}
	backdate(t, db, 1, "61 minutes")
	rep, err = Run(context.Background(), db, testConn(0), opener(st), Options{})
	if err != nil || rep.Deleted != 1 || st.has("files/a") {
		t.Fatalf("report %+v err %v: a release past the floor was kept", rep, err)
	}
	if _, err := Run(context.Background(), db, testConn(0), opener(st), Options{MinRetention: durp(-time.Second)}); err == nil {
		t.Fatal("a negative floor was accepted")
	}
}

// A store that does not open is tried once per run: its first row records
// why, the rest stay pending untouched.
func TestRun_ABrokenStoreIsOpenedOncePerRun(t *testing.T) {
	db := openTestDB(t)
	exec(t, db, `INSERT INTO docs (id, file) VALUES (1, 'files/a'), (2, 'files/b'), (3, 'files/c')`)
	exec(t, db, `DELETE FROM docs`)
	opens := 0
	open := func(context.Context, string) (Deleter, error) { opens++; return nil, errors.New("no such bucket") }
	rep, err := Run(context.Background(), db, testConn(0), open, noFloor())
	if err == nil || opens != 1 || rep.Failed != 1 || rep.Skipped != 2 {
		t.Fatalf("report %+v err %v opens %d; want one open, 1 failed, 2 skipped", rep, err, opens)
	}
	got := rows(t, db)
	if got[0].attempts != 1 || !strings.Contains(got[0].lastError, "no such bucket") || got[1].attempts != 0 || got[2].attempts != 0 {
		t.Fatalf("rows = %+v, want only the first marked", got)
	}
}

// A store that keeps refusing deletes is given up on for the rest of the run
// after storeFailureLimit failures in a row.
func TestRun_AStoreThatKeepsFailingIsNotTriedForTheRestOfTheRun(t *testing.T) {
	db := openTestDB(t)
	st := storeWith()
	st.fail = errors.New("503")
	for i := 1; i <= storeFailureLimit+2; i++ {
		exec(t, db, `INSERT INTO docs (id, file) VALUES (?, ?)`, i, "files/k"+string(rune('0'+i)))
	}
	exec(t, db, `DELETE FROM docs`)
	rep, err := Run(context.Background(), db, testConn(0), opener(st), noFloor())
	if err == nil || st.calls != storeFailureLimit || rep.Failed != storeFailureLimit || rep.Skipped != 2 {
		t.Fatalf("report %+v err %v calls %d; want %d deletes tried and 2 skipped", rep, err, st.calls, storeFailureLimit)
	}
}

func TestRun_AttemptsAreCapped(t *testing.T) {
	db := openTestDB(t)
	st := storeWith("files/a")
	st.fail = errors.New("down")
	exec(t, db, `INSERT INTO docs (id, file) VALUES (1, 'files/a')`)
	exec(t, db, `DELETE FROM docs`)
	exec(t, db, `UPDATE w17_gc SET attempts = ?`, MaxAttempts)
	if _, err := Run(context.Background(), db, testConn(0), opener(st), noFloor()); err == nil {
		t.Fatal("a failed delete did not fail the run")
	}
	if r := rows(t, db)[0]; r.attempts != MaxAttempts || r.lastError != "down" {
		t.Fatalf("row = %+v, want attempts held at %d and the new error", r, MaxAttempts)
	}
}

// A row a concurrent run decided first is that run's to count.
func TestRun_CountsOnlyTheRowsItDecided(t *testing.T) {
	db := openTestDB(t)
	st := storeWith("files/a")
	exec(t, db, `INSERT INTO docs (id, file) VALUES (1, 'files/a')`)
	exec(t, db, `DELETE FROM docs`)
	st.onDelete = func(key string) { // the other run marks it while this one deletes
		exec(t, db, `UPDATE w17_gc SET processed_at = 'x', outcome = 'deleted' WHERE object_key = ?`, key)
	}
	rep, err := Run(context.Background(), db, testConn(0), opener(st), noFloor())
	if err != nil || rep.Deleted != 0 || st.has("files/a") {
		t.Fatalf("report %+v err %v; want the delete done and counted by the other run only", rep, err)
	}
}

// Refused rows and pending rows of a column no longer collected keep their
// files for ever; a run that succeeds still says so.
func TestMain_WarnsOfFilesKeptForEver(t *testing.T) {
	db := openTestDB(t)
	exec(t, db, `INSERT INTO docs (id, file) VALUES (1, 'other/x')`)
	exec(t, db, `DELETE FROM docs`)
	exec(t, db, `INSERT INTO w17_gc (store, object_key, table_name, column_name) VALUES ('up', 'files/z', 'gone', 'file')`)
	conn := testConn(0)
	conn.Open = func(context.Context) (*sql.DB, error) { return noCloseDB(t, db), nil }
	var stdout, stderr bytes.Buffer
	if err := Main(context.Background(), []string{"--min-retention", "0s"}, &Config{Connections: []Connection{conn}, OpenStore: opener(storeWith())}, &stdout, &stderr); err != nil {
		t.Fatalf("Main: %v\n%s", err, stderr.String())
	}
	for _, want := range []string{
		"gc: warning: app-sqlite: 1 row(s) refused",
		"gc: warning: app-sqlite: 1 pending row(s) of a column no longer collected",
	} {
		if !strings.Contains(stderr.String(), want) {
			t.Errorf("no %q line:\n%s", want, stderr.String())
		}
	}
	if !strings.Contains(stdout.String(), `"refused":1`) || !strings.Contains(stdout.String(), `"pending_unknown":1`) {
		t.Errorf("summary = %s", stdout.String())
	}
}
