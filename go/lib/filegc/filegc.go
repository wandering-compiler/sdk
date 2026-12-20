// Package filegc deletes uploaded files no row references any more: the
// storage binary's `gc` command (docs/decisions/unreferenced-uploads-are-
// deleted-by-a-gc-job.md in the platform repository).
//
// A file field with a retention (`(w17.field).upload.retention`, or its
// store's) is a GC column. The migration gives each table with one a trigger
// that records every handle a row releases — the row is deleted, or the
// column set to null, emptied or overwritten — in the connection's `w17_gc`
// table, in the writer's transaction. Run reads the rows whose retention has
// passed, checks that every release of the handle is past its retention and
// that no file column on the same store references it, deletes the object
// and then its image variants, and marks the row. Rows are never deleted:
// `w17_gc` is the record of what was released and what became of it.
//
// Runtime support for generated code: the generated storage component
// declares a [Config] (its connections, their GC columns and how to open
// the database and each store), and the migrate dispatcher runs [Main] for
// `<binary> gc`. No compatibility promise.
package filegc

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"time"
)

// Table is the queue's name. It and every name starting "w17_gc_" are
// reserved: the compiler refuses a model table of that name.
const Table = "w17_gc"

// Outcomes a decided row records.
const (
	// OutcomeDeleted: no row referenced the handle; the object and its
	// variants were deleted.
	OutcomeDeleted = "deleted"
	// OutcomeReferenced: a row still referenced the handle; the object stays.
	OutcomeReferenced = "referenced"
	// OutcomeRefused: the handle lies outside every namespace of its field,
	// so it was never this field's object to delete. Recorded, not deleted.
	OutcomeRefused = "refused"
)

// DefaultMinRetention is the floor under every field's retention: a
// release younger than this is never collected, whatever its field declares
// ("immediately" included).
//
// It closes the claim race. The claim guard admits a handle into a new row
// when the caller can read a row that holds it; the new row commits a
// request later. A release recorded between the guard's read and that commit
// leaves, for the length of one request, a handle no committed row holds and
// one in-flight row is about to. Deleting it then would leave the new row
// pointing at nothing. Every request ends long before an hour, so a release
// an hour old has no claim left in flight: any row that claimed its handle
// has committed, and the reference check sees it.
const DefaultMinRetention = time.Hour

// Dialect is a connection's SQL dialect.
type Dialect string

const (
	Postgres Dialect = "postgres"
	MySQL    Dialect = "mysql"
	SQLite   Dialect = "sqlite"
)

// Column is one file column a handle may be referenced from.
type Column struct {
	// Schema is the Postgres schema of a namespaced table; empty otherwise.
	Schema string
	Table  string
	Column string
}

// QualifiedTable is the table's name as the trigger records it in
// w17_gc.table_name: "<schema>.<table>" when namespaced.
func (c Column) QualifiedTable() string {
	if c.Schema == "" {
		return c.Table
	}
	return c.Schema + "." + c.Table
}

// Field is one GC column: a file column with a retention.
type Field struct {
	Column
	// Store is the store the column's files are on.
	Store string
	// Paths are the namespace paths (no leading or trailing "/") a handle of
	// this column may lie under. A queued handle under none of them is
	// refused, never deleted.
	Paths []string
	// Retention is how long after its release a handle is due. Zero is
	// due at once — after the run's floor (Options.MinRetention).
	Retention time.Duration
	// Variants are an image field's variant names: the variant of handle k
	// named n is stored at "k~n".
	Variants []string
}

// Connection is one relational connection the bundle owns.
type Connection struct {
	Name    string
	Dialect Dialect
	// Open opens the connection's database (its runtime DSN, the session
	// parameters the storage tier sets).
	Open func(ctx context.Context) (*sql.DB, error)
	// Fields are its GC columns.
	Fields []Field
	// Refs are, per store, every file column of the connection on that
	// store — GC column or not: a handle copied into a field without a
	// retention still holds its file.
	Refs map[string][]Column
}

// Deleter deletes an object from a store; deleting a missing key is not an
// error (kvfs.Driver.Delete).
type Deleter interface {
	Delete(ctx context.Context, key string) error
}

// Config is what the generated storage component declares.
type Config struct {
	Connections []Connection
	// OpenStore opens a store with delete access.
	OpenStore func(ctx context.Context, store string) (Deleter, error)
}

// Report is one connection's run. Each count is of rows THIS run decided or
// left: a row another run decided first is in neither run's count twice.
type Report struct {
	Connection string `json:"connection"`
	// Deleted rows whose object (and variants) were deleted.
	Deleted int `json:"deleted"`
	// Referenced rows whose handle a row still references.
	Referenced int `json:"referenced"`
	// Refused rows whose handle lies outside the field's namespaces. A
	// refused object is kept for ever: Main warns when any is.
	Refused int `json:"refused"`
	// Failed rows whose delete failed; they stay pending and are retried.
	Failed int `json:"failed"`
	// Deferred rows left pending because another release of the same
	// handle is younger than its retention: decided by a later run.
	Deferred int `json:"deferred"`
	// Skipped rows not attempted because their store failed earlier in the
	// run (it could not be opened, or kept refusing deletes); they stay
	// pending, untouched, for the next run.
	Skipped int `json:"skipped"`
	// PendingUnknown counts pending rows of a column that is not a GC
	// column any more (its retention is now never, or it is gone): they are
	// never decided, and their objects are kept. Main warns when any are.
	PendingUnknown int `json:"pending_unknown"`
}

// DefaultBatch is how many rows of one field a run reads at a time.
const DefaultBatch = 500

// storeFailureLimit is how many deletes in a row one store may fail before
// the run stops trying it: a store that is down fails every delete, and
// each failure is a write to w17_gc and a line of the record.
const storeFailureLimit = 5

// Options tune one run.
type Options struct {
	// Batch rows per read; DefaultBatch when zero.
	Batch int
	// MinRetention is the floor under every field's retention
	// (DefaultMinRetention when nil). Lowering it reopens the claim race
	// DefaultMinRetention describes; only a test does.
	MinRetention *time.Duration
	// Log receives one line per failed delete and per store the run stops
	// trying. Nil discards them.
	Log func(format string, args ...any)
}

// Run collects one connection on db. It returns the report and, when any
// delete failed, an error naming how many (the rows stay pending).
//
// The run is fair across fields: it reads one batch of each field in turn,
// round after round, so a backlog on one field cannot use up the run's time
// before another field's rows are read.
func Run(ctx context.Context, db *sql.DB, conn Connection, open func(ctx context.Context, store string) (Deleter, error), opts Options) (Report, error) {
	r := runner{db: db, conn: conn, d: dialectOf(conn.Dialect), open: open, stores: map[string]*storeState{}, opts: opts, floor: DefaultMinRetention}
	if r.d == nil {
		return Report{Connection: conn.Name}, fmt.Errorf("connection %s: dialect %q has no w17_gc", conn.Name, conn.Dialect)
	}
	if r.opts.Batch <= 0 {
		r.opts.Batch = DefaultBatch
	}
	if r.opts.Log == nil {
		r.opts.Log = func(string, ...any) {}
	}
	if opts.MinRetention != nil {
		if *opts.MinRetention < 0 {
			return Report{Connection: conn.Name}, fmt.Errorf("connection %s: minimum retention %s is negative", conn.Name, *opts.MinRetention)
		}
		r.floor = *opts.MinRetention
	}
	rep := Report{Connection: conn.Name}
	fields := slices.Clone(conn.Fields)
	sort.Slice(fields, func(i, j int) bool {
		a, b := fields[i], fields[j]
		if a.QualifiedTable() != b.QualifiedTable() {
			return a.QualifiedTable() < b.QualifiedTable()
		}
		return a.Column.Column < b.Column.Column
	})
	r.byColumn = map[string]time.Duration{}
	r.longest = map[string]time.Duration{}
	for _, f := range fields {
		ret := r.effective(f.Retention)
		r.byColumn[columnKey(f.Store, f.QualifiedTable(), f.Column.Column)] = ret
		r.longest[f.Store] = max(r.longest[f.Store], ret)
	}
	cursors := make([]cursor, len(fields))
	for i, f := range fields {
		cursors[i] = cursor{f: f}
	}
	for left := len(cursors); left > 0; {
		left = 0
		for i := range cursors {
			c := &cursors[i]
			if c.done {
				continue
			}
			if err := ctx.Err(); err != nil {
				return rep, err
			}
			if err := r.batch(ctx, c, &rep); err != nil {
				return rep, err
			}
			if !c.done {
				left++
			}
		}
	}
	unknown, err := r.pendingUnknown(ctx, fields)
	if err != nil {
		return rep, err
	}
	rep.PendingUnknown = unknown
	if rep.Failed > 0 {
		return rep, fmt.Errorf("connection %s: %d delete(s) failed — the rows stay pending and the next run retries them", conn.Name, rep.Failed)
	}
	return rep, nil
}

type runner struct {
	db     *sql.DB
	conn   Connection
	d      *dialect
	open   func(ctx context.Context, store string) (Deleter, error)
	stores map[string]*storeState
	opts   Options
	floor  time.Duration
	// byColumn is each GC column's effective retention (floor applied),
	// keyed by columnKey; longest the longest of a store's.
	byColumn map[string]time.Duration
	longest  map[string]time.Duration
}

// storeState is one store as this run found it.
type storeState struct {
	d Deleter
	// broken is why the run stopped trying the store: it did not open, or
	// it failed storeFailureLimit deletes in a row. Cached for the rest of
	// the run.
	broken error
	// recorded: a row carries broken in its last_error already.
	recorded bool
	// failures counts the deletes it failed in a row.
	failures int
}

// cursor is one field's place in the run.
type cursor struct {
	f     Field
	after int64
	done  bool
}

type queued struct {
	id  int64
	key string
}

func columnKey(store, table, column string) string {
	return store + "\x00" + table + "\x00" + column
}

func (r *runner) effective(d time.Duration) time.Duration { return max(d, r.floor) }

// batch decides one batch of c's due rows. Rows that fail or are deferred
// stay pending; the id cursor keeps one run from reading them twice.
func (r *runner) batch(ctx context.Context, c *cursor, rep *Report) error {
	batch, err := r.due(ctx, c.f, c.after)
	if err != nil {
		return err
	}
	if len(batch) < r.opts.Batch {
		c.done = true
	}
	for _, q := range batch {
		c.after = q.id
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := r.decide(ctx, c.f, q, rep); err != nil {
			return err
		}
	}
	return nil
}

func (r *runner) due(ctx context.Context, f Field, after int64) ([]queued, error) {
	q := r.d.dueQuery(r.opts.Batch)
	rows, err := r.db.QueryContext(ctx, q, f.Store, f.QualifiedTable(), f.Column.Column, after, int64(r.effective(f.Retention)/time.Microsecond))
	if err != nil {
		return nil, fmt.Errorf("connection %s: read %s: %w", r.conn.Name, Table, err)
	}
	defer func() { _ = rows.Close() }()
	var out []queued
	for rows.Next() {
		var q queued
		if err := rows.Scan(&q.id, &q.key); err != nil {
			return nil, fmt.Errorf("connection %s: read %s: %w", r.conn.Name, Table, err)
		}
		out = append(out, q)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("connection %s: read %s: %w", r.conn.Name, Table, err)
	}
	return out, nil
}

// decide settles one queued handle. Only a database failure is returned: a
// store failure is recorded on the row and counted.
func (r *runner) decide(ctx context.Context, f Field, q queued, rep *Report) error {
	if !underAny(q.key, f.Paths) {
		return r.mark(ctx, q.id, OutcomeRefused, "the handle lies outside the field's namespace ("+strings.Join(f.Paths, ", ")+")", &rep.Refused)
	}
	settled, err := r.releasesSettled(ctx, f.Store, q.key)
	if err != nil {
		return err
	}
	if !settled {
		rep.Deferred++
		return nil
	}
	referenced, err := r.referenced(ctx, f.Store, q.key)
	if err != nil {
		return err
	}
	if referenced {
		return r.mark(ctx, q.id, OutcomeReferenced, "", &rep.Referenced)
	}
	st := r.store(ctx, f.Store)
	if st.broken != nil {
		if !st.recorded {
			// The first row the broken store meets records why; the rest
			// of the run leaves its rows untouched.
			st.recorded = true
			return r.fail(ctx, q.id, st.broken.Error(), rep)
		}
		rep.Skipped++
		return nil
	}
	if err := r.delete(ctx, st.d, f, q.key); err != nil {
		r.opts.Log("gc: %s: %s.%s: delete %s: %v", r.conn.Name, f.QualifiedTable(), f.Column.Column, q.key, err)
		if st.failures++; st.failures >= storeFailureLimit {
			// This row records the last failure; the rest are skipped.
			st.broken, st.recorded = fmt.Errorf("store %s: %d deletes failed in a row, the last: %w", f.Store, st.failures, err), true
			r.opts.Log("gc: %s: store %s: %d deletes failed in a row — its rows are not tried again this run", r.conn.Name, f.Store, st.failures)
		}
		return r.fail(ctx, q.id, err.Error(), rep)
	}
	st.failures = 0
	return r.mark(ctx, q.id, OutcomeDeleted, "", &rep.Deleted)
}

// releasesSettled reports whether every release of key on store is past its
// own retention — the field that released it, or the longest of the store's
// fields when that column is not a GC column any more. A key two rows held
// is due only when the LAST release is: deleting it on the first release's
// retention would leave a restore inside the second's without its file.
func (r *runner) releasesSettled(ctx context.Context, store, key string) (bool, error) {
	rows, err := r.db.QueryContext(ctx, r.d.releasesQuery(), store, key)
	if err != nil {
		return false, fmt.Errorf("connection %s: read the releases of a handle in %s: %w", r.conn.Name, Table, err)
	}
	defer func() { _ = rows.Close() }()
	settled := true
	for rows.Next() {
		var table, column string
		var ageUS int64
		if err := rows.Scan(&table, &column, &ageUS); err != nil {
			return false, fmt.Errorf("connection %s: read the releases of a handle in %s: %w", r.conn.Name, Table, err)
		}
		ret, ok := r.byColumn[columnKey(store, table, column)]
		if !ok {
			ret = r.longest[store]
		}
		if time.Duration(ageUS)*time.Microsecond < ret {
			settled = false
		}
	}
	if err := rows.Err(); err != nil {
		return false, fmt.Errorf("connection %s: read the releases of a handle in %s: %w", r.conn.Name, Table, err)
	}
	return settled, nil
}

// referenced asks every file column on store whether a row holds key: one
// probe of the column's index each (the migration indexes every file column
// of a connection that has a GC column).
func (r *runner) referenced(ctx context.Context, store, key string) (bool, error) {
	for _, c := range r.conn.Refs[store] {
		var one int
		err := r.db.QueryRowContext(ctx, r.d.refQuery(c), key).Scan(&one)
		switch {
		case err == nil:
			return true, nil
		case errors.Is(err, sql.ErrNoRows):
		default:
			return false, fmt.Errorf("connection %s: reference check on %s.%s: %w", r.conn.Name, c.QualifiedTable(), c.Column, err)
		}
	}
	return false, nil
}

// store opens store once per run; an open that failed is remembered, so a
// broken store costs one attempt, not one per row.
func (r *runner) store(ctx context.Context, store string) *storeState {
	if st, ok := r.stores[store]; ok {
		return st
	}
	st := &storeState{}
	r.stores[store] = st
	if r.open == nil {
		st.broken = fmt.Errorf("store %s: no opener", store)
	} else if d, err := r.open(ctx, store); err != nil {
		st.broken = fmt.Errorf("store %s: %w", store, err)
	} else {
		st.d = d
	}
	if st.broken != nil {
		r.opts.Log("gc: %s: %v — its rows are not tried again this run", r.conn.Name, st.broken)
	}
	return st
}

// delete removes the object, then its variants. The original goes first: a
// variant is rendered on request from the original, so a variant deleted
// before it could be rendered again — and stored — by a request in between,
// outliving the original. Once the original is gone, no variant can be
// made. A variant whose delete fails leaves the row pending, and the retry
// deletes the (missing) original again harmlessly: Delete is idempotent.
func (r *runner) delete(ctx context.Context, st Deleter, f Field, key string) error {
	if err := st.Delete(ctx, key); err != nil {
		return err
	}
	for _, v := range f.Variants {
		if err := st.Delete(ctx, key+"~"+v); err != nil {
			return fmt.Errorf("variant %s: %w", v, err)
		}
	}
	return nil
}

// mark decides a pending row and counts it in *n — only when this run
// decided it: a row a concurrent run decided first is that run's count.
func (r *runner) mark(ctx context.Context, id int64, outcome, note string, n *int) error {
	var nv any
	if note != "" {
		nv = note
	}
	res, err := r.db.ExecContext(ctx, r.d.markQuery(), outcome, nv, id)
	if err != nil {
		return fmt.Errorf("connection %s: mark %s row %d: %w", r.conn.Name, Table, id, err)
	}
	if affected(res) {
		*n++
	}
	return nil
}

func (r *runner) fail(ctx context.Context, id int64, msg string, rep *Report) error {
	if len(msg) > 1000 {
		msg = msg[:1000]
	}
	res, err := r.db.ExecContext(ctx, r.d.failQuery(), msg, id)
	if err != nil {
		return fmt.Errorf("connection %s: record failure on %s row %d: %w", r.conn.Name, Table, id, err)
	}
	if affected(res) {
		rep.Failed++
	}
	return nil
}

// affected reports whether an UPDATE changed a row. A driver that cannot
// say counts it: the count is a report, never a decision.
func affected(res sql.Result) bool {
	n, err := res.RowsAffected()
	return err != nil || n > 0
}

func (r *runner) pendingUnknown(ctx context.Context, fields []Field) (int, error) {
	known := map[string]bool{}
	for _, f := range fields {
		known[columnKey(f.Store, f.QualifiedTable(), f.Column.Column)] = true
	}
	rows, err := r.db.QueryContext(ctx, r.d.pendingQuery())
	if err != nil {
		return 0, fmt.Errorf("connection %s: count pending %s: %w", r.conn.Name, Table, err)
	}
	defer func() { _ = rows.Close() }()
	n := 0
	for rows.Next() {
		var store, table, column string
		var c int
		if err := rows.Scan(&store, &table, &column, &c); err != nil {
			return 0, fmt.Errorf("connection %s: count pending %s: %w", r.conn.Name, Table, err)
		}
		if !known[columnKey(store, table, column)] {
			n += c
		}
	}
	return n, rows.Err()
}

// underAny reports whether key lies under one of paths at a "/" boundary,
// with no empty, "." or ".." segment.
func underAny(key string, paths []string) bool {
	for _, seg := range strings.Split(key, "/") {
		if seg == "" || seg == "." || seg == ".." {
			return false
		}
	}
	for _, p := range paths {
		p = strings.Trim(p, "/")
		if p != "" && strings.HasPrefix(key, p+"/") {
			return true
		}
	}
	return false
}
