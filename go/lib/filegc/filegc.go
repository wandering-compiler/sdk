// Package filegc deletes uploaded files no row references any more: the
// storage binary's `gc` command (docs/decisions/unreferenced-uploads-are-
// deleted-by-a-gc-job.md in the platform repository).
//
// A file field with a retention (`(w17.field).upload.retention`, or its
// store's) is a GC column. The migration gives each table with one a trigger
// that records every handle a row releases — the row is deleted, or the
// column set to null, emptied or overwritten — in the connection's `w17_gc`
// table, in the writer's transaction. Run reads the rows whose retention has
// passed, checks once more that no file column on the same store references
// the handle, deletes the object and its image variants, and marks the row.
// Rows are never deleted: `w17_gc` is the record of what was released and
// what became of it.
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
	// due at once.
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

// Report is one connection's run.
type Report struct {
	Connection string `json:"connection"`
	// Deleted rows whose object (and variants) were deleted.
	Deleted int `json:"deleted"`
	// Referenced rows whose handle a row still references.
	Referenced int `json:"referenced"`
	// Refused rows whose handle lies outside the field's namespaces.
	Refused int `json:"refused"`
	// Failed rows whose delete failed; they stay pending and are retried.
	Failed int `json:"failed"`
	// PendingUnknown counts pending rows of a column that is not a GC
	// column any more (its retention is now never, or it is gone): they are
	// never decided.
	PendingUnknown int `json:"pending_unknown"`
}

// DefaultBatch is how many rows of one field a run reads at a time.
const DefaultBatch = 500

// Options tune one run.
type Options struct {
	// Batch rows per read; DefaultBatch when zero.
	Batch int
	// Log receives one line per failed delete. Nil discards them.
	Log func(format string, args ...any)
}

// Run collects one connection on db. It returns the report and, when any
// delete failed, an error naming how many (the rows stay pending).
func Run(ctx context.Context, db *sql.DB, conn Connection, open func(ctx context.Context, store string) (Deleter, error), opts Options) (Report, error) {
	r := runner{db: db, conn: conn, d: dialectOf(conn.Dialect), open: open, stores: map[string]Deleter{}, opts: opts}
	if r.d == nil {
		return Report{Connection: conn.Name}, fmt.Errorf("connection %s: dialect %q has no w17_gc", conn.Name, conn.Dialect)
	}
	if r.opts.Batch <= 0 {
		r.opts.Batch = DefaultBatch
	}
	if r.opts.Log == nil {
		r.opts.Log = func(string, ...any) {}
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
	for _, f := range fields {
		if err := r.field(ctx, f, &rep); err != nil {
			return rep, err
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
	stores map[string]Deleter
	opts   Options
}

type queued struct {
	id  int64
	key string
}

// field decides every due row of f, a batch at a time. Rows that fail stay
// pending; the id cursor keeps one run from reading them twice.
func (r *runner) field(ctx context.Context, f Field, rep *Report) error {
	var after int64
	for {
		batch, err := r.due(ctx, f, after)
		if err != nil {
			return err
		}
		if len(batch) == 0 {
			return nil
		}
		for _, q := range batch {
			after = q.id
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := r.decide(ctx, f, q, rep); err != nil {
				return err
			}
		}
		if len(batch) < r.opts.Batch {
			return nil
		}
	}
}

func (r *runner) due(ctx context.Context, f Field, after int64) ([]queued, error) {
	q := r.d.dueQuery(r.opts.Batch)
	rows, err := r.db.QueryContext(ctx, q, f.Store, f.QualifiedTable(), f.Column.Column, after, int64(f.Retention/time.Microsecond))
	if err != nil {
		return nil, fmt.Errorf("connection %s: read %s: %w", r.conn.Name, Table, err)
	}
	defer rows.Close()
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
		rep.Refused++
		return r.mark(ctx, q.id, OutcomeRefused, "the handle lies outside the field's namespace ("+strings.Join(f.Paths, ", ")+")")
	}
	referenced, err := r.referenced(ctx, f.Store, q.key)
	if err != nil {
		return err
	}
	if referenced {
		rep.Referenced++
		return r.mark(ctx, q.id, OutcomeReferenced, "")
	}
	if err := r.delete(ctx, f, q.key); err != nil {
		rep.Failed++
		r.opts.Log("gc: %s: %s.%s: delete %s: %v", r.conn.Name, f.QualifiedTable(), f.Column.Column, q.key, err)
		return r.fail(ctx, q.id, err.Error())
	}
	rep.Deleted++
	return r.mark(ctx, q.id, OutcomeDeleted, "")
}

// referenced asks every file column on store whether a row holds key.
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

func (r *runner) delete(ctx context.Context, f Field, key string) error {
	st, ok := r.stores[f.Store]
	if !ok {
		if r.open == nil {
			return fmt.Errorf("store %s: no opener", f.Store)
		}
		var err error
		if st, err = r.open(ctx, f.Store); err != nil {
			return fmt.Errorf("store %s: %w", f.Store, err)
		}
		r.stores[f.Store] = st
	}
	// Variants first: a variant outliving its original is served nowhere,
	// but an original outliving a failed variant delete is retried whole.
	for _, v := range f.Variants {
		if err := st.Delete(ctx, key+"~"+v); err != nil {
			return fmt.Errorf("variant %s: %w", v, err)
		}
	}
	return st.Delete(ctx, key)
}

func (r *runner) mark(ctx context.Context, id int64, outcome, note string) error {
	var n any
	if note != "" {
		n = note
	}
	if _, err := r.db.ExecContext(ctx, r.d.markQuery(), outcome, n, id); err != nil {
		return fmt.Errorf("connection %s: mark %s row %d: %w", r.conn.Name, Table, id, err)
	}
	return nil
}

func (r *runner) fail(ctx context.Context, id int64, msg string) error {
	if len(msg) > 1000 {
		msg = msg[:1000]
	}
	if _, err := r.db.ExecContext(ctx, r.d.failQuery(), msg, id); err != nil {
		return fmt.Errorf("connection %s: record failure on %s row %d: %w", r.conn.Name, Table, id, err)
	}
	return nil
}

func (r *runner) pendingUnknown(ctx context.Context, fields []Field) (int, error) {
	known := map[string]bool{}
	for _, f := range fields {
		known[f.Store+"\x00"+f.QualifiedTable()+"\x00"+f.Column.Column] = true
	}
	rows, err := r.db.QueryContext(ctx, r.d.pendingQuery())
	if err != nil {
		return 0, fmt.Errorf("connection %s: count pending %s: %w", r.conn.Name, Table, err)
	}
	defer rows.Close()
	n := 0
	for rows.Next() {
		var store, table, column string
		var c int
		if err := rows.Scan(&store, &table, &column, &c); err != nil {
			return 0, fmt.Errorf("connection %s: count pending %s: %w", r.conn.Name, Table, err)
		}
		if !known[store+"\x00"+table+"\x00"+column] {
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
