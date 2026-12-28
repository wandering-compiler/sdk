package migrate

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/wandering-compiler/sdk/go/lib/identfold"
)

// The identifier fold step of a migration body: the column that becomes
// `(w17.field).identifier` has its stored values rewritten to their canonical
// form (lib/identfold) — which no SQL dialect can compute — so the migrator
// writes a DIRECTIVE the applier runs in Go, in the body's own transaction
// (the platform's migrator/emit/identifier_fold.go is the other half):
//
//	-- w17:identifier-fold {"v":1,"table":…,"select":…,"update":…,…}
//	SELECT w17_identifier_fold_needs_the_w17_migration_applier();
//
// [ExecBody] runs a body, replacing every such pair with [runIdentifierFold].
// The second line is the guard against an applier that predates the
// directive: to it the first line is a comment, and the call fails the
// migration instead of applying it without the fold.
const (
	identifierFoldDirective = "-- w17:identifier-fold "
	identifierFoldGuard     = "SELECT w17_identifier_fold_needs_the_w17_migration_applier();"
	// foldReportLimit caps how many rows a refusal names.
	foldReportLimit = 20
)

// identifierFoldSpec is the directive's JSON body.
type identifierFoldSpec struct {
	V      int     `json:"v"`
	Table  string  `json:"table"`
	Column string  `json:"column"`
	Select string  `json:"select"`
	Update string  `json:"update"`
	Key    int     `json:"key"`
	Scopes [][]int `json:"scopes"`
	MaxLen int32   `json:"max_len"`
}

// BodyExecer is what [ExecBody] runs a migration body through: ONE database
// session (the body's BEGIN … COMMIT spans the calls), executing SQL text and
// reading rows as nullable text.
type BodyExecer interface {
	// ExecScript runs SQL text that may hold several statements.
	ExecScript(ctx context.Context, sql string) error
	// Exec runs one statement with its arguments (text values) and answers
	// how many rows it changed.
	Exec(ctx context.Context, sql string, args ...any) (int64, error)
	// QueryText runs a query and returns its rows, every value as text.
	QueryText(ctx context.Context, sql string) ([][]sql.NullString, error)
}

// bodySegment is a run of SQL, or one fold step.
type bodySegment struct {
	sql  string
	fold *identifierFoldSpec
}

// splitBody cuts a body at its identifier fold directives. A directive that
// is not followed by its guard, or whose JSON does not parse, is refused: a
// fold that cannot run must not be skipped.
func splitBody(body string) ([]bodySegment, error) {
	if !strings.Contains(body, identifierFoldDirective) {
		return []bodySegment{{sql: body}}, nil
	}
	var out []bodySegment
	var cur strings.Builder
	lines := strings.SplitAfter(body, "\n")
	for i := 0; i < len(lines); i++ {
		line := lines[i]
		if !strings.HasPrefix(line, identifierFoldDirective) {
			cur.WriteString(line)
			continue
		}
		raw := strings.TrimSpace(strings.TrimPrefix(line, identifierFoldDirective))
		if i+1 >= len(lines) || strings.TrimSpace(lines[i+1]) != identifierFoldGuard {
			return nil, fmt.Errorf("identifier fold directive without its guard statement on the next line: the migration body is malformed")
		}
		var spec identifierFoldSpec
		if err := json.Unmarshal([]byte(raw), &spec); err != nil {
			return nil, fmt.Errorf("identifier fold directive: %w", err)
		}
		if err := spec.validate(); err != nil {
			return nil, err
		}
		out = append(out, bodySegment{sql: cur.String()}, bodySegment{fold: &spec})
		cur.Reset()
		i++ // the guard
	}
	out = append(out, bodySegment{sql: cur.String()})
	return out, nil
}

func (s *identifierFoldSpec) validate() error {
	where := s.Table + "." + s.Column
	switch {
	case s.V != 1:
		return fmt.Errorf("identifier fold of %s: directive version %d is newer than this applier understands — run the migration with a runtime built from the SDK the migration was generated for", where, s.V)
	case s.Select == "" || s.Update == "" || s.Key < 1:
		return fmt.Errorf("identifier fold of %s: the directive names no query, update or primary key", where)
	}
	for _, sc := range s.Scopes {
		for _, i := range sc {
			if i < 0 {
				return fmt.Errorf("identifier fold of %s: a unique scope names column %d", where, i)
			}
		}
	}
	return nil
}

// ExecBody runs a migration body through x, running every identifier fold
// step it carries in place (see the package comment above). A body without
// one is a single ExecScript call, exactly as before.
func ExecBody(ctx context.Context, x BodyExecer, body string) error {
	segs, err := splitBody(body)
	if err != nil {
		return err
	}
	for _, s := range segs {
		if s.fold != nil {
			if err := runIdentifierFold(ctx, x, s.fold); err != nil {
				return err
			}
			continue
		}
		if len(segs) > 1 && !hasStatement(s.sql) {
			continue // a comment-only run between steps (MySQL refuses an empty query)
		}
		if err := x.ExecScript(ctx, s.sql); err != nil {
			return err
		}
	}
	return nil
}

// hasStatement reports whether sql holds anything but white space and `--`
// comment lines.
func hasStatement(sql string) bool {
	for _, line := range strings.Split(sql, "\n") {
		t := strings.TrimSpace(line)
		if t != "" && !strings.HasPrefix(t, "--") {
			return true
		}
	}
	return false
}

// runIdentifierFold folds one column. It reads every row first and refuses —
// writing nothing — when two rows of one unique scope fold to the same value
// (that would merge two identities, a choice no migration makes on its own)
// or a folded value is longer than the column allows; only then does it write
// the canonical value of every row whose value changes. A value that folds to
// nothing is left as it is (lib/identfold.Lookup — the rule every lookup
// binds with). The refusal names rows by primary key only: the values are the
// kind of data a deploy log must not carry.
func runIdentifierFold(ctx context.Context, x BodyExecer, s *identifierFoldSpec) error {
	where := s.Table + "." + s.Column
	rows, err := x.QueryText(ctx, s.Select)
	if err != nil {
		return fmt.Errorf("identifier fold of %s: read the rows: %w", where, err)
	}
	type change struct {
		value string
		key   []any
	}
	var changes []change
	var tooLong []string
	groups := make([]map[string][]string, len(s.Scopes))
	for i := range groups {
		groups[i] = map[string][]string{}
	}
	for _, r := range rows {
		target := len(r) - 1
		if target < s.Key {
			return fmt.Errorf("identifier fold of %s: the query returned %d columns, fewer than the key and the value", where, len(r))
		}
		v := r[target]
		if !v.Valid {
			continue // NULL is no identifier and collides with nothing
		}
		key := make([]any, s.Key)
		keyText := make([]string, s.Key)
		for i := 0; i < s.Key; i++ {
			key[i], keyText[i] = r[i].String, r[i].String
		}
		label := "(" + strings.Join(keyText, ", ") + ")"
		folded := identfold.Lookup(v.String)
		if s.MaxLen > 0 && int32(utf8.RuneCountInString(folded)) > s.MaxLen {
			tooLong = append(tooLong, label)
		}
	scopes:
		for si, sc := range s.Scopes {
			var b strings.Builder
			for _, i := range sc {
				if i >= target || !r[i].Valid {
					continue scopes // a NULL in a unique key never collides
				}
				b.WriteString(strconv.Itoa(len(r[i].String)))
				b.WriteByte(':')
				b.WriteString(r[i].String)
			}
			b.WriteByte(0)
			b.WriteString(folded)
			k := b.String()
			groups[si][k] = append(groups[si][k], label)
		}
		if folded != v.String {
			changes = append(changes, change{value: folded, key: key})
		}
	}
	var collisions []string
	for _, g := range groups {
		for _, labels := range g {
			if len(labels) > 1 {
				collisions = append(collisions, strings.Join(labels, " and "))
			}
		}
	}
	if len(collisions) > 0 || len(tooLong) > 0 {
		sort.Strings(collisions)
		var msg strings.Builder
		fmt.Fprintf(&msg, "identifier fold of %s refused — nothing was changed:", where)
		if len(collisions) > 0 {
			fmt.Fprintf(&msg, "\n  %d group(s) of rows fold to one value within a unique key (rows by primary key): %s",
				len(collisions), strings.Join(capList(collisions), "; "))
		}
		if len(tooLong) > 0 {
			fmt.Fprintf(&msg, "\n  %d row(s) fold to a value longer than %d characters: %s",
				len(tooLong), s.MaxLen, strings.Join(capList(tooLong), ", "))
		}
		msg.WriteString("\n  why: the column becomes an identifier — every value is stored, and looked up, in its canonical form — so these rows would become one identity, or not fit; that is a choice for a person, never one the migration makes" +
			"\n  fix: settle the rows (rename one of each group, shorten the long ones) and deploy again, or decide the identifier_fold question custom: with SQL that does it right before the fold")
		return fmt.Errorf("%s", msg.String())
	}
	for _, c := range changes {
		n, err := x.Exec(ctx, s.Update, append([]any{c.value}, c.key...)...)
		if err != nil {
			return fmt.Errorf("identifier fold of %s: write the canonical value of row (%v): %w", where, c.key, err)
		}
		// A key that does not read back as it was written (a driver's own
		// text of a timestamp) addresses no row: the value would stay as
		// it was, unreachable by every lookup, under an applied migration.
		if n != 1 {
			return fmt.Errorf("identifier fold of %s: row (%v), read a moment ago, was not updated by its primary key (%d rows changed) — nothing is applied; decide the identifier_fold question custom: with SQL that folds the column", where, c.key, n)
		}
	}
	return nil
}

func capList(items []string) []string {
	if len(items) <= foldReportLimit {
		return items
	}
	return append(items[:foldReportLimit:foldReportLimit], fmt.Sprintf("… and %d more", len(items)-foldReportLimit))
}

// SQLConnBody adapts one database/sql connection (MySQL, SQLite) to
// [BodyExecer].
type SQLConnBody struct{ Conn *sql.Conn }

func (b SQLConnBody) ExecScript(ctx context.Context, q string) error {
	_, err := b.Conn.ExecContext(ctx, q)
	return err
}

func (b SQLConnBody) Exec(ctx context.Context, q string, args ...any) (int64, error) {
	res, err := b.Conn.ExecContext(ctx, q, args...)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

func (b SQLConnBody) QueryText(ctx context.Context, q string) ([][]sql.NullString, error) {
	rows, err := b.Conn.QueryContext(ctx, q)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	cols, err := rows.Columns()
	if err != nil {
		return nil, err
	}
	var out [][]sql.NullString
	for rows.Next() {
		row := make([]sql.NullString, len(cols))
		dst := make([]any, len(cols))
		for i := range row {
			dst[i] = &row[i]
		}
		if err := rows.Scan(dst...); err != nil {
			return nil, err
		}
		out = append(out, row)
	}
	return out, rows.Err()
}
