package filegc

import (
	"fmt"
	"strings"
)

// dialect is the SQL a run speaks on one dialect. Times are the database's
// own clock — the clock the trigger stamped released_at with — so a skew
// between the application host and the database cannot make a row due early.
type dialect struct {
	quote func(string) string
	// ph is the n-th (1-based) placeholder.
	ph func(n int) string
	// now is the current UTC time in released_at's representation.
	now string
	// dueBefore is the condition "released_at is at least <placeholder>
	// microseconds ago".
	dueBefore func(ph string) string
	// ageUS is how long ago released_at was, in whole microseconds.
	ageUS string
}

// MaxAttempts caps w17_gc.attempts: a row whose store stays down for months
// keeps a readable count instead of one that only ever grows.
const MaxAttempts = 10000

func dialectOf(d Dialect) *dialect {
	switch d {
	case Postgres:
		return &dialect{
			quote: dquote,
			ph:    func(n int) string { return fmt.Sprintf("$%d", n) },
			now:   "now()",
			dueBefore: func(ph string) string {
				return "released_at <= now() - (" + ph + "::bigint * interval '1 microsecond')"
			},
			ageUS: "(EXTRACT(EPOCH FROM (now() - released_at)) * 1000000)::bigint",
		}
	case MySQL:
		return &dialect{
			quote:     func(s string) string { return "`" + strings.ReplaceAll(s, "`", "``") + "`" },
			ph:        func(int) string { return "?" },
			now:       "UTC_TIMESTAMP(6)",
			dueBefore: func(ph string) string { return "released_at <= UTC_TIMESTAMP(6) - INTERVAL " + ph + " MICROSECOND" },
			ageUS:     "TIMESTAMPDIFF(MICROSECOND, released_at, UTC_TIMESTAMP(6))",
		}
	case SQLite:
		return &dialect{
			quote: dquote,
			ph:    func(int) string { return "?" },
			now:   SQLiteNow,
			dueBefore: func(ph string) string {
				return "released_at <= strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-' || (" + ph + " / 1000000.0) || ' seconds')"
			},
			ageUS: "CAST((julianday('now') - julianday(released_at)) * 86400000000.0 AS INTEGER)",
		}
	}
	return nil
}

// SQLiteNow is released_at's representation on SQLite: UTC, milliseconds,
// fixed width, so text order is time order.
const SQLiteNow = "strftime('%Y-%m-%dT%H:%M:%fZ', 'now')"

func dquote(s string) string { return `"` + strings.ReplaceAll(s, `"`, `""`) + `"` }

func (d *dialect) table(c Column) string {
	if c.Schema == "" {
		return d.quote(c.Table)
	}
	return d.quote(c.Schema) + "." + d.quote(c.Table)
}

func (d *dialect) dueQuery(limit int) string {
	return fmt.Sprintf("SELECT id, object_key FROM %s WHERE processed_at IS NULL AND store = %s AND table_name = %s AND column_name = %s AND id > %s AND %s ORDER BY id LIMIT %d",
		d.quote(Table), d.ph(1), d.ph(2), d.ph(3), d.ph(4), d.dueBefore(d.ph(5)), limit)
}

func (d *dialect) refQuery(c Column) string {
	return fmt.Sprintf("SELECT 1 FROM %s WHERE %s = %s LIMIT 1", d.table(c), d.quote(c.Column), d.ph(1))
}

// markQuery decides a pending row; a row another run decided first is left
// as it decided it.
func (d *dialect) markQuery() string {
	return fmt.Sprintf("UPDATE %s SET processed_at = %s, outcome = %s, last_error = COALESCE(%s, last_error) WHERE id = %s AND processed_at IS NULL",
		d.quote(Table), d.now, d.ph(1), d.ph(2), d.ph(3))
}

func (d *dialect) failQuery() string {
	return fmt.Sprintf("UPDATE %s SET attempts = CASE WHEN attempts < %d THEN attempts + 1 ELSE attempts END, last_error = %s WHERE id = %s AND processed_at IS NULL",
		d.quote(Table), MaxAttempts, d.ph(1), d.ph(2))
}

// releasesQuery reads every release of one handle on one store — the field
// that released it and how long ago — through the queue's (store,
// object_key) index.
func (d *dialect) releasesQuery() string {
	return fmt.Sprintf("SELECT table_name, column_name, %s FROM %s WHERE store = %s AND object_key = %s",
		d.ageUS, d.quote(Table), d.ph(1), d.ph(2))
}

func (d *dialect) pendingQuery() string {
	return fmt.Sprintf("SELECT store, table_name, column_name, COUNT(*) FROM %s WHERE processed_at IS NULL GROUP BY store, table_name, column_name", d.quote(Table))
}
