package migrate

import (
	"fmt"
	"regexp"
)

// A rendered seed ends each table it fills with a statement that moves the
// table's IDENTITY sequence past the ids the seed pinned:
//
//	SELECT setval(seq, GREATEST(MAX(id), 1), has_rows)
//	FROM pg_get_serial_sequence($1, $2) AS seq WHERE seq IS NOT NULL
//
// Set unconditionally, that statement can LOWER the sequence. MAX(id) sees
// committed rows only, while the sequence has also handed out the ids of rows
// other sessions inserted and have not committed yet; a seed running beside a
// live application wound the sequence back below such an id, and once that
// row committed the application's next insert was given the same id again
// and failed on its primary key.
//
// The rendered bytes are part of every project's committed seeds (and of the
// render its CI compares them with), so the statement is not changed where it
// is rendered. The applier recognises it instead and runs the guarded form,
// GuardedIdentitySyncSQL, with the same arguments.

// renderedIdentitySync matches the identity sync a rendered seed carries,
// capturing the column (1) and the table, once in MAX (2) and once in COUNT
// (3). Identifiers are matched as the renderer quotes them: double-quoted,
// with a doubled quote inside, optionally schema-qualified.
var renderedIdentitySync = regexp.MustCompile(`^\s*SELECT\s+setval\(\s*seq\s*,\s*` +
	`GREATEST\(\s*\(\s*SELECT\s+COALESCE\(\s*MAX\(\s*(` + quotedIdent + `)\s*\)\s*,\s*0\s*\)\s+FROM\s+(` + tableRef + `)\s*\)\s*,\s*1\s*\)\s*,\s*` +
	`\(\s*SELECT\s+COUNT\(\s*\*\s*\)\s*>\s*0\s+FROM\s+(` + tableRef + `)\s*\)\s*` +
	`\)\s+FROM\s+pg_get_serial_sequence\(\s*\$1\s*,\s*\$2\s*\)\s+AS\s+seq\s+WHERE\s+seq\s+IS\s+NOT\s+NULL\s*;?\s*$`)

const (
	quotedIdent = `"(?:[^"]|"")+"`
	tableRef    = quotedIdent + `(?:\.` + quotedIdent + `)?`
)

// SeedStatementSQL is the SQL a seed executes for one rendered statement:
// the statement itself, except for an unguarded identity-sequence sync,
// which is replaced by GuardedIdentitySyncSQL for the same table and column.
// Its arguments ($1 the table, $2 the column) are unchanged.
func SeedStatementSQL(sql string) string {
	m := renderedIdentitySync.FindStringSubmatch(sql)
	if m == nil || m[2] != m[3] {
		return sql
	}
	return GuardedIdentitySyncSQL(m[1], m[2])
}

// GuardedIdentitySyncSQL moves the sequence behind one IDENTITY column past
// the largest value its table holds, and never below a value the sequence
// has handed out. column and table are already quoted identifiers (table
// possibly schema-qualified); $1 is the table as pg_get_serial_sequence reads
// it, $2 the column.
//
// The setval runs only when the table's MAX is above what the sequence last
// returned. pg_sequence_last_value is NULL for a sequence that has handed out
// nothing yet, and then the floor rules: an empty table keeps a first id of
// 1, a seeded one continues after its MAX.
//
// It is NULL as well, since PostgreSQL 17, for a role without SELECT or
// USAGE on the sequence — where 16 refused the call. Read as "never called"
// that would set the sequence to MAX unguarded, so the privilege is checked
// first and a role lacking it is refused with the grant it needs.
//
// One window remains: the WHERE reads the sequence, then setval writes MAX,
// so nextvals in between that carry the sequence past MAX are lowered back to
// it. It needs several inserts inside one statement's execution, on a table
// whose MAX is already above everything the sequence handed out.
func GuardedIdentitySyncSQL(column, table string) string {
	return fmt.Sprintf(`SELECT setval(seq, GREATEST(m.max_id, 1), m.has_rows)
		FROM pg_get_serial_sequence($1, $2) AS seq,
		LATERAL (SELECT COALESCE(MAX(%s), 0) AS max_id, COUNT(*) > 0 AS has_rows FROM %s) AS m
		WHERE seq IS NOT NULL
		  AND CASE
		      WHEN NOT has_sequence_privilege(seq, 'SELECT, USAGE')
		        THEN ('the fixtures'' identity sync needs to read sequence ' || seq || ': GRANT USAGE ON SEQUENCE '
		              || seq || ' TO ' || quote_ident(current_user))::int IS NULL
		      WHEN pg_sequence_last_value(seq::regclass) IS NULL THEN true
		      ELSE m.max_id > pg_sequence_last_value(seq::regclass)
		      END`,
		column, table)
}
