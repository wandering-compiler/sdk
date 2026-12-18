// Package fingerprint computes a deterministic hash of a target
// database's schema state. The hash is the input to the
// drift-detection check: w17migrate computes the
// current target fingerprint before applying each migration and
// compares against the migration's `expected_pre_fingerprint`
// header.
//
// **Scope.** Relational dialects only (postgres / mysql / sqlite).
// KV / QUEUE / S3 are schemaless; the bookkeeping store IS the
// schema state, and is already covered by AppliedHead. Drift
// detection there is conceptually different (data drift, not
// schema drift) and out of scope here.
//
// **Algorithm.** Query information_schema (or pg_catalog /
// sqlite_master per dialect) for tables + columns; canonicalise
// to a text representation (sorted by name, normalised types);
// sha256. The text format is dialect-agnostic so callers can
// compare across compile-time and apply-time produced
// fingerprints byte-for-byte.
//
// **What's covered.** Tables (excluding the w17_migrations
// bookkeeping table itself) + their columns: name, data type,
// nullable, default. Indexes + foreign-key constraints are
// out of MVP scope — they're high-signal but require more
// canonicalisation work (pg's `indexdef` vs mysql's
// `SHOW INDEXES` differ; FK metadata lives in different
// information_schema views per dialect). Adding them later is
// a per-dialect extension to the same Format.
//
// **Partial coverage, not a stub.** This package is the
// apply-side fingerprinting half of drift detection. The comparison in
// w17migrate is LIVE: `checkPreFingerprint` extracts the real
// schema and REFUSES the migration on a mismatch. What is still
// missing is the compile-side half — console emitting a real
// `expected_pre_fingerprint` from its IR or shadow DBs. Until it
// does, console writes `FAKE_<hex>` placeholders (see the
// decorate package) and the check skips those, so drift is
// caught for every migration that carries a real expectation and
// for no other.
//
// ⚠️ This comment used to say the comparison was "intentionally
// stubbed to always-pass". That stopped being true when the
// enforcement landed, and the stale version is the dangerous
// direction: a reader who believes it treats a genuine drift
// refusal as scaffolding and reaches for the check instead of
// the drift.
package fingerprint

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"fmt"
	"sort"
	"strings"
)

// Schema is the canonical in-memory representation an extractor
// produces before hashing. Tables are sorted by name; per-table
// columns are sorted by name. Format() emits a deterministic
// text serialisation; FingerprintHex hashes it.
type Schema struct {
	Tables []Table
}

// Table is one table's contribution to the fingerprint.
type Table struct {
	Name    string
	Columns []Column
}

// Column carries the per-column attributes that go into the
// fingerprint.
//
// Generated and Identity ride only the OBSERVATION: a
// GENERATED column stores its generation expression where a DEFAULT would sit
// (pg_attrdef), and an IDENTITY column is a property with no default row at
// all — read without these flags, the one is a phantom default and the other
// is invisible. Format() deliberately does NOT serialise them: stored
// fingerprints were computed without, and a different input silently
// invalidates every one of them.
type Column struct {
	Name     string
	DataType string
	Nullable bool
	Default  string // empty when no default; a GENERATED column's generation expression
	// Generated reports `attgenerated <> ''` — Default then holds the
	// GENERATION expression, not a default.
	Generated bool
	// Identity reports `attidentity <> ''` — the column self-generates and
	// carries no pg_attrdef row.
	Identity bool
	// IdentityAlways reports `attidentity = 'a'`: GENERATED ALWAYS, which
	// refuses an explicit value, where the emitter writes BY DEFAULT.
	IdentityAlways bool
	// GeneratedVirtual reports `attgenerated = 'v'` (PostgreSQL 18): a
	// VIRTUAL generated column, where the emitter writes STORED.
	GeneratedVirtual bool
	// NotNullNotValid reports a PostgreSQL 18 `NOT NULL … NOT VALID`
	// constraint on the column: Nullable is false (attnotnull), yet existing
	// rows may hold NULL.
	NotNullNotValid bool
}

// Format produces the canonical text representation of the
// schema. Sorted, line-per-table, line-per-column.
//
//	TABLE "<table>"
//	COLUMN "<col>" "<type>" <null|notnull>[ default="<value>"]
//	COLUMN ...
//	TABLE "<next>"
//	...
//
// Every user-supplied field (table/column name, type, default) is
// %q-quoted so the serialisation is INJECTIVE: a name or default
// containing a newline / space / quote can't be rearranged to forge a
// different schema that hashes the same (the null/notnull token is a
// fixed enum, not user data, so it stays bare).
func (s Schema) Format() string {
	tables := make([]Table, len(s.Tables))
	copy(tables, s.Tables)
	sort.Slice(tables, func(i, j int) bool {
		return tables[i].Name < tables[j].Name
	})

	var b strings.Builder
	for _, t := range tables {
		fmt.Fprintf(&b, "TABLE %q\n", t.Name)
		cols := make([]Column, len(t.Columns))
		copy(cols, t.Columns)
		sort.Slice(cols, func(i, j int) bool {
			return cols[i].Name < cols[j].Name
		})
		for _, c := range cols {
			null := "notnull"
			if c.Nullable {
				null = "null"
			}
			fmt.Fprintf(&b, "COLUMN %q %q %s", c.Name, c.DataType, null)
			if c.Default != "" {
				fmt.Fprintf(&b, " default=%q", c.Default)
			}
			b.WriteByte('\n')
		}
	}
	return b.String()
}

// FingerprintHex returns the hex-encoded sha256 of the schema's
// Format() output. The same input produces the same hex
// regardless of dialect — fixture-matrix tests can compare
// fingerprints across PG / MySQL / SQLite extractor outputs to
// catch divergence in canonicalisation.
func (s Schema) FingerprintHex() string {
	sum := sha256.Sum256([]byte(s.Format()))
	return hex.EncodeToString(sum[:])
}

// excludedTables lists the bookkeeping tables
// fingerprinting must skip — they're an artifact of the
// migrator itself, not the user's schema, and re-applying a
// migration changes their content (the per-version row in
// w17_migrations) without representing a real schema drift.
// w17_gc is the uploaded-file release queue the file GC's triggers write
// (lib/filegc): compiler-owned, created by the migration that first needs
// it and never dropped, so it is not part of the project's schema either.
var excludedTables = map[string]struct{}{
	"w17_migrations": {},
	"w17_gc":         {},
}

// shouldExclude reports whether `table` is on the bookkeeping
// exclusion list.
func shouldExclude(table string) bool {
	_, ok := excludedTables[table]
	return ok
}

// dbQuery is the *sql.DB.QueryContext signature in interface
// form so per-dialect extractors can be unit-tested with a
// mock.
type dbQuery interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}
