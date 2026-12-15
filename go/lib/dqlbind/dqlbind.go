// Package dqlbind provides runtime SQL helpers for dialects
// that don't support array-typed bindings (MySQL, SQLite). The
// codegen wraps `IN (:<repeated_field>)` clauses with a
// single `?` placeholder at codegen time; at runtime the
// generated body slices the request field into N values, calls
// [ExpandIn] to rewrite `IN (?)` into `IN (?, ?, …)` with N
// placeholders, and passes the per-element args alongside.
//
// PG bundles do NOT use this — they take the `= ANY($N)` shape
// and bind the slice itself, which pgx sends as an array. The dispatch happens in
// the storage codegen based on the
// per-method dialect.
//
// # Compatibility
//
// This package is runtime support for generated code and carries no
// compatibility promise: its API may change in any release, as
// core/grpcerr/gen's does. Hand-written code does not import it; see
// "What carries a compatibility promise" in the SDK's go/README.md.
package dqlbind

import (
	"errors"
	"fmt"
	"strconv"
	"strings"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// ExpandIn rewrites the `occurrence`-th `?` placeholder in
// `sql` (1-indexed, counting from the start of the string)
// into `(?, ?, …)` with `n` placeholders. The expansion
// REPLACES the original `?` directly — callers must wrap
// the placeholder in parens themselves (the DQL `IN (...)`
// shape always emits `IN (?)`, so the surrounding parens
// stay intact and the result reads `IN (?, ?, ?)`).
//
// `n=0` rewrites to [EmptyList], a subquery that returns no
// rows, because empty `IN ()` is a SQL syntax error in MySQL.
// It used to be `NULL`, which is right for `x IN (NULL)` only by
// accident: that predicate is UNKNOWN, not false, so its
// negation is UNKNOWN too, and `x NOT IN (NULL)` (or `NOT (x IN
// (NULL))`) matched no rows where an empty exclusion list must
// exclude nothing. Against an empty subquery `IN` is FALSE and
// `NOT IN` is TRUE for every row, including a NULL `x`, on both
// MySQL and SQLite. The caller should still pass zero args.
//
// Behaviour:
//
//   - n > 0 and the n-th `?` is found → replace with
//     `?, ?, ?` (n times, comma-separated, no surrounding
//     parens).
//   - n == 0 → replace with [EmptyList] (empty-list semantic).
//   - the n-th `?` doesn't exist → return sql unchanged
//     (caller passed the wrong index; deferred to the
//     SQL driver to surface a "wrong number of args"
//     error rather than silent corruption).
//
// The list length is not checked here; [ExpandInChecked] refuses
// a statement that would bind more values than every supported
// database accepts, before building it.
//
// `occurrence` is 1-indexed to match the codegen convention
// (`arrayBindIdx` is the 1-indexed position in the binding
// list AND the 1-indexed `?` PLACEHOLDER in the emitted SQL —
// MySQL/SQLite walkers emit one `?` per binding).
//
// A `?` inside a single-quoted string literal is NOT a
// placeholder and is not counted (see [scanSQL]). The doc here
// used to say the opposite — "no current DQL surface produces a
// literal `?`", so counting `?` bytes was safe and "the
// generator catches that mismatch upstream". Both halves were
// false: walker.emitLiteral inlines DQL string literals
// verbatim, the DQL lexer admits `?` inside them, no generator
// check counts placeholders against bindings, and a live run
// proved the consequence — `WHERE note = 'why?' AND b IN
// (:l1) AND c IN (:l2)` expanded the two lists onto each other's
// placeholders with a matching arg count, and real SQLite
// returned the wrong row with no error.
func ExpandIn(sql string, occurrence int, n int) string {
	if occurrence < 1 {
		return sql
	}
	idx := nthPlaceholder(sql, occurrence)
	if idx < 0 {
		return sql
	}
	if n == 0 {
		return sql[:idx] + EmptyList + sql[idx+1:]
	}
	if n == 1 {
		return sql
	}
	var b strings.Builder
	b.Grow(len(sql) + (n-1)*3)
	b.WriteString(sql[:idx])
	b.WriteString("?")
	for i := 1; i < n; i++ {
		b.WriteString(", ?")
	}
	b.WriteString(sql[idx+1:])
	return b.String()
}

// EmptyList is what [ExpandIn] writes for an empty list: a subquery that
// returns no rows, valid on MySQL and SQLite. A constant — no caller data.
const EmptyList = "SELECT NULL FROM (SELECT 1) AS w17_empty_list WHERE 1 = 0"

// MaxPlaceholders is the most bind parameters one expanded statement may
// carry: SQLite's default limit, the lowest of the supported databases
// (MySQL and PostgreSQL accept 65 535). A list that takes a statement past
// it fails in the driver, after the statement was built, as an error that
// reads like a server fault; the Checked expansions refuse it first, with
// [ErrTooManyValues].
const MaxPlaceholders = 32766

// ErrTooManyValues reports a request whose lists would make a statement bind
// more values than [MaxPlaceholders]. It is the caller's request that is too
// large, not a server fault; the generated error mapping answers it as an
// invalid argument.
var ErrTooManyValues = errors.New("dqlbind: the request carries more values than one statement can bind")

// ExpandInChecked is [ExpandIn] that refuses, with [ErrTooManyValues] and
// before allocating anything, an expansion that would leave the statement
// with more than [MaxPlaceholders] placeholders. Placeholders already in sql
// count, so expanding several lists into one statement is bounded as a whole.
func ExpandInChecked(sql string, occurrence int, n int) (string, error) {
	if n > 1 {
		if total := countQM(sql) - 1 + n; total > MaxPlaceholders {
			return "", tooMany(total)
		}
	}
	return ExpandIn(sql, occurrence, n), nil
}

// ExpandValuesQMChecked is [ExpandValuesQM] with the [ExpandInChecked]
// bound: n rows of tupleSize placeholders, plus any outside the tuple.
func ExpandValuesQMChecked(sql string, tupleSize, n int) (string, error) {
	if n > 1 && tupleSize > 0 {
		if total := countQM(sql) + (n-1)*tupleSize; total > MaxPlaceholders {
			return "", tooMany(total)
		}
	}
	return ExpandValuesQM(sql, tupleSize, n), nil
}

// ExpandValuesPGChecked is [ExpandValuesPG] with the [ExpandInChecked]
// bound, counted on the highest `$k` the expanded statement would carry.
func ExpandValuesPGChecked(sql string, tupleSize, n int) (string, error) {
	if n > 1 && tupleSize > 0 {
		if total := maxPG(sql) + (n-1)*tupleSize; total > MaxPlaceholders {
			return "", tooMany(total)
		}
	}
	return ExpandValuesPG(sql, tupleSize, n), nil
}

func tooMany(total int) error {
	return fmt.Errorf("%w: %d placeholders, at most %d", ErrTooManyValues, total, MaxPlaceholders)
}

// countQM counts the `?` placeholders outside string literals.
func countQM(sql string) int {
	n := 0
	scanSQL(sql, func(_ int, c byte, code bool) bool {
		if code && c == '?' {
			n++
		}
		return true
	})
	return n
}

// maxPG returns the highest `$k` outside string literals.
func maxPG(sql string) int {
	hi := 0
	cur, in := 0, false
	scanSQL(sql, func(_ int, c byte, code bool) bool {
		switch {
		case in && code && c >= '0' && c <= '9':
			if cur < MaxPlaceholders*2 {
				cur = cur*10 + int(c-'0')
			}
			return true
		case in:
			if cur > hi {
				hi = cur
			}
			in = false
		}
		if code && c == '$' {
			in, cur = true, 0
		}
		return true
	})
	if in && cur > hi {
		hi = cur
	}
	return hi
}

// ExpandValuesPG clones the single `VALUES ( ... )` tuple in
// `sql` into `n` cloned tuples with renumbered PG placeholders.
// Used by the multi-row INSERT codegen path on PG:
//
//	INSERT INTO t (a, b, c) VALUES ($1, $2, $3) RETURNING id
//
// for n=3 becomes
//
//	INSERT INTO t (a, b, c)
//	VALUES ($1, $2, $3), ($4, $5, $6), ($7, $8, $9)
//	RETURNING id
//
// `tupleSize` is the placeholder count inside the original
// tuple (codegen knows this from the bindings list and passes
// it in — the helper trusts the caller). All placeholders in
// `sql` must sit inside the VALUES tuple; codegen guarantees
// that for multi-row INSERT (RETURNING uses column refs, not
// param placeholders).
//
// Behaviour:
//
//   - n <= 1 returns sql unchanged. Codegen short-circuits
//     n == 0 (no-row INSERT is a no-op; the caller returns an
//     empty response before invoking the helper). n == 1
//     reduces to the regular single-row INSERT shape.
//   - No `VALUES (` found → returns sql unchanged. Should not
//     happen in practice (codegen-emitted SQL always has the
//     clause); the silent passthrough keeps the helper
//     defensive without raising at runtime.
//
// PG-only: see [ExpandValuesQM] for the MySQL / SQLite
// `?`-placeholder variant.
func ExpandValuesPG(sql string, tupleSize, n int) string {
	if n <= 1 || tupleSize <= 0 {
		return sql
	}
	tupleStart, tupleEnd, ok := findValuesTuple(sql)
	if !ok {
		return sql
	}
	tuple := sql[tupleStart : tupleEnd+1]
	// Every cloned tuple is renumbered straight into b: one allocation for
	// the statement, not one more per row. The size is an upper bound — each
	// `$k` of a clone can grow to as many digits as the highest index has.
	digits := 1
	for v := n * tupleSize; v >= 10; v /= 10 {
		digits++
	}
	var b strings.Builder
	b.Grow(len(sql) + (n-1)*(len(tuple)+2+strings.Count(tuple, "$")*digits))
	b.WriteString(sql[:tupleStart])
	b.WriteString(tuple)
	for i := 1; i < n; i++ {
		b.WriteString(", ")
		appendRenumberedPG(&b, tuple, i*tupleSize)
	}
	b.WriteString(sql[tupleEnd+1:])
	return b.String()
}

// ExpandValuesQM is [ExpandValuesPG]'s MySQL / SQLite
// counterpart — clones the single VALUES tuple `n` times. No
// renumbering needed because `?` placeholders are positional
// (the binding order is the iteration order, which codegen
// maintains in the args slice).
//
//	INSERT INTO t (a, b, c) VALUES (?, ?, ?) RETURNING id
//
// for n=3 becomes
//
//	INSERT INTO t (a, b, c)
//	VALUES (?, ?, ?), (?, ?, ?), (?, ?, ?)
//	RETURNING id
//
// `tupleSize` is accepted for symmetry with [ExpandValuesPG]
// (and as a sanity guard — when zero / negative the helper
// returns sql unchanged, matching the PG behaviour).
//
// Behaviour:
//   - n <= 1 or tupleSize <= 0 → sql unchanged.
//   - No `VALUES (` found → sql unchanged.
func ExpandValuesQM(sql string, tupleSize, n int) string {
	if n <= 1 || tupleSize <= 0 {
		return sql
	}
	tupleStart, tupleEnd, ok := findValuesTuple(sql)
	if !ok {
		return sql
	}
	tuple := sql[tupleStart : tupleEnd+1]
	var b strings.Builder
	b.Grow(len(sql) + (n-1)*len(tuple))
	b.WriteString(sql[:tupleStart])
	b.WriteString(tuple)
	for i := 1; i < n; i++ {
		b.WriteString(", ")
		b.WriteString(tuple)
	}
	b.WriteString(sql[tupleEnd+1:])
	return b.String()
}

// scanSQL walks `sql` byte by byte, in order, calling `fn` with each
// byte's index, its value, and whether it is CODE — i.e. sits OUTSIDE a
// single-quoted SQL string literal. Returning false from `fn` stops the
// walk. The delimiting quotes themselves report code=false: they belong
// to the literal, and no scanner in this package looks for them.
//
// THE RULE OF THIS FILE. Every byte-level scan here goes through this
// function. Three scanners in this package answer some form of "where is
// the n-th X in the emitted SQL", and each one used to re-derive the walk
// for itself; only findValuesTuple ever learned that a string literal is
// not code. The other two shipped blind, and this is what that cost once
// the walker started INLINING DQL string literals verbatim into the
// emitted SQL (walker.emitLiteral,
// LITERAL_KIND_STRING):
//
//   - a `?` inside a literal (`WHERE note = 'why?'`) shifted every
//     [ExpandIn] occurrence count on MySQL / SQLite. Live-proven: two IN
//     lists expanded onto each other's placeholders, arg count still
//     matched, and real SQLite returned a DIFFERENT ROW. No error.
//   - a `$<digit>` inside a literal (`note = 'fee $2 extra'`) was
//     renumbered by the PG renumbering into every cloned VALUES tuple, so a
//     multi-row INSERT STORED a different string in rows 2..n. No error.
//
// A fourth scanner must not be writable blind: add it here, not next to
// here. What "not code" means is deliberately narrow — single-quoted
// string literals, with SQL's doubled-quote escape — because that is
// exactly what the emitter produces: walker.emitLiteral doubles every
// embedded quote (and, on dialects that treat `\` as an escape, every
// backslash) before writing the literal, so a lone `\'` never reaches this
// scan; identifiers are proto-derived (`[a-z0-9_]`) and can carry neither
// `?` nor `$N`; and no emit path writes dollar-quoted bodies or SQL
// comments.
func scanSQL(sql string, fn func(i int, c byte, code bool) bool) {
	inStr := false
	for i := 0; i < len(sql); i++ {
		c := sql[i]
		switch {
		case !inStr && c == '\'':
			inStr = true
		case inStr && c == '\'':
			// A doubled quote ('') is an escaped quote, not the end of
			// the literal: report both bytes and stay inside.
			if i+1 < len(sql) && sql[i+1] == '\'' {
				if !fn(i, c, false) {
					return
				}
				i++
				if !fn(i, sql[i], false) {
					return
				}
				continue
			}
			inStr = false
		}
		if !fn(i, c, !inStr && c != '\'') {
			return
		}
	}
}

// findValuesTuple locates the open paren of the first `VALUES
// (` clause and its matching close paren, returning the byte
// indices of `(` and `)` inclusive. The detector walks paren
// depth so subqueries inside the tuple don't trip the
// matcher. Returns ok=false when no VALUES tuple is found.
//
// Both halves run over [scanSQL]'s code bytes: parens inside a string
// literal are not tuple boundaries (`'a)b'`), and neither is
// a `VALUES (` written inside one.
func findValuesTuple(sql string) (start, end int, ok bool) {
	const marker = "VALUES ("
	depth := 0
	skipTo := -1
	scanSQL(sql, func(i int, c byte, code bool) bool {
		if !code || i < skipTo {
			return true
		}
		if depth == 0 {
			if c == 'V' && strings.HasPrefix(sql[i:], marker) {
				start = i + len(marker) - 1 // index of the `(`
				depth = 1
				skipTo = start + 1 // don't re-count that paren
			}
			return true
		}
		switch c {
		case '(':
			depth++
		case ')':
			depth--
			if depth == 0 {
				end = i
				ok = true
				return false
			}
		}
		return true
	})
	if !ok {
		return 0, 0, false
	}
	return start, end, true
}

// appendRenumberedPG writes `tuple` into b with every `$<digits>`
// placeholder shifted by `offset`. Non-placeholder content
// (commas, identifiers, function calls) passes through
// verbatim — INCLUDING a `$<digits>` inside a string literal,
// which is data the statement stores, not a placeholder
// (see [scanSQL]).
func appendRenumberedPG(b *strings.Builder, tuple string, offset int) {
	var num [20]byte
	skipTo := -1
	scanSQL(tuple, func(i int, c byte, code bool) bool {
		if i < skipTo {
			return true
		}
		if code && c == '$' && i+1 < len(tuple) && isDigit(tuple[i+1]) {
			// The digit run cannot cross into a literal (a digit is not a
			// quote), so reading ahead here stays inside code.
			j := i + 1
			for j < len(tuple) && isDigit(tuple[j]) {
				j++
			}
			n, _ := strconv.Atoi(tuple[i+1 : j])
			b.WriteByte('$')
			b.Write(strconv.AppendInt(num[:0], int64(n+offset), 10))
			skipTo = j
			return true
		}
		b.WriteByte(c)
		return true
	})
}

func isDigit(c byte) bool { return c >= '0' && c <= '9' }

// nthPlaceholder returns the byte index of the `n`-th `?`
// PLACEHOLDER in `s` (1-indexed), or -1 if there are fewer than
// `n`. A `?` inside a string literal is data, not a placeholder,
// and is skipped — the driver does not bind it either, so this is
// the same counting the driver does (see [scanSQL]).
func nthPlaceholder(s string, n int) int {
	if n < 1 {
		return -1
	}
	idx := -1
	count := 0
	scanSQL(s, func(i int, c byte, code bool) bool {
		if !code || c != '?' {
			return true
		}
		count++
		if count == n {
			idx = i
			return false
		}
		return true
	})
	return idx
}

// Bytes returns a NON-NIL byte slice, so an empty `bytes` value binds as
// the empty SQL value rather than as NULL.
//
// Arr's problem, one type over, and reachable the same way: proto3 has no
// presence for `bytes`, so an empty payload arrives as a nil slice — which
// the driver sends as NULL, and a NOT NULL `bytea` column refuses. The console's
// deploy registry hit it on the first EMPTY fixture pushed: a fixture with no
// rows marshals to zero bytes, the map store stores it happily, and the write
// failed with a constraint violation naming nothing the operator wrote.
//
// It composes with [NullIfEmpty] rather than fighting it: that helper nulls on
// LENGTH, so a nullable column still stores NULL for an empty value and only a
// NOT NULL one gets the empty payload.
func Bytes(b []byte) []byte {
	if b == nil {
		return []byte{}
	}
	return b
}

// Arr returns a NON-NIL slice, so an empty repeated value binds as the
// empty SQL array rather than as NULL.
//
// The driver is where the difference is decided: it sends a nil slice
// as NULL and an empty one as the empty array `{}`. A repeated
// COLUMN is declared NOT NULL — the model says "always a list, possibly
// empty" — so an empty list would fail the constraint instead of storing
// `{}`. And there is nothing the caller can do about it from the proto
// side: proto3 repeated fields have no presence, so an empty list and an
// absent one arrive identically as nil on the server.
//
// It is applied to every array binding, filters included, rather than
// only to writes. A filter binds `col = ANY($1)`, where NULL and `{}`
// both match no rows, so the coercion changes nothing there — and one
// rule ("a repeated binding is an array, never NULL") is worth more than
// a second emit path that has to know which side of the statement it is
// on.
func Arr[T any](s []T) []T {
	if s == nil {
		return []T{}
	}
	return s
}

// NullIfEmpty returns `nil` when `v` carries a zero-length
// payload, otherwise returns `v` unchanged. The codegen wraps
// SQL bindings for `(w17.field).null = true` scalar fields
// with this helper so proto3 zero values route to SQL NULL:
//   - empty string `""` on a nullable UUID column would land
//     as `invalid input syntax for type uuid: ""` on PG
//   - empty `[]byte{}` on a nullable JSONB / bytea column
//     would land as a zero-length blob rather than NULL,
//     breaking the conventional "field unset = NULL" semantic
//
// Generic `any` parameter keeps one binding emit shape across
// kinds; the type switch routes per runtime type. Untyped nil
// is what the driver translates to SQL NULL — typed nil pointers
// go through reflect and break the cast on UUID columns.
func NullIfEmpty(v any) any {
	switch x := v.(type) {
	case string:
		if x == "" {
			return nil
		}
	case []byte:
		if len(x) == 0 {
			return nil
		}
	}
	return v
}

// EnumFieldOrNull routes a proto3-optional enum param binding to SQL NULL
// when the field is unset, and to its int32 value when set.
//
// It exists for `?` skip-on-null filters. Generated enums are
// `type Foo int32`, so the value form `int32(req.GetX())` yields 0 —
// the UNSPECIFIED sentinel — for an unset field, and `col = 0` matches
// no row while the guard's `OR $1 IS NULL` never fires. The result is
// an empty list with no error, which a caller cannot tell from
// "nothing matched".
//
// NullIfEmpty cannot do this job: its type switch covers string and
// []byte only, so an int32 zero passes through unchanged. Widening it
// to nil every numeric zero would be wrong — 0 is an ordinary value
// for an int column, and only presence says whether it was meant.
// It takes the PARENT message plus a field name rather than the `*Enum`
// pointer the generated struct exposes — `req` for a top-level param,
// `req.GetFilter()` for `:filter.status_exact`. Reading that pointer
// means emitting `req.GetFilter().StatusExact`, and a getter mid-path
// returns a NIL MESSAGE for an absent submessage, so the field read
// panics — in the exact case this helper exists to serve, "the caller
// sent nothing". It surfaced live as a 500 on an unfiltered page, which
// is indistinguishable from the empty-list defect above. An absent
// message on the path is just another way for the field to be absent,
// and going through the descriptor is what makes that true at EVERY
// depth rather than only at depth one.
//
// The codegen resolves the path against the request descriptor before
// it emits the call, so the field name is checked at build time; and it
// only emits this for a field WITH presence, since `Has` on a plain
// proto3 enum is false for the zero value and would turn UNSPECIFIED
// into NULL rather than 0.
func EnumFieldOrNull(parent proto.Message, field string) any {
	if parent == nil {
		return nil
	}
	m := parent.ProtoReflect()
	if !m.IsValid() {
		// A typed-nil message — an absent submessage on the path.
		return nil
	}
	fd := m.Descriptor().Fields().ByName(protoreflect.Name(field))
	if fd == nil || fd.Kind() != protoreflect.EnumKind || !m.Has(fd) {
		return nil
	}
	return int32(m.Get(fd).Enum())
}

// TimestampOrNull routes a google.protobuf.Timestamp param binding to
// SQL NULL when the message is unset (nil), instead of the year-1 zero
// time that `(*timestamppb.Timestamp)(nil).AsTime()` returns. An unset
// proto field means "no value" → NULL, never 0001-01-01: binding the
// zero time would, on a nullable column, store a bogus far-past value
// (e.g. an `expires_at` that the validation guard then reads as already
// expired) and, on a NOT NULL column, mask a missing-required-value bug
// behind a silently-stored sentinel. A set Timestamp binds as its
// time.Time, which pgx sends as TIMESTAMPTZ — same as the bare
// `.AsTime()` the codegen used before.
func TimestampOrNull(ts *timestamppb.Timestamp) any {
	if ts == nil {
		return nil
	}
	return ts.AsTime()
}

// DedupKeys collapses duplicate keys in a KV multi-fetch key list,
// preserving FIRST-occurrence order. Returns the input slice unchanged
// (no allocation) when it holds no duplicates.
//
// `WHERE pk IN (:ids)` is one declaration with two
// emitted realisations: on a SQL connection it renders `= ANY($1)`, which
// yields each matching row ONCE regardless of how many times its id appears
// in the request; on a KV connection the emitter built one key per request
// ELEMENT, so `[h, h]` fetched — and returned — the entity twice. That made
// the response multiplicity a property of the STORAGE LAYOUT rather than of
// the query, and re-homing a model from Redis onto SQL (which the compiler
// advertises as transparent) silently changed the answer.
//
// Deduplicating on the KEY rather than on the request element is deliberate:
// two distinct request ids that render the same key are the same entity, and
// the SQL side would likewise return it once.
//
// Misses stay dropped (the KV multi-fetch contract — the response carries
// only matched entities); this helper only removes REDUNDANT lookups.
func DedupKeys(keys []string) []string {
	if len(keys) < 2 {
		return keys
	}
	seen := make(map[string]struct{}, len(keys))
	dup := false
	for _, k := range keys {
		if _, ok := seen[k]; ok {
			dup = true
			break
		}
		seen[k] = struct{}{}
	}
	if !dup {
		return keys
	}
	clear(seen)
	out := make([]string, 0, len(keys))
	for _, k := range keys {
		if _, ok := seen[k]; ok {
			continue
		}
		seen[k] = struct{}{}
		out = append(out, k)
	}
	return out
}
