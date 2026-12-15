package dqlbind

import (
	"strconv"
	"strings"
	"testing"
)

// legacyExpandValuesPG is ExpandValuesPG as it was before the clones were
// renumbered straight into the statement's builder: one string per cloned
// tuple, concatenated. The differential tests hold the two to one output.
func legacyExpandValuesPG(sql string, tupleSize, n int) string {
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
		b.WriteString(legacyRenumberPG(tuple, i*tupleSize))
	}
	b.WriteString(sql[tupleEnd+1:])
	return b.String()
}

func legacyRenumberPG(tuple string, offset int) string {
	var b strings.Builder
	b.Grow(len(tuple))
	skipTo := -1
	scanSQL(tuple, func(i int, c byte, code bool) bool {
		if i < skipTo {
			return true
		}
		if code && c == '$' && i+1 < len(tuple) && isDigit(tuple[i+1]) {
			j := i + 1
			for j < len(tuple) && isDigit(tuple[j]) {
				j++
			}
			n, _ := strconv.Atoi(tuple[i+1 : j])
			b.WriteByte('$')
			b.WriteString(strconv.Itoa(n + offset))
			skipTo = j
			return true
		}
		b.WriteByte(c)
		return true
	})
	return b.String()
}

var renumberCorpus = []struct {
	sql       string
	tupleSize int
}{
	{"INSERT INTO t (a, b, c) VALUES ($1, $2, $3) RETURNING id", 3},
	{`INSERT INTO "readings" ("id", "sensor", "value") VALUES ($1, $2, $3) ON CONFLICT ("id") DO NOTHING RETURNING "id"`, 3},
	{"INSERT INTO t (a, b) VALUES ($1, 'fee $2 extra')", 1},
	{"INSERT INTO t (a, b) VALUES ($1, 'it''s $2')", 1},
	{"INSERT INTO t (a, b, c) VALUES ($1, lower($2), (SELECT x FROM y WHERE z = $3))", 3},
	{"INSERT INTO t (a) VALUES ($9)", 1},
	{"INSERT INTO t (a) VALUES ($1$2)", 2},
	{"INSERT INTO t (a) VALUES ('$1')", 0},
	{"SELECT 1", 1},
	{"INSERT INTO t (a) VALUES ($", 1},
}

func TestExpandValuesPG_MatchesTheLegacyRenumbering(t *testing.T) {
	for _, c := range renumberCorpus {
		for _, n := range []int{0, 1, 2, 3, 9, 10, 11, 99, 100, 101, 1000, 3333} {
			if got, want := ExpandValuesPG(c.sql, c.tupleSize, n), legacyExpandValuesPG(c.sql, c.tupleSize, n); got != want {
				t.Fatalf("ExpandValuesPG(%q, %d, %d) differs from the legacy renumbering:\n got: %q\nwant: %q", c.sql, c.tupleSize, n, got, want)
			}
		}
	}
}

func FuzzExpandValuesPG_MatchesTheLegacyRenumbering(f *testing.F) {
	for _, c := range renumberCorpus {
		f.Add(c.sql, c.tupleSize, 5)
	}
	f.Fuzz(func(t *testing.T, sql string, tupleSize, n int) {
		if n > 200 || tupleSize > 50 || n < 0 || tupleSize < 0 {
			return
		}
		if got, want := ExpandValuesPG(sql, tupleSize, n), legacyExpandValuesPG(sql, tupleSize, n); got != want {
			t.Fatalf("ExpandValuesPG(%q, %d, %d):\n got: %q\nwant: %q", sql, tupleSize, n, got, want)
		}
	})
}
