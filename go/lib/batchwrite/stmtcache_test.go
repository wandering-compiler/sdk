package batchwrite

import (
	"strings"
	"testing"

	"github.com/wandering-compiler/sdk/go/lib/dqlbind"
)

// The cached statement is the statement: for every row count, both
// dialects, first call and every later one, it is what Expand builds.
func TestStatementCache_MatchesExpand(t *testing.T) {
	for _, s := range []SQLInsert{
		{Insert: `INSERT INTO "cache_pg" ("id", "sensor", "value") VALUES ($1, $2, 'fee $2')`, Key: `"id"`, TupleSize: 2, Expand: dqlbind.ExpandValuesPGChecked},
		{Insert: `INSERT INTO "cache_qm" ("id", "sensor", "value") VALUES (?, ?, 'why?')`, Key: `"id"`, TupleSize: 2, Expand: dqlbind.ExpandValuesQMChecked},
	} {
		for round := 0; round < 2; round++ {
			for n := 1; n <= 300; n++ {
				got, err := s.statement(n)
				if err != nil {
					t.Fatal(err)
				}
				want, err := s.Expand(s.Insert+" ON CONFLICT ("+s.Key+") DO NOTHING RETURNING "+s.Key, s.TupleSize, n)
				if err != nil {
					t.Fatal(err)
				}
				if got != want {
					t.Fatalf("round %d, %d rows:\n got: %q\nwant: %q", round, n, got, want)
				}
			}
		}
	}
}

// An Expand that is not dqlbind's own is never cached: two closures share
// their code, so their identity says nothing about what they build.
func TestStatementCache_OtherExpandIsCalledEveryTime(t *testing.T) {
	calls := 0
	s := SQLInsert{Insert: `INSERT INTO "cache_other" ("id") VALUES ($1)`, Key: `"id"`, TupleSize: 1,
		Expand: func(sql string, tupleSize, n int) (string, error) {
			calls++
			return dqlbind.ExpandValuesPGChecked(sql, tupleSize, n)
		}}
	for range 3 {
		if _, err := s.statement(5); err != nil {
			t.Fatal(err)
		}
	}
	if calls != 3 {
		t.Errorf("Expand called %d times, want 3 (uncached)", calls)
	}
}

// An expansion past dqlbind.MaxPlaceholders is the caller's error, every
// time: an error is never cached.
func TestStatementCache_ErrorIsNotCached(t *testing.T) {
	s := SQLInsert{Insert: `INSERT INTO "cache_err" ("id", "a") VALUES ($1, $2)`, Key: `"id"`, TupleSize: 2, Expand: dqlbind.ExpandValuesPGChecked}
	for range 2 {
		if _, err := s.statement(dqlbind.MaxPlaceholders); err == nil {
			t.Fatal("want ErrTooManyValues")
		}
	}
}

// The cache stops growing at its byte cap; what it refuses is still built
// correctly, per call.
func TestStatementCache_IsBounded(t *testing.T) {
	var c stmtCache
	big := strings.Repeat("x", maxCachedStatementBytes/4+1)
	for n := range 10 {
		c.put(stmtKey{insert: "i", n: n}, big)
	}
	if c.bytes > maxCachedStatementBytes || len(c.m) != 3 {
		t.Errorf("cache holds %d entries, %d bytes; want 3 entries within %d bytes", len(c.m), c.bytes, maxCachedStatementBytes)
	}
	if _, ok := c.get(stmtKey{insert: "i", n: 9}); ok {
		t.Error("an entry past the cap was kept")
	}
}
