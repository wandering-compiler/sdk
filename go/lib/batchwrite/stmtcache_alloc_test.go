//go:build !race

package batchwrite

import (
	"testing"

	"github.com/wandering-compiler/sdk/go/lib/dqlbind"
)

// A flush of a batch size seen before builds no statement: the expanded
// text is looked up, not concatenated and renumbered again (that was one
// allocation per cloned row, plus the base statement's concatenation).
func TestAllocs_CachedBatchStatement(t *testing.T) {
	s := SQLInsert{Insert: `INSERT INTO "alloc_pg" ("id", "sensor", "value") VALUES ($1, $2, $3)`, Key: `"id"`, TupleSize: 3, Expand: dqlbind.ExpandValuesPGChecked}
	if _, err := s.statement(500); err != nil {
		t.Fatal(err)
	}
	allocs := testing.AllocsPerRun(100, func() {
		if _, err := s.statement(500); err != nil {
			t.Fatal(err)
		}
	})
	if allocs != 0 {
		t.Errorf("a cached 500-row statement costs %v allocations, want 0", allocs)
	}
}
