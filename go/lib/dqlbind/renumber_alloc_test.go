//go:build !race

package dqlbind

import "testing"

// A multi-row INSERT is renumbered into ONE builder: the statement is the
// only allocation, whatever the row count (it was one more per row).
func TestAllocs_ExpandValuesPG(t *testing.T) {
	const sql = `INSERT INTO "readings" ("id", "sensor", "value") VALUES ($1, $2, $3) ON CONFLICT ("id") DO NOTHING RETURNING "id"`
	for _, n := range []int{2, 100, 1000} {
		allocs := testing.AllocsPerRun(50, func() { _ = ExpandValuesPG(sql, 3, n) })
		legacy := testing.AllocsPerRun(50, func() { _ = legacyExpandValuesPG(sql, 3, n) })
		t.Logf("%d rows: %v allocations (legacy renumbering: %v)", n, allocs, legacy)
		if allocs > 1 {
			t.Errorf("ExpandValuesPG with %d rows: %v allocations, ceiling 1", n, allocs)
		}
	}
}
