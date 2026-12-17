//go:build !race

package batchwrite

import (
	"context"
	"database/sql/driver"
	"fmt"
	"testing"
)

// Counting the ids a batch statement returned makes no string per id: the
// driver's text is normalized into a buffer and looked up among the batch's
// own keys. Per written row of a 100-row batch: 1.18 with the previous
// scan into a string (its pointer escaped per row), 0.21 now — the batch's
// own map and slices, spread.
func TestAllocs_SQLInsertReturnedIDs(t *testing.T) {
	const n = 100
	rows := make([]Row, n)
	var returned []driver.Value
	for i := range rows {
		k := fmt.Sprintf("0190f3a2-7c1e-7b55-9a3e-%012d", i)
		rows[i] = Row{Key: k, Args: []any{k}}
		returned = append(returned, k)
	}
	s := scriptedInsert(t, &returned)
	ctx := context.Background()
	flush := func(f func(SQLInsert, context.Context, []Row) ([]error, error)) float64 {
		return testing.AllocsPerRun(50, func() {
			perRow, err := f(s, ctx, rows)
			if err != nil || perRow[n-1] != nil {
				t.Fatalf("flush: %v %v", err, perRow[n-1])
			}
		}) / n
	}
	before := flush(previousFlush)
	now := flush(SQLInsert.Flush)
	t.Logf("allocations per written row: %v scanning into a string, %v now", before, now)
	if now > 0.25 || before-now < 0.95 {
		t.Errorf("the returned ids cost %v allocations per row, previously %v: want one fewer, ceiling 0.25", now, before)
	}
}
