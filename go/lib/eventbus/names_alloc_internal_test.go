//go:build !race

package eventbus

import "testing"

// The emit-side name checks and the subject of a topic published before
// allocate nothing (strings.Split allocated a slice per emit, and the
// subject was concatenated per emit).
func TestAllocs_EmitNames(t *testing.T) {
	var c subjectCache
	c.subject("orders", "order.created.v2")
	allocs := testing.AllocsPerRun(200, func() {
		if err := validateEmit("orders", "order.created.v2"); err != nil {
			t.Fatal(err)
		}
		_ = c.subject("orders", "order.created.v2")
	})
	if allocs != 0 {
		t.Errorf("validate + subject: %v allocations, want 0", allocs)
	}
}
