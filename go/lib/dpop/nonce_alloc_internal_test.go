//go:build !race

// The race detector makes sync.Pool drop items at random, so allocation
// counts are only measured without it.

package dpop

import "testing"

func TestHMACNonces_Allocations(t *testing.T) {
	n, _ := NewHMACNonces(make([]byte, 32))
	const tp = "l8tFrhx-34tV3hRICRDY9zCkDlpBhF42UQUfWVAWBFs"
	nonce, _ := n.Issue(tp)
	if a := testing.AllocsPerRun(200, func() { _, _ = n.Issue(tp) }); a > 0 {
		t.Errorf("Issue in the same bucket: %v allocations", a)
	}
	if a := testing.AllocsPerRun(200, func() { n.Valid(nonce, tp) }); a > 0 {
		t.Errorf("Valid: %v allocations", a)
	}
}
