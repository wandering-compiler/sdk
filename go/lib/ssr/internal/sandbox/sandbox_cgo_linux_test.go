//go:build linux && cgo

package sandbox

import (
	"strings"
	"testing"
)

// L5: a cgo binary on a kernel with Landlock refuses to run unless told it
// may (the race detector's test binaries are told).
func TestCgoBinaryRefusesWithoutOptOut(t *testing.T) {
	if LandlockABI() <= 0 {
		t.Skip("needs a kernel with Landlock")
	}
	out, err := probe(t, "all,nocgo", "runtime")
	if err == nil || !strings.Contains(out, "CGO_ENABLED=0") {
		t.Fatalf("a cgo binary ran without Landlock: %v\n%s", err, out)
	}
}
