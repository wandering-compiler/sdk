//go:build linux && (amd64 || arm64)

package sandbox

import (
	"runtime"
	"testing"
)

// The hand-written table of this architecture matches the kernel's numbers
// (golang.org/x/sys/unix): run natively on amd64 and on arm64.
func TestNumbersMatchTheKernel(t *testing.T) {
	a := Arches[runtime.GOARCH]
	if len(a.Allowed) != len(kernelNumbers) {
		t.Fatalf("%d allowed, %d known", len(a.Allowed), len(kernelNumbers))
	}
	for n, nr := range a.Allowed {
		if k, ok := kernelNumbers[n]; !ok || uintptr(nr) != k {
			t.Errorf("%s: %d, kernel %d", n, nr, k)
		}
	}
	for i, nr := range []uint32{a.Clone, a.Kill, a.TgKill, a.Clone3} {
		if uintptr(nr) != kernelSpecial[i] {
			t.Errorf("special %d: %d, kernel %d", i, nr, kernelSpecial[i])
		}
	}
}
