//go:build linux && (amd64 || arm64)

package sandbox

import (
	"runtime"
	"testing"

	"golang.org/x/sys/unix"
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
	for i, nr := range []uint32{a.Clone, a.Kill, a.TgKill, a.Fcntl, a.Clone3} {
		if uintptr(nr) != kernelSpecial[i] {
			t.Errorf("special %d: %d, kernel %d", i, nr, kernelSpecial[i])
		}
	}
}

// Review 2, N2: the Landlock rights and scopes of every ABI, pinned to
// golang.org/x/sys/unix — CI kernels exercise ABI 4 at most, so the
// branches of ABI 5 and 6 (and the struct's size) are checked here.
func TestLandlockRulesetMatchesTheKernel(t *testing.T) {
	for abi := 1; abi <= 6; abi++ {
		a, size := landlockRuleset(abi)
		fs := uint64(unix.LANDLOCK_ACCESS_FS_EXECUTE | unix.LANDLOCK_ACCESS_FS_WRITE_FILE | unix.LANDLOCK_ACCESS_FS_READ_FILE |
			unix.LANDLOCK_ACCESS_FS_READ_DIR | unix.LANDLOCK_ACCESS_FS_REMOVE_DIR | unix.LANDLOCK_ACCESS_FS_REMOVE_FILE |
			unix.LANDLOCK_ACCESS_FS_MAKE_CHAR | unix.LANDLOCK_ACCESS_FS_MAKE_DIR | unix.LANDLOCK_ACCESS_FS_MAKE_REG |
			unix.LANDLOCK_ACCESS_FS_MAKE_SOCK | unix.LANDLOCK_ACCESS_FS_MAKE_FIFO | unix.LANDLOCK_ACCESS_FS_MAKE_BLOCK |
			unix.LANDLOCK_ACCESS_FS_MAKE_SYM)
		var net, scoped uint64
		want := uintptr(8)
		if abi >= 2 {
			fs |= unix.LANDLOCK_ACCESS_FS_REFER
		}
		if abi >= 3 {
			fs |= unix.LANDLOCK_ACCESS_FS_TRUNCATE
		}
		if abi >= 4 {
			net = unix.LANDLOCK_ACCESS_NET_BIND_TCP | unix.LANDLOCK_ACCESS_NET_CONNECT_TCP
			want = 16
		}
		if abi >= 5 {
			fs |= unix.LANDLOCK_ACCESS_FS_IOCTL_DEV
		}
		if abi >= 6 {
			scoped = unix.LANDLOCK_SCOPE_ABSTRACT_UNIX_SOCKET | unix.LANDLOCK_SCOPE_SIGNAL
			want = 24
		}
		if a.handledAccessFS != fs || a.handledAccessNet != net || a.scoped != scoped || size != want {
			t.Errorf("abi %d: fs %#x net %#x scoped %#x size %d; want %#x %#x %#x %d", abi, a.handledAccessFS, a.handledAccessNet, a.scoped, size, fs, net, scoped, want)
		}
	}
}
