//go:build linux

package sandbox

import (
	"errors"
	"fmt"
	"os"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"unsafe"

	"golang.org/x/sys/unix"
)

// The rlimits other than RLIMIT_AS.
const (
	limitNoFile = 16
)

func apply(l Limits) (Report, error) {
	var rep Report
	// The calling thread is the one prctl and the seccomp install run on;
	// TSYNC carries both to every other thread.
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	arch, ok := Arches[runtime.GOARCH]
	if !ok {
		return rep, fmt.Errorf("sandbox: no seccomp filter for %s", runtime.GOARCH)
	}
	if err := setRlimits(l, &rep); err != nil {
		return rep, err
	}
	if err := dropPrivileges(l, &rep); err != nil {
		return rep, err
	}
	if err := limitThreads(l, &rep); err != nil {
		return rep, err
	}
	all, err := noNewPrivs()
	if err != nil {
		return rep, err
	}
	rep.Applied = append(rep.Applied, "no_new_privs")
	if err := landlock(all, l.AllowCgo, &rep); err != nil {
		return rep, err
	}
	if err := installSeccomp(arch); err != nil {
		return rep, err
	}
	rep.Applied = append(rep.Applied, "seccomp "+arch.Name)
	return rep, nil
}

// setRlimits sets every limit soft and hard, so the process cannot raise it
// back.
func setRlimits(l Limits, rep *Report) error {
	vsz, err := addressSpace()
	if err != nil {
		return err
	}
	as := vsz + HeadroomAS(l.Heap) + cgoThreadStacks(l.Threads)
	limits := []struct {
		name string
		res  int
		v    uint64
	}{
		{"RLIMIT_CORE", unix.RLIMIT_CORE, 0},
		{"RLIMIT_FSIZE", unix.RLIMIT_FSIZE, 0},
		{"RLIMIT_NOFILE", unix.RLIMIT_NOFILE, limitNoFile},
		{"RLIMIT_AS", unix.RLIMIT_AS, as},
	}
	if raceBuild {
		limits = limits[:3]
		rep.Missing = append(rep.Missing, "RLIMIT_AS (a race-detector build maps shadow memory past any limit)")
	}
	for _, r := range limits {
		var cur unix.Rlimit
		if err := unix.Getrlimit(r.res, &cur); err != nil {
			return fmt.Errorf("sandbox: %s: %w", r.name, err)
		}
		v := r.v
		if cur.Max < v {
			v = cur.Max // already lower: keep it (raising it is refused)
		}
		lim := unix.Rlimit{Cur: v, Max: v}
		if err := unix.Setrlimit(r.res, &lim); err != nil {
			return fmt.Errorf("sandbox: %s=%d: %w", r.name, r.v, err)
		}
	}
	if raceBuild {
		rep.Applied = append(rep.Applied, fmt.Sprintf("rlimits (nofile %d, core 0, fsize 0)", limitNoFile))
		return nil
	}
	rep.Applied = append(rep.Applied, fmt.Sprintf("rlimits (as %d MiB, nofile %d, core 0, fsize 0)", as>>20, limitNoFile))
	return nil
}

// cgoThreadStacks is the address space a cgo binary's threads add: each one
// pthread_create starts maps a full stack (RLIMIT_STACK's soft limit, 8 MiB
// by default), where a Go thread of a binary without cgo maps a small one
// that HeadroomAS covers. Without it a cgo binary (tests only: the race
// detector's, or a `go test` with cgo on) on a host with many cores could
// not start its threads under RLIMIT_AS: pthread_create answers EAGAIN.
// The other cgo cost, glibc's malloc arenas (64 MiB of address space each,
// up to eight per core), is bounded by whoever starts the process:
// MALLOC_ARENA_MAX in its environment (wire.EnvCgoArenas). threads is the bound on
// the threads the process adds (Limits.Threads); 0 for a binary without
// cgo.
func cgoThreadStacks(threads int) uint64 {
	if threads <= 0 {
		return 0
	}
	if _, _, e := syscall.AllThreadsSyscall(syscall.SYS_GETPID, 0, 0, 0); e != syscall.ENOTSUP {
		return 0 // AllThreadsSyscall runs: no cgo
	}
	stack := uint64(32 << 20) // glibc's size where RLIMIT_STACK is unlimited, rounded up
	var r unix.Rlimit
	if err := unix.Getrlimit(unix.RLIMIT_STACK, &r); err == nil && r.Cur != unix.RLIM_INFINITY && r.Cur > 0 {
		stack = r.Cur
	}
	return uint64(threads) * (stack + uint64(os.Getpagesize())) // and a guard page each
}

// addressSpace is the process's virtual size now, from /proc/self/statm.
func addressSpace() (uint64, error) {
	b, err := os.ReadFile("/proc/self/statm")
	if err != nil {
		return 0, fmt.Errorf("sandbox: reading the address space: %w", err)
	}
	f := strings.Fields(string(b))
	if len(f) == 0 {
		return 0, errors.New("sandbox: /proc/self/statm is empty")
	}
	pages, err := strconv.ParseUint(f[0], 10, 64)
	if err != nil {
		return 0, fmt.Errorf("sandbox: /proc/self/statm: %w", err)
	}
	return pages * uint64(os.Getpagesize()), nil
}

// noNewPrivs sets PR_SET_NO_NEW_PRIVS on every thread when the binary can
// (no cgo: syscall.AllThreadsSyscall), else on this one (the seccomp install
// with TSYNC then sets it on the others). all reports which.
func noNewPrivs() (all bool, err error) {
	_, _, e := syscall.AllThreadsSyscall(syscall.SYS_PRCTL, unix.PR_SET_NO_NEW_PRIVS, 1, 0)
	switch e {
	case 0:
		return true, nil
	case syscall.ENOTSUP:
		if err := unix.Prctl(unix.PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0); err != nil {
			return false, fmt.Errorf("sandbox: PR_SET_NO_NEW_PRIVS: %w", err)
		}
		return false, nil
	default:
		return false, fmt.Errorf("sandbox: PR_SET_NO_NEW_PRIVS: %w", e)
	}
}

// Landlock syscalls and values (the same numbers on amd64 and arm64).
const (
	sysLandlockCreateRuleset = 444
	sysLandlockRestrictSelf  = 446

	landlockCreateRulesetVersion = 1 << 0
)

// landlockAttr is struct landlock_ruleset_attr.
type landlockAttr struct {
	handledAccessFS  uint64
	handledAccessNet uint64
	scoped           uint64
}

// LandlockABI is the kernel's Landlock ABI version, 0 without one (an old
// kernel, Landlock not in the LSM list, or a container's seccomp profile
// refusing it).
func LandlockABI() int {
	v, _, e := syscall.Syscall(sysLandlockCreateRuleset, 0, 0, landlockCreateRulesetVersion)
	if e != 0 {
		return 0
	}
	return int(v)
}

// landlockRuleset is the ruleset for abi: every right it knows handled, none
// allowed; the size of the struct the kernel reads.
func landlockRuleset(abi int) (landlockAttr, uintptr) {
	fs := uint64(1)<<13 - 1 // ABI 1: execute .. make_sym
	if abi >= 2 {
		fs |= 1 << 13 // refer
	}
	if abi >= 3 {
		fs |= 1 << 14 // truncate
	}
	if abi >= 5 {
		fs |= 1 << 15 // ioctl_dev
	}
	a := landlockAttr{handledAccessFS: fs}
	size := unsafe.Sizeof(a.handledAccessFS)
	if abi >= 4 {
		a.handledAccessNet = 1<<0 | 1<<1 // bind_tcp, connect_tcp
		size += unsafe.Sizeof(a.handledAccessNet)
	}
	if abi >= 6 {
		a.scoped = 1<<0 | 1<<1 // abstract unix sockets, signals
		size += unsafe.Sizeof(a.scoped)
	}
	return a, size
}

// landlock denies every file system access (and what else the ABI handles)
// on every thread. Best effort only where the kernel has no Landlock ABI
// (reported missing); a cgo binary (no AllThreadsSyscall, and one thread
// alone is no confinement) on a kernel that has one refuses, unless
// allowCgo; a failure once it is under way is an error.
func landlock(allThreads, allowCgo bool, rep *Report) error {
	abi := LandlockABI()
	if abi <= 0 {
		rep.Missing = append(rep.Missing, "landlock (the kernel has none, or it is refused here)")
		return nil
	}
	if !allThreads {
		if !allowCgo {
			return errors.New("sandbox: a cgo binary cannot apply Landlock to every thread, and the kernel has it: build the render worker with CGO_ENABLED=0")
		}
		rep.Missing = append(rep.Missing, "landlock (a cgo binary cannot apply it to every thread: build with CGO_ENABLED=0)")
		return nil
	}
	attr, size := landlockRuleset(abi)
	fd, _, e := syscall.Syscall(sysLandlockCreateRuleset, uintptr(unsafe.Pointer(&attr)), size, 0) //nolint:gosec // G103: the kernel reads the ruleset struct; size is its own

	runtime.KeepAlive(&attr)
	if e != 0 {
		return fmt.Errorf("sandbox: landlock_create_ruleset (abi %d): %w", abi, e)
	}
	defer func() { _ = unix.Close(int(fd)) }()
	if _, _, e := syscall.AllThreadsSyscall(sysLandlockRestrictSelf, fd, 0, 0); e != 0 {
		return fmt.Errorf("sandbox: landlock_restrict_self: %w", e)
	}
	rep.Applied = append(rep.Applied, "landlock abi "+strconv.Itoa(abi))
	return nil
}

// installSeccomp loads the filter on every thread of the process.
func installSeccomp(a Arch) error {
	prog, err := Filter(a, os.Getpid())
	if err != nil {
		return err
	}
	filters := make([]unix.SockFilter, len(prog))
	for i, p := range prog {
		filters[i] = unix.SockFilter{Code: p.Code, Jt: p.Jt, Jf: p.Jf, K: p.K}
	}
	fprog := unix.SockFprog{Len: uint16(len(filters)), Filter: &filters[0]}
	r, _, e := syscall.Syscall(unix.SYS_SECCOMP, unix.SECCOMP_SET_MODE_FILTER, unix.SECCOMP_FILTER_FLAG_TSYNC, uintptr(unsafe.Pointer(&fprog))) //nolint:gosec // G103: the kernel reads the sock_fprog, kept alive below
	runtime.KeepAlive(filters)
	if e != 0 {
		return fmt.Errorf("sandbox: seccomp: %w", e)
	}
	if r != 0 {
		return fmt.Errorf("sandbox: seccomp: thread %d could not be synchronised", r)
	}
	return nil
}
