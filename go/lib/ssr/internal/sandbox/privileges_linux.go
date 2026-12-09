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

// Securebits a worker started as root locks before it switches user: root
// gains no capability by being root (NOROOT), a change of uid does not
// touch the capability sets (NO_SETUID_FIXUP: they are emptied explicitly
// right after), keep-caps and ambient raising are off, and all of it is
// locked.
const secureBits = 1<<0 | 1<<1 | // SECBIT_NOROOT, _LOCKED
	1<<2 | 1<<3 | // SECBIT_NO_SETUID_FIXUP, _LOCKED
	1<<5 | // SECBIT_KEEP_CAPS_LOCKED (keep-caps off)
	1<<6 | 1<<7 // SECBIT_NO_CAP_AMBIENT_RAISE, _LOCKED

// dropPrivileges makes a worker started as root an unprivileged user
// (l.UID) and empties its capability sets. The switch is best effort (a
// container may withhold CAP_SETUID): what was not done is in the report.
func dropPrivileges(l Limits, rep *Report) error {
	switched := false
	if os.Geteuid() == 0 && l.UID > 0 {
		if note, err := switchUser(l.UID, rep); err != nil {
			rep.Missing = append(rep.Missing, "user switch (running as root: "+err.Error()+")")
		} else {
			switched = true
			rep.Applied = append(rep.Applied, "user "+strconv.Itoa(l.UID)+note)
		}
	}
	// Dropping capabilities is always permitted.
	if err := clearCapabilities(); err != nil {
		if !errors.Is(err, syscall.ENOTSUP) {
			return fmt.Errorf("sandbox: capset: %w", err)
		}
		switch {
		case switched: // the uid left 0: the kernel emptied them
			rep.Applied = append(rep.Applied, "no capabilities")
		case !l.AllowCgo:
			return errors.New("sandbox: a cgo binary cannot drop capabilities on every thread: build the render worker with CGO_ENABLED=0")
		default:
			rep.Missing = append(rep.Missing, "capabilities (a cgo binary cannot drop them on every thread)")
		}
	} else {
		rep.Applied = append(rep.Applied, "no capabilities")
	}
	if switched && l.Parent > 0 {
		// A change of credentials clears the parent-death signal: arm it
		// again, then make sure the parent did not die in between.
		if err := unix.Prctl(unix.PR_SET_PDEATHSIG, uintptr(syscall.SIGKILL), 0, 0, 0); err != nil {
			return fmt.Errorf("sandbox: PR_SET_PDEATHSIG: %w", err)
		}
		if os.Getppid() != l.Parent {
			return errors.New("sandbox: the gateway ended while the worker started")
		}
	}
	return nil
}

// switchUser drops the bounding set and the groups, locks the securebits,
// and switches gid and uid on every thread. A cgo binary can do neither of
// the first two on every thread: it switches without them, and the kernel
// empties the capability sets of every thread as the uid leaves 0.
//
// The securebits and the bounding set are hardening on top of the switch,
// not a condition of it: where the kernel refuses them (gVisor answers
// PR_SET_SECUREBITS with EINVAL) they are reported missing and the switch
// goes on. A worker left root would be the weaker outcome: uid 0, and no
// task limit (RLIMIT_NPROC does not bound root). What they add is about
// execve (root's capabilities on exec, file capabilities through the
// bounding set) and a way back to uid 0; the worker can do neither: its
// seccomp filter refuses execve, setuid and prctl, no_new_privs refuses a
// setuid or file-capability exec, and once the uid has left 0 the kernel
// has emptied its permitted and effective sets (no keep-caps: it is off,
// and execve cleared it when the worker started), so no CAP_SETUID brings
// uid 0 back.
func switchUser(uid int, rep *Report) (note string, err error) {
	_, _, e := syscall.AllThreadsSyscall(syscall.SYS_PRCTL, unix.PR_SET_SECUREBITS, secureBits, 0)
	switch e {
	case 0:
		dropBoundingSet(rep)
	case syscall.ENOTSUP:
		note = " (a cgo binary: bounding set and securebits kept)"
	default:
		rep.Missing = append(rep.Missing, "securebits (PR_SET_SECUREBITS: "+e.Error()+"; the user switch went on without them)")
		dropBoundingSet(rep)
	}
	if err := syscall.Setgroups(nil); err != nil {
		return "", fmt.Errorf("setgroups: %w", err)
	}
	if err := syscall.Setresgid(uid, uid, uid); err != nil {
		return "", fmt.Errorf("setresgid %d: %w", uid, err)
	}
	if err := syscall.Setresuid(uid, uid, uid); err != nil {
		return "", fmt.Errorf("setresuid %d: %w", uid, err)
	}
	return note, nil
}

// dropBoundingSet drops every capability from the bounding set of every
// thread; the first refusal is reported and leaves the rest of the set.
func dropBoundingSet(rep *Report) {
	for c := 0; c <= lastCap(); c++ {
		if _, _, e := syscall.AllThreadsSyscall(syscall.SYS_PRCTL, unix.PR_CAPBSET_DROP, uintptr(c), 0); e != 0 && e != syscall.EINVAL {
			rep.Missing = append(rep.Missing, fmt.Sprintf("bounding set (PR_CAPBSET_DROP %d: %s; the user switch went on without it)", c, e.Error()))
			return
		}
	}
}

// lastCap is the kernel's highest capability.
func lastCap() int {
	b, err := os.ReadFile("/proc/sys/kernel/cap_last_cap")
	if err == nil {
		if n, err := strconv.Atoi(strings.TrimSpace(string(b))); err == nil && n > 0 && n < 64 {
			return n
		}
	}
	return 63
}

// clearCapabilities empties the effective, permitted and inheritable sets
// of every thread (the ambient set follows the permitted one).
func clearCapabilities() error {
	hdr := unix.CapUserHeader{Version: unix.LINUX_CAPABILITY_VERSION_3}
	var data [2]unix.CapUserData
	_, _, e := syscall.AllThreadsSyscall(unix.SYS_CAPSET, uintptr(unsafe.Pointer(&hdr)), uintptr(unsafe.Pointer(&data[0])), 0) //nolint:gosec // G103: the kernel reads both structs, kept alive below
	runtime.KeepAlive(&hdr)
	runtime.KeepAlive(&data)
	if e != 0 {
		return e
	}
	return nil
}

// limitThreads sets RLIMIT_NPROC to the tasks the user runs now plus
// l.Threads, measured, so the worker can add at most l.Threads threads.
func limitThreads(l Limits, rep *Report) error {
	if l.Threads <= 0 {
		return nil
	}
	if os.Getuid() == 0 {
		rep.Missing = append(rep.Missing, "thread limit (the worker runs as root, which RLIMIT_NPROC does not bound)")
		return nil
	}
	var cur unix.Rlimit
	if err := unix.Getrlimit(unix.RLIMIT_NPROC, &cur); err != nil {
		return fmt.Errorf("sandbox: RLIMIT_NPROC: %w", err)
	}
	tasks, err := userTasks(cur)
	if err != nil {
		return err
	}
	v := tasks + uint64(l.Threads)
	if cur.Max < v {
		v = cur.Max
	}
	if err := unix.Setrlimit(unix.RLIMIT_NPROC, &unix.Rlimit{Cur: v, Max: v}); err != nil {
		return fmt.Errorf("sandbox: RLIMIT_NPROC=%d: %w", v, err)
	}
	rep.Applied = append(rep.Applied, fmt.Sprintf("threads (RLIMIT_NPROC %d: %d over the user's %d tasks)", v, v-tasks, tasks))
	return nil
}

// probePath is a program that never exists: a fork that gets past the
// clone fails its exec with ENOENT, one the user's task limit refuses fails
// with EAGAIN.
const probePath = "/proc/self/.w17-ssr-nproc-probe"

// userTasks measures how many tasks (processes and threads) the user runs,
// as the kernel counts them for RLIMIT_NPROC — including those of the user
// that this process cannot see (outside its PID namespace): the smallest
// soft limit at which a probe fork gets past its clone, minus one. It
// starts from the tasks /proc shows, so it usually takes two forks.
func userTasks(cur unix.Rlimit) (uint64, error) {
	defer func() { _ = unix.Setrlimit(unix.RLIMIT_NPROC, &cur) }()
	// While the soft limit is below the count, the Go runtime must not
	// need a new thread: park idle ones first.
	parkThreads(runtime.GOMAXPROCS(0) + 4)
	fits := func(limit uint64) (bool, error) {
		if limit > cur.Max {
			return true, nil
		}
		if err := unix.Setrlimit(unix.RLIMIT_NPROC, &unix.Rlimit{Cur: limit, Max: cur.Max}); err != nil {
			return false, fmt.Errorf("sandbox: measuring the user's tasks: %w", err)
		}
		_, err := syscall.ForkExec(probePath, []string{probePath}, &syscall.ProcAttr{Env: []string{}})
		return !errors.Is(err, syscall.EAGAIN), nil
	}
	lo := visibleTasks(os.Getuid()) // fits(lo) is false while the count is at least lo
	if lo < 1 {
		lo = 1
	}
	ok, err := fits(lo)
	if err != nil {
		return 0, err
	}
	if ok { // tasks ended since /proc was read: search below
		lo = 0
	}
	hi := lo + 1
	for step := uint64(1); ; step *= 2 {
		ok, err := fits(hi)
		if err != nil {
			return 0, err
		}
		if ok {
			break
		}
		lo = hi
		if hi > 1<<30 {
			return 0, errors.New("sandbox: measuring the user's tasks: no limit lets a fork through")
		}
		hi += step
	}
	for hi-lo > 1 { // fits(hi) and !fits(lo) (or lo 0)
		mid := lo + (hi-lo)/2
		ok, err := fits(mid)
		if err != nil {
			return 0, err
		}
		if ok {
			hi = mid
		} else {
			lo = mid
		}
	}
	return hi - 1, nil
}

// parkThreads makes the runtime start n threads and leave them idle, so it
// reuses them instead of cloning while the task limit is held low.
func parkThreads(n int) {
	ready := make(chan struct{})
	release := make(chan struct{})
	for i := 0; i < n; i++ {
		go func() {
			runtime.LockOSThread()
			ready <- struct{}{}
			<-release
			runtime.UnlockOSThread()
		}()
	}
	for i := 0; i < n; i++ {
		<-ready
	}
	close(release)
}

// visibleTasks counts the threads of uid's processes this process can see.
func visibleTasks(uid int) uint64 {
	ents, err := os.ReadDir("/proc")
	if err != nil {
		return 0
	}
	want := strconv.Itoa(uid)
	var n uint64
	for _, e := range ents {
		if _, err := strconv.Atoi(e.Name()); err != nil {
			continue
		}
		b, err := os.ReadFile("/proc/" + e.Name() + "/status")
		if err != nil {
			continue
		}
		var mine bool
		var threads uint64
		for _, line := range strings.Split(string(b), "\n") {
			if v, ok := strings.CutPrefix(line, "Uid:"); ok {
				f := strings.Fields(v)
				mine = len(f) > 0 && f[0] == want
			} else if v, ok := strings.CutPrefix(line, "Threads:"); ok {
				threads, _ = strconv.ParseUint(strings.TrimSpace(v), 10, 64)
			}
		}
		if mine {
			n += threads
		}
	}
	return n
}
