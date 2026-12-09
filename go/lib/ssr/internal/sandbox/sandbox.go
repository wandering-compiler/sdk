// Package sandbox confines the server-rendering worker process (lib/ssr/worker)
// before it reads its first bundle or request: what moejs (or its assembler
// and unsafe code) can do if a page's data finds a hole in it.
//
// On Linux, all of it unprivileged and without cgo:
//
//   - resource limits: RLIMIT_AS (the address space the process has at that
//     point plus room for the JavaScript heap, so the heap cap is a wall the
//     kernel holds), RLIMIT_NOFILE 16, RLIMIT_CORE 0, RLIMIT_FSIZE 0;
//   - PR_SET_NO_NEW_PRIVS on every thread;
//   - Landlock, where the kernel has it: a ruleset that handles every file
//     system right (and TCP bind/connect from ABI 4, signals and abstract
//     sockets from ABI 6) and allows none, on every thread. It needs
//     syscall.AllThreadsSyscall, so a binary built with cgo gets none (the
//     report says why); best effort, the rest is mandatory;
//   - a seccomp-bpf allow-list on every thread (SECCOMP_FILTER_FLAG_TSYNC,
//     threads created later inherit it): the syscalls the Go runtime needs to
//     run, allocate, schedule, signal itself and talk over the pipes it was
//     given; anything else fails with EPERM. A syscall of another
//     architecture (or the x32 ABI) kills the process. See [Allowed].
//
// Before those, a worker started as root becomes an unprivileged user
// (Limits.UID, 65534 by default): groups dropped, gid and uid switched,
// every capability dropped from the bounding, permitted, effective and
// inheritable sets, and SECBIT_NOROOT and SECBIT_NO_SETUID_FIXUP locked —
// best effort: where the process may not switch (no CAP_SETUID) the report
// says so. The securebits and the bounding set are hardening around the
// switch, not a condition of it: where they are refused (gVisor answers
// PR_SET_SECUREBITS with EINVAL; without CAP_SETPCAP both are EPERM) the
// report says so and the switch still happens. Threads are bounded with RLIMIT_NPROC, which the kernel checks
// against every task of the user at each clone: the worker measures the
// user's tasks (a probe fork past which the limit refuses), and sets the
// limit to that plus Limits.Threads, so the worker can add at most that
// many — whatever it does, the gateway's threads are not starved. A worker
// still running as root has no such bound (root is exempt), and the report
// says so.
//
// A binary built with cgo cannot apply Landlock (nor drop capabilities) on
// every thread: where the kernel has Landlock such a worker refuses to run,
// unless Limits.AllowCgo (tests only).
//
// Elsewhere [Apply] confines nothing and says so in its report: the worker
// is still a separate process with an empty environment.
package sandbox

import (
	"errors"
	"strings"
)

// Limits are what the confinement is sized from.
type Limits struct {
	// Heap is the JavaScript heap the process may hold: every runtime's cap
	// (ssr.Config.Heap times the runtimes it hosts).
	Heap int64
	// Threads is how many threads the process may add to what its user
	// runs when it is confined (0: no bound).
	Threads int
	// UID is the user and group a process started as root switches to
	// (negative or 0: none).
	UID int
	// Parent is the process that started this one (its parent-death
	// signal is armed again after a switch of user, which clears it; 0:
	// not checked).
	Parent int
	// AllowCgo lets a cgo binary run without the layers it cannot apply to
	// every thread (Landlock, capabilities). Tests only.
	AllowCgo bool
}

// Report says what was applied, and what was not and why.
type Report struct {
	// Applied are the layers in force, e.g. "seccomp", "landlock abi 4".
	Applied []string
	// Missing are the best-effort layers that are not, with the reason.
	Missing []string
}

func (r Report) String() string {
	s := strings.Join(r.Applied, ", ")
	if s == "" {
		s = "nothing"
	}
	if len(r.Missing) > 0 {
		s += "; not applied: " + strings.Join(r.Missing, "; ")
	}
	return s
}

// Has reports whether a layer whose name starts with prefix is applied.
func (r Report) Has(prefix string) bool {
	for _, a := range r.Applied {
		if strings.HasPrefix(a, prefix) {
			return true
		}
	}
	return false
}

// ErrUnsupported: this OS has no confinement the worker applies.
var ErrUnsupported = errors.New("sandbox: no process confinement on this OS")

// Apply confines the calling process. An error means a mandatory layer
// failed: the worker must not run.
func Apply(l Limits) (Report, error) { return apply(l) }

// HeadroomAS is the address space allowed past what the process holds when
// it is confined: three times the heap (the Go garbage collector's slack over
// moejs's accounting) plus a fixed 256 MiB for goroutine stacks, the runtime's
// metadata and the bundle's compiled code.
func HeadroomAS(heap int64) uint64 {
	if heap < 0 {
		heap = 0
	}
	return uint64(heap)*3 + 256<<20
}
