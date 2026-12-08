package sandbox

import (
	"fmt"
	"sort"
)

// The seccomp filter, as data: built for an architecture by [Filter] and
// installed by Apply on Linux. Kept free of build tags so the tests check the
// arm64 program on an amd64 machine and the other way round.

// Return values of a seccomp filter.
const (
	retKillProcess = 0x80000000
	retErrno       = 0x00050000
	retAllow       = 0x7fff0000
)

// Errnos the filter answers with.
const (
	errnoEPERM  = 1
	errnoENOSYS = 38
)

// cloneThread is CLONE_THREAD.
const cloneThread = 0x00010000

// The clone flags of a new thread: exactly these, nothing beside them (no
// namespace, no new process, no exit signal).
const (
	// cloneGo is the Go runtime's (runtime/os_linux.go cloneFlags):
	// CLONE_VM|CLONE_FS|CLONE_FILES|CLONE_SIGHAND|CLONE_SYSVSEM|CLONE_THREAD,
	// as arm64's runtime·clone passes it.
	cloneGo = 0x100 | 0x200 | 0x400 | 0x800 | 0x40000 | cloneThread
	// cloneGoTLS is the same with CLONE_SETTLS, which amd64's
	// runtime·clone adds for the new thread's TLS.
	cloneGoTLS = cloneGo | 0x80000
	// cloneGlibc is glibc's pthread_create (a cgo binary, the race
	// detector's): cloneGo with CLONE_SETTLS|CLONE_PARENT_SETTID|
	// CLONE_CHILD_CLEARTID.
	cloneGlibc = cloneGo | 0x80000 | 0x100000 | 0x200000
)

// fcntl commands the Go runtime and os package use on Linux; every other
// command is EPERM — F_SETOWN, F_SETOWN_EX and F_SETSIG above all, which
// would have the kernel signal another process (the gateway) on I/O.
const (
	fGetFD        = 1
	fSetFD        = 2
	fGetFL        = 3
	fSetFL        = 4
	fDupFDCloexec = 1030
	// oAsync is O_ASYNC (FASYNC; the same on amd64 and arm64): refused in
	// an F_SETFL, it is what turns the owner's signal on.
	oAsync = 0x2000
)

// x32Bit marks a syscall of the x32 ABI on amd64.
const x32Bit = 0x40000000

// Arch is one architecture's syscall numbers.
type Arch struct {
	Name string
	// Audit is the AUDIT_ARCH value the kernel puts in seccomp_data.arch.
	Audit uint32
	// Allowed are the syscalls let through without looking at their
	// arguments.
	Allowed map[string]uint32
	// Clone, Kill, TgKill, Fcntl and Clone3 are checked or answered on
	// their own.
	Clone, Kill, TgKill, Fcntl, Clone3 uint32
	// X32 refuses the x32 ABI (amd64).
	X32 bool
}

// allowed is the allow-list, by name; each architecture maps the names it
// has. What it is for:
//
//	read write readv writev close fstat lseek           the pipes and the poller's fds
//	epoll_* eventfd2 pipe2                              the Go poller
//	mmap munmap mremap madvise mprotect mincore brk     memory
//	futex sched_yield nanosleep clock_*                 scheduling
//	gettimeofday time                                   the clock (vDSO fallbacks)
//	rt_sigaction rt_sigprocmask rt_sigreturn sigaltstack  signals
//	setitimer timer_create timer_settime timer_delete   the runtime's profiling timers
//	getpid getppid gettid uname getrlimit getrandom     identity, rand
//	sched_getaffinity                                   GOMAXPROCS
//	arch_prctl                                          a new thread's TLS (amd64)
//	exit exit_group restart_syscall                     ending
//
// and, with their arguments checked: clone with exactly the flags of a new
// thread (the Go runtime's, with CLONE_SETTLS on amd64, or glibc's in a cgo
// binary: never a process, never a namespace); kill and tgkill of this process only (preemption,
// crashes); fcntl F_GETFD, F_SETFD, F_GETFL, F_DUPFD_CLOEXEC, and F_SETFL
// without O_ASYNC — never F_SETOWN, F_SETOWN_EX or F_SETSIG, which would
// make the kernel signal the gateway when it writes to the worker's pipe.
// Everything else — open, openat, socket, connect, bind, execve, ptrace,
// process_vm_*, prlimit64 (which reaches another process of the same user),
// setpriority, sched_setaffinity, tkill, pidfd_*, io_uring_*, bpf,
// setuid, capset, prctl, ... — is EPERM; clone3 is ENOSYS (so a caller
// falls back to clone, which the filter checks).
// set_robust_list and rseq are allowed for glibc's threads in a cgo binary
// (the race detector's tests): each registers memory of its own thread.
var amd64 = Arch{
	Name:  "amd64",
	Audit: 0xc000003e, // AUDIT_ARCH_X86_64
	Allowed: map[string]uint32{
		"read": 0, "write": 1, "close": 3, "fstat": 5, "lseek": 8, "mmap": 9, "mprotect": 10,
		"munmap": 11, "brk": 12, "rt_sigaction": 13, "rt_sigprocmask": 14, "rt_sigreturn": 15,
		"readv": 19, "writev": 20, "sched_yield": 24, "mremap": 25, "mincore": 27, "madvise": 28,
		"nanosleep": 35, "setitimer": 38, "getpid": 39, "exit": 60, "uname": 63,
		"gettimeofday": 96, "getrlimit": 97, "getppid": 110, "sigaltstack": 131, "arch_prctl": 158,
		"gettid": 186, "time": 201, "futex": 202, "sched_getaffinity": 204, "restart_syscall": 219,
		"timer_create": 222, "timer_settime": 223, "timer_delete": 226, "clock_gettime": 228,
		"clock_getres": 229, "clock_nanosleep": 230, "exit_group": 231, "epoll_wait": 232,
		"epoll_ctl": 233, "epoll_pwait": 281, "eventfd2": 290, "epoll_create1": 291, "pipe2": 293,
		"set_robust_list": 273, "getrandom": 318, "rseq": 334,
	},
	Clone: 56, Kill: 62, TgKill: 234, Fcntl: 72, Clone3: 435,
	X32: true,
}

var arm64 = Arch{
	Name:  "arm64",
	Audit: 0xc00000b7, // AUDIT_ARCH_AARCH64
	Allowed: map[string]uint32{
		"eventfd2": 19, "epoll_create1": 20, "epoll_ctl": 21, "epoll_pwait": 22,
		"close": 57, "pipe2": 59, "lseek": 62, "read": 63, "write": 64, "readv": 65, "writev": 66,
		"fstat": 80, "exit": 93, "exit_group": 94, "futex": 98, "nanosleep": 101, "setitimer": 103,
		"timer_create": 107, "timer_settime": 110, "timer_delete": 111, "clock_gettime": 113,
		"clock_getres": 114, "clock_nanosleep": 115, "sched_getaffinity": 123, "sched_yield": 124,
		"restart_syscall": 128, "sigaltstack": 132, "rt_sigaction": 134, "rt_sigprocmask": 135,
		"rt_sigreturn": 139, "uname": 160, "getrlimit": 163, "gettimeofday": 169, "getpid": 172,
		"getppid": 173, "gettid": 178, "brk": 214, "munmap": 215, "mremap": 216, "mmap": 222,
		"mprotect": 226, "mincore": 232, "madvise": 233, "getrandom": 278, "set_robust_list": 99, "rseq": 293,
	},
	Clone: 220, Kill: 129, TgKill: 131, Fcntl: 25, Clone3: 435,
}

// Arches are the architectures the filter is built for; on any other the
// worker refuses to run on Linux.
var Arches = map[string]Arch{"amd64": amd64, "arm64": arm64}

// Instruction is one classic BPF instruction (struct sock_filter).
type Instruction struct {
	Code   uint16
	Jt, Jf uint8
	K      uint32
}

// BPF opcodes the filter uses.
const (
	bpfLdAbsW = 0x20 // BPF_LD | BPF_W | BPF_ABS
	bpfJeqK   = 0x15 // BPF_JMP | BPF_JEQ | BPF_K
	bpfJgeK   = 0x35 // BPF_JMP | BPF_JGE | BPF_K
	bpfJsetK  = 0x45 // BPF_JMP | BPF_JSET | BPF_K
	bpfRetK   = 0x06 // BPF_RET | BPF_K
)

// Offsets in struct seccomp_data (little endian on both architectures):
// argument i's low word is at offArg(i), its high word 4 bytes after.
const (
	offNr   = 0
	offArch = 4
)

func offArg(i int) uint32 { return 16 + 8*uint32(i) }

// Filter builds the program for a: pid is this process (kill and tgkill
// may name only it).
func Filter(a Arch, pid int) ([]Instruction, error) {
	if pid <= 0 {
		return nil, fmt.Errorf("sandbox: pid %d", pid)
	}
	// Labels are resolved after the program is laid out.
	type ins struct {
		Instruction
		jt, jf string // label of a jump target; "" = next instruction
	}
	var prog []ins
	add := func(code uint16, k uint32, jt, jf string) {
		prog = append(prog, ins{Instruction{Code: code, K: k}, jt, jf})
	}

	add(bpfLdAbsW, offArch, "", "")
	add(bpfJeqK, a.Audit, "", "kill")
	add(bpfLdAbsW, offNr, "", "")
	if a.X32 {
		add(bpfJgeK, x32Bit, "kill", "")
	}
	names := make([]string, 0, len(a.Allowed))
	for n := range a.Allowed {
		names = append(names, n)
	}
	sort.Slice(names, func(i, j int) bool { return a.Allowed[names[i]] < a.Allowed[names[j]] })
	for _, n := range names {
		add(bpfJeqK, a.Allowed[n], "allow", "")
	}
	add(bpfJeqK, a.Clone, "clone", "")
	add(bpfJeqK, a.Kill, "self", "")
	add(bpfJeqK, a.TgKill, "self", "")
	add(bpfJeqK, a.Fcntl, "fcntl", "")
	add(bpfJeqK, a.Clone3, "enosys", "")
	add(bpfRetK, retErrno|errnoEPERM, "", "")
	labels := map[string]int{}
	// clone: the flags (an unsigned long) are exactly a thread's.
	labels["clone"] = len(prog)
	add(bpfLdAbsW, offArg(0)+4, "", "")
	add(bpfJeqK, 0, "", "deny")
	add(bpfLdAbsW, offArg(0), "", "")
	add(bpfJeqK, cloneGo, "allow", "")
	add(bpfJeqK, cloneGoTLS, "allow", "")
	add(bpfJeqK, cloneGlibc, "allow", "deny")
	// kill, tgkill: the pid (an int) is this process.
	labels["self"] = len(prog)
	add(bpfLdAbsW, offArg(0), "", "")
	add(bpfJeqK, uint32(pid), "allow", "deny")
	// fcntl: the command (an unsigned int) is one the runtime uses, and an
	// F_SETFL does not set O_ASYNC (the kernel reads both as 32 bits).
	labels["fcntl"] = len(prog)
	add(bpfLdAbsW, offArg(1), "", "")
	add(bpfJeqK, fGetFD, "allow", "")
	add(bpfJeqK, fSetFD, "allow", "")
	add(bpfJeqK, fGetFL, "allow", "")
	add(bpfJeqK, fDupFDCloexec, "allow", "")
	add(bpfJeqK, fSetFL, "", "deny")
	add(bpfLdAbsW, offArg(2), "", "")
	add(bpfJsetK, oAsync, "deny", "allow")
	labels["enosys"] = len(prog)
	add(bpfRetK, retErrno|errnoENOSYS, "", "")
	labels["deny"] = len(prog)
	add(bpfRetK, retErrno|errnoEPERM, "", "")
	labels["allow"] = len(prog)
	add(bpfRetK, retAllow, "", "")
	labels["kill"] = len(prog)
	add(bpfRetK, retKillProcess, "", "")

	out := make([]Instruction, len(prog))
	for i, p := range prog {
		out[i] = p.Instruction
		for _, j := range []struct {
			label string
			dst   *uint8
		}{{p.jt, &out[i].Jt}, {p.jf, &out[i].Jf}} {
			if j.label == "" {
				continue
			}
			at, ok := labels[j.label]
			if !ok {
				return nil, fmt.Errorf("sandbox: no label %q", j.label)
			}
			off := at - i - 1
			if off < 0 || off > 255 {
				return nil, fmt.Errorf("sandbox: jump to %q out of range (%d)", j.label, off)
			}
			*j.dst = uint8(off)
		}
	}
	return out, nil
}
