package sandbox

import (
	"encoding/binary"
	"testing"
)

// run interprets prog (classic BPF, the subset Filter emits) over a
// seccomp_data, as the kernel would.
func run(t *testing.T, prog []Instruction, arch uint32, nr uint32, arg0 uint64) uint32 {
	t.Helper()
	data := make([]byte, 64)
	binary.LittleEndian.PutUint32(data[offNr:], nr)
	binary.LittleEndian.PutUint32(data[offArch:], arch)
	binary.LittleEndian.PutUint64(data[offArg0Low:], arg0)
	var acc uint32
	for pc := 0; pc < len(prog); pc++ {
		in := prog[pc]
		switch in.Code {
		case bpfLdAbsW:
			acc = binary.LittleEndian.Uint32(data[in.K:])
		case bpfJeqK, bpfJgeK, bpfJsetK:
			var hit bool
			switch in.Code {
			case bpfJeqK:
				hit = acc == in.K
			case bpfJgeK:
				hit = acc >= in.K
			default:
				hit = acc&in.K != 0
			}
			if hit {
				pc += int(in.Jt)
			} else {
				pc += int(in.Jf)
			}
		case bpfRetK:
			return in.K
		default:
			t.Fatalf("pc %d: opcode %#x the interpreter does not know", pc, in.Code)
		}
	}
	t.Fatal("the program fell off its end")
	return 0
}

// The filter of each architecture, run on its data: the allow-list passes,
// what a compromised worker would reach for is EPERM, a process clone and
// a signal to another process are EPERM, clone3 is ENOSYS, another
// architecture's (or x32's) call kills.
func TestFilterDecisions(t *testing.T) {
	const pid = 4242
	nums := map[string]map[string]uint32{
		"amd64": {"open": 2, "openat": 257, "socket": 41, "connect": 42, "bind": 49, "execve": 59, "execveat": 322,
			"ptrace": 101, "process_vm_readv": 310, "process_vm_writev": 311, "prlimit64": 302, "tkill": 200,
			"fork": 57, "vfork": 58, "ioctl": 16, "newfstatat": 262, "io_uring_setup": 425, "bpf": 321,
			"pidfd_send_signal": 424, "setpriority": 141, "sched_setaffinity": 203, "prctl": 157, "seccomp": 317},
		"arm64": {"openat": 56, "socket": 198, "connect": 203, "bind": 200, "execve": 221, "execveat": 281,
			"ptrace": 117, "process_vm_readv": 270, "process_vm_writev": 271, "prlimit64": 261, "tkill": 130,
			"ioctl": 29, "newfstatat": 79, "io_uring_setup": 425, "bpf": 280, "pidfd_send_signal": 424,
			"setpriority": 140, "sched_setaffinity": 122, "prctl": 167, "seccomp": 277},
	}
	for name, a := range Arches {
		t.Run(name, func(t *testing.T) {
			prog, err := Filter(a, pid)
			if err != nil {
				t.Fatal(err)
			}
			if len(prog) > 255 {
				t.Fatalf("%d instructions", len(prog))
			}
			for sys, nr := range a.Allowed {
				if got := run(t, prog, a.Audit, nr, 0); got != retAllow {
					t.Errorf("%s (%d): %#x, want allow", sys, nr, got)
				}
			}
			for sys, nr := range nums[name] {
				if _, listed := a.Allowed[sys]; listed {
					t.Fatalf("%s is on the allow-list", sys)
				}
				if got := run(t, prog, a.Audit, nr, 0); got != retErrno|errnoEPERM {
					t.Errorf("%s (%d): %#x, want EPERM", sys, nr, got)
				}
			}
			const threadFlags = 0x100 | 0x200 | 0x400 | 0x800 | cloneThread | 0x40000 // VM FS FILES SIGHAND THREAD SYSVSEM
			if got := run(t, prog, a.Audit, a.Clone, threadFlags); got != retAllow {
				t.Errorf("clone of a thread: %#x", got)
			}
			if got := run(t, prog, a.Audit, a.Clone, 0x4000|0x100|17); got != retErrno|errnoEPERM { // CLONE_VFORK|CLONE_VM|SIGCHLD
				t.Errorf("clone of a process: %#x", got)
			}
			if got := run(t, prog, a.Audit, a.Clone3, 0); got != retErrno|errnoENOSYS {
				t.Errorf("clone3: %#x, want ENOSYS", got)
			}
			for _, sig := range []uint32{a.Kill, a.TgKill} {
				if got := run(t, prog, a.Audit, sig, pid); got != retAllow {
					t.Errorf("signal %d to itself: %#x", sig, got)
				}
				if got := run(t, prog, a.Audit, sig, pid+1); got != retErrno|errnoEPERM {
					t.Errorf("signal %d to another process: %#x", sig, got)
				}
				if got := run(t, prog, a.Audit, sig, 0xffffffff); got != retErrno|errnoEPERM { // -1: every process
					t.Errorf("signal %d to every process: %#x", sig, got)
				}
			}
			for other, o := range Arches {
				if other == name {
					continue
				}
				if got := run(t, prog, o.Audit, a.Allowed["read"], 0); got != retKillProcess {
					t.Errorf("a %s call under the %s filter: %#x, want kill", other, name, got)
				}
			}
			if a.X32 {
				if got := run(t, prog, a.Audit, x32Bit|a.Allowed["read"], 0); got != retKillProcess {
					t.Errorf("an x32 call: %#x, want kill", got)
				}
			}
		})
	}
}

func TestFilterRefusesNoPid(t *testing.T) {
	if _, err := Filter(amd64, 0); err == nil {
		t.Fatal("a filter for pid 0")
	}
}
