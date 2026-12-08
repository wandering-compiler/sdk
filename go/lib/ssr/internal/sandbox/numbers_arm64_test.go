//go:build linux && arm64

package sandbox

import "golang.org/x/sys/unix"

// The allow-list's numbers, as golang.org/x/sys/unix has them for arm64.
var kernelNumbers = map[string]uintptr{
	"rseq":              unix.SYS_RSEQ,
	"set_robust_list":   unix.SYS_SET_ROBUST_LIST,
	"brk":               unix.SYS_BRK,
	"clock_getres":      unix.SYS_CLOCK_GETRES,
	"clock_gettime":     unix.SYS_CLOCK_GETTIME,
	"clock_nanosleep":   unix.SYS_CLOCK_NANOSLEEP,
	"close":             unix.SYS_CLOSE,
	"epoll_create1":     unix.SYS_EPOLL_CREATE1,
	"epoll_ctl":         unix.SYS_EPOLL_CTL,
	"epoll_pwait":       unix.SYS_EPOLL_PWAIT,
	"eventfd2":          unix.SYS_EVENTFD2,
	"exit":              unix.SYS_EXIT,
	"exit_group":        unix.SYS_EXIT_GROUP,
	"fcntl":             unix.SYS_FCNTL,
	"fstat":             unix.SYS_FSTAT,
	"futex":             unix.SYS_FUTEX,
	"getpid":            unix.SYS_GETPID,
	"getppid":           unix.SYS_GETPPID,
	"getrandom":         unix.SYS_GETRANDOM,
	"getrlimit":         unix.SYS_GETRLIMIT,
	"gettid":            unix.SYS_GETTID,
	"gettimeofday":      unix.SYS_GETTIMEOFDAY,
	"lseek":             unix.SYS_LSEEK,
	"madvise":           unix.SYS_MADVISE,
	"mincore":           unix.SYS_MINCORE,
	"mmap":              unix.SYS_MMAP,
	"mprotect":          unix.SYS_MPROTECT,
	"mremap":            unix.SYS_MREMAP,
	"munmap":            unix.SYS_MUNMAP,
	"nanosleep":         unix.SYS_NANOSLEEP,
	"pipe2":             unix.SYS_PIPE2,
	"read":              unix.SYS_READ,
	"readv":             unix.SYS_READV,
	"restart_syscall":   unix.SYS_RESTART_SYSCALL,
	"rt_sigaction":      unix.SYS_RT_SIGACTION,
	"rt_sigprocmask":    unix.SYS_RT_SIGPROCMASK,
	"rt_sigreturn":      unix.SYS_RT_SIGRETURN,
	"sched_getaffinity": unix.SYS_SCHED_GETAFFINITY,
	"sched_yield":       unix.SYS_SCHED_YIELD,
	"setitimer":         unix.SYS_SETITIMER,
	"sigaltstack":       unix.SYS_SIGALTSTACK,
	"timer_create":      unix.SYS_TIMER_CREATE,
	"timer_delete":      unix.SYS_TIMER_DELETE,
	"timer_settime":     unix.SYS_TIMER_SETTIME,
	"uname":             unix.SYS_UNAME,
	"write":             unix.SYS_WRITE,
	"writev":            unix.SYS_WRITEV,
}

var kernelSpecial = [4]uintptr{unix.SYS_CLONE, unix.SYS_KILL, unix.SYS_TGKILL, unix.SYS_CLONE3}
