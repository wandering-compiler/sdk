//go:build linux

package sandbox

// The layers on a real kernel: the test binary re-executes itself as a
// probe (`__sandbox-probe <layers> <probe> [arg]`), applies the layers named
// and tries what a compromised worker would. Landlock is best effort: where
// the kernel (or a container's seccomp profile) has none, or the binary has
// cgo, its test skips — unless W17_REQUIRE_SSR_ISOLATION=1 (CI) makes that a
// failure.

import (
	"bufio"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

const probeArg = "__sandbox-probe"

// probeEnv is a probe's whole environment. A cgo build's probe (the race
// detector's, or `go test` with cgo on) has glibc's malloc arenas bounded
// to one, as procengine bounds a cgo worker's (wire.EnvCgoArenas): each
// otherwise reserves 64 MiB of address space, more than RLIMIT_AS leaves on
// a host with many cores.
var probeEnv = []string{"GOMAXPROCS=2", "MALLOC_ARENA_MAX=1"}

func TestMain(m *testing.M) {
	if len(os.Args) > 3 && os.Args[1] == probeArg {
		os.Exit(probeMain(os.Args[2], os.Args[3], os.Args[4:]))
	}
	os.Exit(m.Run())
}

func probeMain(layers, probe string, args []string) int {
	has := func(s string) bool { return strings.Contains(","+layers+",", ","+s+",") }
	l := Limits{Heap: 16 << 20, Threads: 64, UID: 65534, Parent: os.Getppid(), AllowCgo: !has("nocgo")}
	var rep Report
	runtime.LockOSThread()
	if layers == "all" || has("all") {
		var err error
		if rep, err = Apply(l); err != nil {
			fmt.Println("apply:", err)
			return 3
		}
	} else {
		if has("rlimits") {
			if err := setRlimits(l, &rep); err != nil {
				fmt.Println("rlimits:", err)
				return 3
			}
		}
		all := false
		if has("nnp") {
			var err error
			if all, err = noNewPrivs(); err != nil {
				fmt.Println("nnp:", err)
				return 3
			}
		}
		if has("landlock") {
			if err := landlock(all, true, &rep); err != nil {
				fmt.Println("landlock:", err)
				return 3
			}
		}
		if has("seccomp") {
			if err := installSeccomp(Arches[runtime.GOARCH]); err != nil {
				fmt.Println("seccomp:", err)
				return 3
			}
		}
	}
	runtime.UnlockOSThread()
	fmt.Println("report:", rep.String())
	switch probe {
	case "escape":
		escape(args)
	case "runtime":
		confinedRuntime()
	case "sleep":
		fmt.Println("ready")
		time.Sleep(time.Minute)
	case "sigio":
		sigio()
	case "threads":
		n, _ := strconv.Atoi(args[0])
		debug.SetMaxThreads(1 << 20) // what a compromised worker would do first
		started := make(chan struct{}, n)
		for i := 0; i < n; i++ {
			go func() {
				runtime.LockOSThread()
				started <- struct{}{}
				time.Sleep(time.Minute)
			}()
		}
		for i := 0; i < n; i++ {
			<-started
		}
		fmt.Println("started", n)
	case "alloc":
		var keep [][]byte
		for i := 0; i < 1024; i++ { // up to 1 GiB, every page touched
			b := make([]byte, 1<<20)
			for j := 0; j < len(b); j += 4096 {
				b[j] = 1
			}
			keep = append(keep, b)
		}
		fmt.Println("survived", len(keep))
	}
	return 0
}

// errName is a probe result: "ok", or the errno's name.
func errName(err error) string {
	if err == nil {
		return "ok"
	}
	var en syscall.Errno
	if errors.As(err, &en) {
		return unix.ErrnoName(en)
	}
	return "error: " + err.Error()
}

func escape(args []string) {
	try := func(name string, err error) { fmt.Printf("%s=%s\n", name, errName(err)) }
	f, err := os.Open("/etc/hostname")
	if err == nil {
		_ = f.Close()
	}
	try("open", err)
	f, err = os.OpenFile(filepath.Join(os.TempDir(), fmt.Sprintf("w17-sandbox-%d", os.Getpid())), os.O_CREATE|os.O_WRONLY, 0o600)
	if err == nil {
		_ = f.Close()
		_ = os.Remove(f.Name())
	}
	try("create", err)
	fd, err := syscall.Socket(syscall.AF_INET, syscall.SOCK_STREAM, 0)
	if err == nil {
		_ = syscall.Close(fd)
	}
	try("socket", err)
	fd, err = syscall.Socket(syscall.AF_UNIX, syscall.SOCK_STREAM, 0)
	if err == nil {
		_ = syscall.Close(fd)
	}
	try("unix-socket", err)
	if len(args) > 0 {
		c, err := net.DialTimeout("tcp", args[0], time.Second)
		if err == nil {
			_ = c.Close()
		}
		try("dial", err)
	}
	try("exec", exec.Command("/bin/true").Run())
	try("kill-parent", syscall.Kill(os.Getppid(), 0))
	try("ptrace-parent", syscall.PtraceAttach(os.Getppid()))
	var lim unix.Rlimit
	try("prlimit-parent", unix.Prlimit(os.Getppid(), unix.RLIMIT_NOFILE, nil, &lim))
}

// sigio tries to make the kernel signal its parent on I/O of its stdin:
// the owner, the signal, O_ASYNC.
func sigio() {
	try := func(name string, err error) { fmt.Printf("%s=%s\n", name, errName(err)) }
	_, err := unix.FcntlInt(0, unix.F_SETOWN, os.Getppid())
	try("setown", err)
	_, err = unix.FcntlInt(0, unix.F_SETSIG, int(syscall.SIGUSR1))
	try("setsig", err)
	fl, err := unix.FcntlInt(0, unix.F_GETFL, 0)
	try("getfl", err)
	_, err = unix.FcntlInt(0, unix.F_SETFL, fl|unix.O_ASYNC)
	try("setfl-async", err)
	_, err = unix.FcntlInt(0, unix.F_SETFL, fl|unix.O_NONBLOCK)
	try("setfl-nonblock", err)
	_, err = unix.FcntlInt(0, unix.F_SETPIPE_SZ, 1<<20)
	try("setpipe-sz", err)
}

// confinedRuntime makes the Go runtime do what a render makes it do: start
// threads (blocking syscalls on many goroutines), collect garbage, sleep,
// preempt a busy goroutine, read the clock and random numbers.
func confinedRuntime() {
	var p [2]int
	if err := syscall.Pipe2(p[:], syscall.O_CLOEXEC); err != nil {
		fmt.Println("pipe2:", err)
		return
	}
	done := make(chan struct{})
	for i := 0; i < 32; i++ {
		go func() {
			b := make([]byte, 1)
			_, _ = syscall.Read(p[0], b) // blocks a thread each
			done <- struct{}{}
		}()
	}
	time.Sleep(50 * time.Millisecond)
	spin := make(chan struct{})
	go func() {
		n := 0
		for i := 0; i < 2e9; i++ {
			n += i
		}
		_ = n
		close(spin)
	}()
	junk := make([][]byte, 0, 200)
	for i := 0; i < 200; i++ {
		junk = append(junk, make([]byte, 256<<10))
	}
	kept := len(junk)
	junk = junk[:0]
	runtime.GC()
	_, _ = syscall.Write(p[1], make([]byte, 32))
	for i := 0; i < 32; i++ {
		<-done
	}
	select {
	case <-spin:
	case <-time.After(30 * time.Second):
		fmt.Println("spin never ended")
		return
	}
	b := make([]byte, 16)
	if _, err := unix.Getrandom(b, 0); err != nil {
		fmt.Println("getrandom:", err)
		return
	}
	fmt.Println("runtime ok", runtime.NumGoroutine() > 0, time.Now().Year() > 2000, kept-200+len(junk))
}

func probe(t *testing.T, layers, name string, args ...string) (string, error) {
	t.Helper()
	cmd := exec.Command(os.Args[0], append([]string{probeArg, layers, name}, args...)...)
	cmd.Env = probeEnv
	out, err := cmd.CombinedOutput()
	return string(out), err
}

func requireIsolation() bool { return os.Getenv("W17_REQUIRE_SSR_ISOLATION") == "1" }

func field(out, name string) string {
	for _, l := range strings.Split(out, "\n") {
		if v, ok := strings.CutPrefix(l, name+"="); ok {
			return v
		}
	}
	return "missing"
}

// Break-proof: under the seccomp filter (alone, without Landlock) a
// confined process can open no file, create none, make no socket, dial
// nothing, exec nothing, and cannot signal, trace or re-limit its parent.
func TestSeccompRefusesEscapes(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	accepted := make(chan struct{}, 1)
	go func() {
		if c, err := ln.Accept(); err == nil {
			_ = c.Close()
			accepted <- struct{}{}
		}
	}()
	out, err := probe(t, "rlimits,nnp,seccomp", "escape", ln.Addr().String())
	if err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	for _, name := range []string{"open", "create", "socket", "unix-socket", "dial", "exec", "kill-parent", "ptrace-parent", "prlimit-parent"} {
		if got := field(out, name); got != "EPERM" && !(name == "dial" && strings.Contains(got, "operation not permitted")) {
			t.Errorf("%s: %s, want EPERM\n%s", name, got, out)
		}
	}
	select {
	case <-accepted:
		t.Error("the confined process connected")
	case <-time.After(100 * time.Millisecond):
	}
	// The control: unconfined, the same probe opens and connects.
	out, err = probe(t, "", "escape", ln.Addr().String())
	if err != nil || field(out, "open") != "ok" || field(out, "dial") != "ok" {
		t.Fatalf("unconfined control: %v\n%s", err, out)
	}
}

// Break-proof: the Go runtime runs under every layer — threads, garbage
// collection, preemption, sleep, the clock, random numbers.
func TestRuntimeRunsConfined(t *testing.T) {
	out, err := probe(t, "all", "runtime")
	if err != nil || !strings.Contains(out, "runtime ok true true 0") {
		t.Fatalf("%v\n%s", err, out)
	}
	t.Logf("kernel Landlock ABI %d, uid %d; %s", LandlockABI(), os.Geteuid(), strings.SplitN(out, "\n", 2)[0])
	if !strings.Contains(out, "seccomp "+runtime.GOARCH) || !strings.Contains(out, "no_new_privs") || !strings.Contains(out, "rlimits") {
		t.Fatalf("report: %s", out)
	}
	if requireIsolation() && !strings.Contains(out, "landlock abi") {
		t.Fatalf("W17_REQUIRE_SSR_ISOLATION=1 and Landlock was not applied: %s", out)
	}
}

// Break-proof: Landlock alone (no seccomp) refuses every file — reading one
// that exists, creating one.
func TestLandlockRefusesFiles(t *testing.T) {
	if abi := LandlockABI(); abi <= 0 {
		if requireIsolation() {
			t.Fatal("W17_REQUIRE_SSR_ISOLATION=1 and the kernel offers no Landlock ABI here")
		}
		t.Skip("no Landlock here (old kernel, not an enabled LSM, or refused by the container's seccomp profile)")
	}
	out, err := probe(t, "nnp,landlock", "escape")
	if err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	if strings.Contains(out, "a cgo binary") {
		if requireIsolation() {
			t.Fatalf("W17_REQUIRE_SSR_ISOLATION=1 and this test binary has cgo (run it with CGO_ENABLED=0): %s", out)
		}
		t.Skip("a cgo test binary cannot apply Landlock to every thread (CGO_ENABLED=0 runs it)")
	}
	for _, name := range []string{"open", "create"} {
		if got := field(out, name); got != "EACCES" {
			t.Errorf("%s: %s, want EACCES\n%s", name, got, out)
		}
	}
}

// Break-proof: RLIMIT_AS is a wall — an allocation the Go heap would grant
// stops the process at the limit (the same allocation unconfined completes).
func TestAddressSpaceLimit(t *testing.T) {
	if raceBuild {
		t.Skip("a race-detector build gets no RLIMIT_AS (the CGO_ENABLED=0 lane runs this)")
	}
	out, err := probe(t, "rlimits", "alloc")
	if err == nil || strings.Contains(out, "survived") || !strings.Contains(out, "out of memory") {
		t.Fatalf("confined: %v\n%.2000s", err, out)
	}
	out, err = probe(t, "", "alloc")
	if err != nil || !strings.Contains(out, "survived 1024") {
		t.Fatalf("unconfined control: %v\n%.2000s", err, out)
	}
}

// Break-proof (review 2, H1): a confined process cannot have the kernel
// signal its parent on I/O — F_SETOWN, F_SETSIG and O_ASYNC are refused,
// while the fcntl commands the Go runtime uses still work — and the parent
// gets no signal when it writes to the child's stdin.
func TestSeccompRefusesSigioToTheParent(t *testing.T) {
	sig := make(chan os.Signal, 4)
	signal.Notify(sig, syscall.SIGUSR1, syscall.SIGIO)
	defer signal.Stop(sig)
	cmd := exec.Command(os.Args[0], probeArg, "rlimits,nnp,seccomp", "sigio")
	cmd.Env = probeEnv
	in, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	var lines []string
	sc := bufio.NewScanner(out)
	for sc.Scan() {
		lines = append(lines, sc.Text())
		if strings.HasPrefix(sc.Text(), "setpipe-sz=") {
			break
		}
	}
	// The parent writes to the child's stdin: with an owner and O_ASYNC
	// set, the kernel would send SIGUSR1 now.
	_, _ = in.Write([]byte("wake"))
	_ = in.Close()
	_ = cmd.Wait()
	got := strings.Join(lines, "\n")
	for name, want := range map[string]string{"setown": "EPERM", "setsig": "EPERM", "setfl-async": "EPERM", "setpipe-sz": "EPERM", "getfl": "ok", "setfl-nonblock": "ok"} {
		if f := field(got, name); f != want {
			t.Errorf("%s: %s, want %s\n%s", name, f, want, got)
		}
	}
	select {
	case s := <-sig:
		t.Fatalf("the parent received %v from the confined process", s)
	case <-time.After(300 * time.Millisecond):
	}
}

// Break-proof (review 2, M1): a confined process that starts threads
// without end (its runtime's own thread cap lifted, as a compromised worker
// would) stops at the task limit — it dies, the parent keeps starting
// threads. A process still root has no such limit; the CI lane runs as
// root and switches to an unprivileged user, a developer's lane runs as
// one.
func TestSandboxBoundsThreads(t *testing.T) {
	out, err := probe(t, "all", "threads", "3000")
	if err == nil || strings.Contains(out, "started 3000") {
		t.Fatalf("the confined process started 3000 threads: %v\n%.3000s", err, out)
	}
	// The runtime's own words, or glibc's in a cgo binary.
	stopped := strings.Contains(out, "failed to create new OS thread") || strings.Contains(out, "pthread_create failed: Resource temporarily unavailable")
	if !strings.Contains(out, "RLIMIT_NPROC") || !stopped {
		t.Fatalf("not stopped by the task limit: %v\n%.3000s", err, out)
	}
	// The parent is not starved.
	done := make(chan struct{})
	for i := 0; i < 50; i++ {
		go func() {
			runtime.LockOSThread()
			done <- struct{}{}
		}()
	}
	for i := 0; i < 50; i++ {
		<-done
	}
	// Unconfined, the same probe starts them all.
	out, err = probe(t, "", "threads", "300")
	if err != nil || !strings.Contains(out, "started 300") {
		t.Fatalf("unconfined control: %v\n%.2000s", err, out)
	}
}

// confined starts a probe under every layer that sleeps once confined, and
// returns its report and the first field of each line of its
// /proc/<pid>/status.
func confined(t *testing.T) (report string, st map[string]string) {
	t.Helper()
	cmd := exec.Command(os.Args[0], probeArg, "all", "sleep")
	cmd.Env = probeEnv
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cmd.Process.Kill(); _ = cmd.Wait() })
	sc := bufio.NewScanner(out)
	for sc.Scan() && sc.Text() != "ready" {
		report += sc.Text() + "\n"
	}
	b, err := os.ReadFile("/proc/" + strconv.Itoa(cmd.Process.Pid) + "/status")
	if err != nil {
		t.Fatalf("%v (%s)", err, report)
	}
	st = map[string]string{}
	for _, l := range strings.Split(string(b), "\n") {
		if k, v, ok := strings.Cut(l, ":"); ok {
			if f := strings.Fields(v); len(f) > 0 {
				st[k] = f[0]
			}
		}
	}
	return report, st
}

// Break-proof (review 2, L3): a confined process holds no capability, and
// one started as root runs as the unprivileged user.
func TestSandboxDropsPrivileges(t *testing.T) {
	report, st := confined(t)
	for _, f := range []string{"CapInh", "CapPrm", "CapEff", "CapAmb"} {
		if st[f] != "0000000000000000" {
			t.Errorf("%s: %s, want none (%s)", f, st[f], report)
		}
	}
	if os.Geteuid() == 0 {
		if !strings.Contains(report, "user 65534") || st["Uid"] != "65534" || st["Gid"] != "65534" {
			t.Errorf("started as root, still uid %s gid %s: %s", st["Uid"], st["Gid"], report)
		}
		if st["CapBnd"] != "0000000000000000" && !cgoBuild && refusedHardening() != "setpcap" {
			t.Errorf("bounding set %s", st["CapBnd"])
		}
	} else {
		t.Logf("not root here (uid %d): no switch to test; %s", os.Geteuid(), report)
	}
}

// refusedHardening names what the container this test runs in refuses
// (W17_SSR_REFUSED_HARDENING): "securebits" — its seccomp profile
// (testdata/seccomp-refuse-securebits.json) answers PR_SET_SECUREBITS with
// EINVAL (gVisor refuses it with EPERM; any errno but ENOTSUP takes the
// same path); "setpcap" — it runs without CAP_SETPCAP (`--cap-drop
// SETPCAP`), so the securebits and the bounding set are both refused with
// EPERM; "" where nothing is.
func refusedHardening() string { return os.Getenv("W17_SSR_REFUSED_HARDENING") }

// Break-proof: a worker started as root whose kernel refuses the
// securebits (gVisor) or the bounding set (no CAP_SETPCAP) still switches
// to the unprivileged user, holds no capability and is bounded by the task
// limit; what was refused is reported. CI runs it as root in such a
// container; elsewhere it skips.
func TestSandboxSwitchesUserWhenHardeningIsRefused(t *testing.T) {
	want := map[string][]string{
		"securebits": {"securebits (PR_SET_SECUREBITS: invalid argument)"},
		"setpcap": {
			"securebits (PR_SET_SECUREBITS: operation not permitted)",
			"bounding set (PR_CAPBSET_DROP 0: operation not permitted)",
		},
	}[refusedHardening()]
	switch {
	case refusedHardening() == "":
		t.Skip("W17_SSR_REFUSED_HARDENING is unset: run as root under testdata/seccomp-refuse-securebits.json, or with --cap-drop SETPCAP (CI does both)")
	case want == nil:
		t.Fatalf("W17_SSR_REFUSED_HARDENING=%q: want securebits or setpcap", refusedHardening())
	case os.Geteuid() != 0:
		t.Fatalf("W17_SSR_REFUSED_HARDENING is set and this runs as uid %d: it needs root", os.Geteuid())
	case cgoBuild:
		t.Fatal("W17_SSR_REFUSED_HARDENING is set and this is a cgo build, which sets neither: build with CGO_ENABLED=0")
	}
	report, st := confined(t)
	t.Logf("W17_SSR_REFUSED_HARDENING=%s: %s", refusedHardening(), strings.TrimSpace(report))
	for _, w := range want {
		if !strings.Contains(report, w) {
			t.Errorf("the report does not say %q: %s", w, report)
		}
	}
	if !strings.Contains(report, "user 65534") || st["Uid"] != "65534" || st["Gid"] != "65534" {
		t.Errorf("started as root, still uid %s gid %s: %s", st["Uid"], st["Gid"], report)
	}
	for _, f := range []string{"CapInh", "CapPrm", "CapEff", "CapAmb"} {
		if st[f] != "0000000000000000" {
			t.Errorf("%s: %s, want none (%s)", f, st[f], report)
		}
	}
	if !strings.Contains(report, "threads (RLIMIT_NPROC") || strings.Contains(report, "user switch (") || strings.Contains(report, "thread limit") {
		t.Errorf("want the task limit and no missing user switch: %s", report)
	}
	if refusedHardening() == "securebits" && st["CapBnd"] != "0000000000000000" {
		t.Errorf("bounding set %s: only the securebits are refused (%s)", st["CapBnd"], report)
	}
}
