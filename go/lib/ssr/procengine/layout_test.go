//go:build unix

package procengine_test

// The layout: a few worker processes, several runtimes each, started when
// a render needs one and stopped with their last runtime; a failure
// recycles the process, a crash fails only the renders of that process.

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wandering-compiler/sdk/go/lib/ssr"
	"github.com/wandering-compiler/sdk/go/lib/ssr/procengine"
)

func pidOf(t *testing.T, rt ssr.Runtime) int {
	t.Helper()
	pid := procengine.PID(rt)
	if pid <= 0 {
		t.Fatalf("runtime with no process: %d", pid)
	}
	return pid
}

// pool.max is divided among the processes: four runtimes, two processes,
// two runtimes each — the second process started only when the first is
// full.
func TestRuntimesShareTheirProcesses(t *testing.T) {
	e := newProbe(t, procengine.Options{})
	e.SizePool(ssr.PoolShape{Max: 4, Processes: 2})
	a := spawnProbe(t, e)
	b := spawnProbe(t, e)
	if pidOf(t, a) != pidOf(t, b) {
		t.Fatalf("the second runtime started a process while the first had room: %d %d", pidOf(t, a), pidOf(t, b))
	}
	if n := len(e.Workers()); n != 1 {
		t.Fatalf("%d processes for two runtimes, want 1", n)
	}
	c := spawnProbe(t, e)
	d := spawnProbe(t, e)
	if pidOf(t, c) == pidOf(t, a) || pidOf(t, c) != pidOf(t, d) {
		t.Fatalf("runtimes 3 and 4 in %d %d, the first two in %d", pidOf(t, c), pidOf(t, d), pidOf(t, a))
	}
	if n := len(e.Workers()); n != 2 {
		t.Fatalf("%d processes for four runtimes, want 2", n)
	}
	// Two renders on one process at once.
	var wg sync.WaitGroup
	start := time.Now()
	for _, rt := range []ssr.Runtime{a, b} {
		wg.Add(1)
		go func(rt ssr.Runtime) {
			defer wg.Done()
			if res, err := renderPath(rt, "/slow", 5*time.Second, nopHost{}); err != nil || !strings.HasPrefix(res.HTML, "slow pid") {
				t.Errorf("%+v %v", res, err)
			}
		}(rt)
	}
	wg.Wait()
	if took := time.Since(start); took > 550*time.Millisecond {
		t.Fatalf("two 300 ms renders on one process took %s: not concurrent", took)
	}
}

// Break-proof: a process that crashes fails the renders in progress in it
// — all of them — and no other: the other process's render completes, and
// a new runtime starts a new process.
func TestCrashFailsOnlyThatProcess(t *testing.T) {
	e := newProbe(t, procengine.Options{})
	e.SizePool(ssr.PoolShape{Max: 4, Processes: 2})
	a1, a2 := spawnProbe(t, e), spawnProbe(t, e)
	b1 := spawnProbe(t, e)
	if pidOf(t, a1) != pidOf(t, a2) || pidOf(t, b1) == pidOf(t, a1) {
		t.Fatal("layout")
	}
	type out struct {
		res ssr.Result
		err error
	}
	slowA, slowB := make(chan out, 1), make(chan out, 1)
	go func() { r, err := renderPath(a2, "/slow", 5*time.Second, nopHost{}); slowA <- out{r, err} }()
	go func() { r, err := renderPath(b1, "/slow", 5*time.Second, nopHost{}); slowB <- out{r, err} }()
	time.Sleep(50 * time.Millisecond)
	_, err := renderPath(a1, "/exit", 5*time.Second, nopHost{})
	var xe *procengine.ExitError
	if !errors.As(err, &xe) {
		t.Fatalf("the crashing render: %v", err)
	}
	if o := <-slowA; !errors.As(o.err, &xe) {
		t.Fatalf("the other render of the crashed process: %+v %v, want its ExitError", o.res, o.err)
	}
	if o := <-slowB; o.err != nil || !strings.Contains(o.res.HTML, "slow pid "+strconv.Itoa(pidOf(t, b1))) {
		t.Fatalf("the other process's render: %+v %v", o.res, o.err)
	}
	for _, rt := range []ssr.Runtime{a1, a2} {
		if r, ok := rt.(ssr.Retirer); !ok || !r.Retired() {
			t.Fatal("a runtime of the crashed process is not retired")
		}
	}
	_ = a1.Close()
	_ = a2.Close()
	c := spawnProbe(t, e)
	if pidOf(t, c) == pidOf(t, a1) {
		t.Fatal("a new runtime in the dead process")
	}
	if res, err := renderPath(c, "/ok", 5*time.Second, nopHost{}); err != nil || !strings.HasPrefix(res.HTML, "ok /ok") {
		t.Fatalf("after the crash: %+v %v", res, err)
	}
}

// A process is recycled after ProcessRenders renders and after a failed
// render: its runtimes say they are retired (the pool closes them), new
// runtimes go to a new process, and it ends with its last runtime.
func TestProcessIsRecycled(t *testing.T) {
	t.Run("renders", func(t *testing.T) {
		e := newProbe(t, procengine.Options{ProcessRenders: 3})
		e.SizePool(ssr.PoolShape{Max: 2, Processes: 1})
		a := spawnProbe(t, e)
		old := pidOf(t, a)
		for i := 0; i < 3; i++ {
			if _, err := renderPath(a, "/ok", 5*time.Second, nopHost{}); err != nil {
				t.Fatal(err)
			}
		}
		if !a.(ssr.Retirer).Retired() {
			t.Fatal("not retired after ProcessRenders renders")
		}
		b := spawnProbe(t, e)
		if pidOf(t, b) == old {
			t.Fatal("a new runtime in the recycled process")
		}
		_ = a.Close()
		waitGone(t, old)
	})
	t.Run("failure", func(t *testing.T) {
		e := newProbe(t, procengine.Options{})
		e.SizePool(ssr.PoolShape{Max: 2, Processes: 1})
		a := spawnProbe(t, e)
		if _, err := renderPath(a, "/nope", 5*time.Second, nopHost{}); err == nil {
			t.Fatal("no error")
		}
		if !a.(ssr.Retirer).Retired() {
			t.Fatal("not retired after a failed render")
		}
		old := pidOf(t, a)
		_ = a.Close()
		waitGone(t, old)
	})
}

func waitGone(t *testing.T, pid int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if s := procState(pid); s == "" || s == "Z" {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("process %d still running", pid)
}

// Owner's rule: with pool.min 0 (the default) a gateway holds no worker
// while no bot asks: after the boot check and after pool.idle there is no
// process, and the next bot's request is served after a cold start.
func TestIdleLeavesNoWorker(t *testing.T) {
	e := newProbe(t, procengine.Options{})
	h, _ := newHandler(t, e, ssr.Config{Pool: ssr.PoolConfig{Idle: time.Second}})
	waitWorkers(t, e, 0)
	start := time.Now()
	if w := botGet(h, "/ok?n=1"); w.Code != 200 || !strings.Contains(w.Body.String(), "ok /ok") {
		t.Fatalf("cold: %d %q", w.Code, w.Body.String())
	}
	t.Logf("served after a cold start in %s", time.Since(start))
	if len(e.Workers()) != 1 {
		t.Fatalf("workers %v after a render, want 1", e.Workers())
	}
	waitWorkers(t, e, 0) // the reaper closes the idle runtime, its process ends
	if w := botGet(h, "/ok?n=2"); w.Code != 200 {
		t.Fatalf("after idle: %d %q", w.Code, w.Body.String())
	}
}

func waitWorkers(t *testing.T, e *procengine.Engine, n int) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for len(e.Workers()) != n && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if w := e.Workers(); len(w) != n {
		t.Fatalf("workers %v, want %d", w, n)
	}
}

// Owner's rule: a cold start is bounded by pool.spawn on its own — the
// render's render.timeout does not start before it, and one past it is 503
// with Retry-After and a ColdStartError.
func TestColdStartHasItsOwnBudget(t *testing.T) {
	e := newEngine(procengine.Options{Args: []string{probeArg}})
	t.Cleanup(func() { e.Close() })
	rep := &reports{ch: make(chan error, 64)}
	h, err := ssr.New(ssr.Config{Name: "web", MissPerMinute: -1, Timeout: 500 * time.Millisecond, Pool: ssr.PoolConfig{Spawn: 300 * time.Millisecond}},
		ssr.Deps{Engine: e, Bundle: ssr.Bundle{Name: "probe.js", Source: []byte("slow-spawn")}, Store: newStore(), StorePath: "ssr", Gateway: gatewayAPI{}, Report: rep.report})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(h.Close)
	for !h.Ready() {
		time.Sleep(5 * time.Millisecond)
	}
	w := botGet(h, "/ok")
	if w.Code != 503 || w.Header().Get("Retry-After") == "" {
		t.Fatalf("%d %q", w.Code, w.Body.String())
	}
	var ce *ssr.ColdStartError
	for {
		select {
		case err := <-rep.ch:
			if errors.As(err, &ce) {
				return
			}
		case <-time.After(3 * time.Second):
			t.Fatal("no ColdStartError reported")
		}
	}
}

// Break-proof (review 2, H1): a compromised worker cannot make the kernel
// signal the gateway on I/O of its pipes — F_SETOWN, F_SETSIG and O_ASYNC
// are refused, and the gateway gets nothing when it writes to the worker.
func TestWorkerCannotSignalTheGatewayThroughIO(t *testing.T) {
	linuxOnly(t)
	sig := make(chan os.Signal, 4)
	notifySignals(sig)
	defer stopSignals(sig)
	e := newProbe(t, procengine.Options{})
	rt := spawnProbe(t, e)
	res, err := renderPath(rt, "/sigio", 10*time.Second, nopHost{})
	if err != nil {
		t.Fatal(err)
	}
	for _, k := range []string{"setown", "setsig", "setfl"} {
		if !strings.Contains(res.HTML, `"`+k+`":"errno 1"`) {
			t.Errorf("%s not refused: %s", k, res.HTML)
		}
	}
	// The gateway writes to the worker's stdin (the next render).
	if _, err := renderPath(rt, "/ok", 10*time.Second, nopHost{}); err != nil {
		t.Fatal(err)
	}
	select {
	case s := <-sig:
		t.Fatalf("the gateway received %v from the confined worker", s)
	case <-time.After(500 * time.Millisecond):
	}
}

// Break-proof (review 2, M1): a compromised worker that starts threads
// without end dies at its task limit; the gateway keeps starting threads.
func TestThreadBombKillsTheWorkerNotTheGateway(t *testing.T) {
	linuxOnly(t)
	e := newProbe(t, procengine.Options{UID: procengine.DefaultUID})
	rt := spawnProbe(t, e)
	_, err := renderPath(rt, "/threads?n=5000", 20*time.Second, nopHost{})
	var xe *procengine.ExitError
	isExit := errors.As(err, &xe)
	// The runtime's words; a race build's thread sanitizer, and a cgo
	// build's abort in pthread_create (its stderr starts with the runtime's
	// dump), crash in their own way when a thread is refused.
	atLimit := isExit && (strings.Contains(xe.Stderr, "failed to create new OS thread") || strings.Contains(xe.Stderr, "pthread_create failed") || raceBuild || cgoBuild)
	if !atLimit {
		if os.Geteuid() == 0 && !strings.Contains(e.Isolation(), "user 65534") {
			t.Skipf("root without CAP_SETUID here: no thread bound (%s)", e.Isolation())
		}
		t.Fatalf("err = %v, want the worker's death at its thread limit (%s)", err, e.Isolation())
	}
	done := make(chan struct{})
	for i := 0; i < 64; i++ {
		go func() {
			runtime.LockOSThread()
			done <- struct{}{}
		}()
	}
	for i := 0; i < 64; i++ {
		<-done
	}
}

// Break-proof (review 2, L3): a worker holds no capability; one started as
// root runs as the unprivileged user.
func TestWorkerDropsPrivileges(t *testing.T) {
	linuxOnly(t)
	e := newProbe(t, procengine.Options{UID: procengine.DefaultUID})
	rt := spawnProbe(t, e)
	pid := pidOf(t, rt)
	for _, f := range []string{"CapPrm", "CapEff", "CapInh", "CapAmb"} {
		if v := procStatus(t, pid, f); v != "0000000000000000" {
			t.Errorf("%s: %s", f, v)
		}
	}
	if os.Geteuid() == 0 {
		if uid := strings.Fields(procStatus(t, pid, "Uid")); len(uid) == 0 || uid[0] != "65534" {
			t.Errorf("a worker of a root gateway runs as %v (%s)", uid, e.Isolation())
		}
	}
}

// Owner's layout: the worker runs from a sealed in-memory copy of the
// embedded program — no file on disk — and from a file only when one is
// named.
func TestWorkerRunsFromMemory(t *testing.T) {
	linuxOnly(t)
	e := newProbe(t, procengine.Options{})
	rt := spawnProbe(t, e)
	exe, err := os.Readlink("/proc/" + strconv.Itoa(pidOf(t, rt)) + "/exe")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(exe, "/memfd:w17-ssr-worker") {
		t.Fatalf("the worker runs %q, not the in-memory program", exe)
	}
	// Named: that file.
	named := newEngine(procengine.Options{WorkerPath: os.Args[0], Args: []string{probeArg}})
	t.Cleanup(named.Close)
	if err := named.Compile(context.Background(), ssr.Bundle{Name: "p.js", Source: []byte("p")}); err != nil {
		t.Fatal(err)
	}
	rt2, err := named.Spawn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rt2.Close() }()
	exe2, _ := os.Readlink("/proc/" + strconv.Itoa(pidOf(t, rt2)) + "/exe")
	if abs, _ := filepath.Abs(os.Args[0]); exe2 != abs {
		t.Fatalf("named program: the worker runs %q, want %q", exe2, abs)
	}
}

// The gateway's binary is never started as a worker (review 2, L4): with
// no program there is no worker, and a program for another machine is
// refused before it is run.
func TestNoWorkerProgramNoWorker(t *testing.T) {
	t.Setenv(procengine.EnvWorker, "")
	e := procengine.New(procengine.Options{})
	err := e.Compile(context.Background(), ssr.Bundle{Name: "x.js", Source: []byte("x")})
	var se *procengine.StartError
	if !errors.As(err, &se) || se.Kind != "program" {
		t.Fatalf("no program: %v", err)
	}
	if runtime.GOOS != "linux" {
		return
	}
	wrong := append([]byte(nil), selfProgram()[:64]...)
	if runtime.GOARCH == "amd64" {
		wrong[18], wrong[19] = 183, 0 // arm64
	} else {
		wrong[18], wrong[19] = 62, 0 // amd64
	}
	e = procengine.New(procengine.Options{Worker: wrong})
	err = e.Compile(context.Background(), ssr.Bundle{Name: "x.js", Source: []byte("x")})
	if !errors.As(err, &se) || se.Kind != "program" || !strings.Contains(err.Error(), "GOARCH="+runtime.GOARCH) {
		t.Fatalf("a program for another machine: %v", err)
	}
}

// Review 2, L5: a layer the workers run without is reported once, as an
// WeakIsolationError (and logged), however many processes start.
func TestMissingLayerIsReportedOnce(t *testing.T) {
	var mu sync.Mutex
	var got []error
	e := newEngine(procengine.Options{Args: []string{weakArg}, Report: func(err error) { mu.Lock(); got = append(got, err); mu.Unlock() }})
	defer e.Close()
	for i := 0; i < 2; i++ {
		if err := e.Compile(context.Background(), ssr.Bundle{Name: "x.js", Source: []byte("x")}); err != nil {
			t.Fatal(err)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	var iw *procengine.WeakIsolationError
	if len(got) != 1 || !errors.As(got[0], &iw) || !strings.Contains(iw.Missing, "landlock") {
		t.Fatalf("reported %v", got)
	}
}

// The worker program links lib/ssr/worker, the engine, the sandbox and the
// protocol, and nothing else of the SDK — no lib/ssr, no storage client, no
// application registry.
func TestWorkerProgramLinksOnlyTheEngine(t *testing.T) {
	gobin, err := exec.LookPath("go")
	if err != nil {
		t.Skip("no go tool")
	}
	out, err := exec.Command(gobin, "list", "-deps", "github.com/wandering-compiler/sdk/go/lib/ssr/cmd/w17-ssr-worker").CombinedOutput()
	if err != nil {
		t.Fatalf("go list: %v\n%s", err, out)
	}
	allowed := map[string]bool{
		"github.com/wandering-compiler/sdk/go/lib/ssr/cmd/w17-ssr-worker": true,
		"github.com/wandering-compiler/sdk/go/lib/ssr/worker":             true,
		"github.com/wandering-compiler/sdk/go/lib/ssr/moejs":              true,
		"github.com/wandering-compiler/sdk/go/lib/ssr/ssrcore":            true,
		"github.com/wandering-compiler/sdk/go/lib/ssr/internal/sandbox":   true,
		"github.com/wandering-compiler/sdk/go/lib/ssr/internal/wire":      true,
	}
	forbidden := []string{"github.com/aws/", "github.com/Azure/", "github.com/redis/", "github.com/nats-io/", "google.golang.org/grpc", "google.golang.org/protobuf", "cloud.google.com/"}
	seen := 0
	for _, pkg := range strings.Fields(string(out)) {
		if strings.HasPrefix(pkg, "github.com/wandering-compiler/") {
			seen++
			if !allowed[pkg] {
				t.Errorf("the worker program links %s", pkg)
			}
		}
		for _, f := range forbidden {
			if strings.HasPrefix(pkg, f) {
				t.Errorf("the worker program links %s", pkg)
			}
		}
	}
	if seen != len(allowed) {
		t.Fatalf("go list listed %d SDK packages, want %d:\n%s", seen, len(allowed), out)
	}
}

// The real worker program, built as codegen builds it (CGO_ENABLED=0,
// stripped) and embedded, renders a bundle from memory.
func TestEmbeddedWorkerProgramRenders(t *testing.T) {
	gobin, err := exec.LookPath("go")
	if err != nil {
		if requireIsolation() {
			t.Fatal("W17_REQUIRE_SSR_ISOLATION=1 and no go tool to build the worker program")
		}
		t.Skip("no go tool")
	}
	bin := filepath.Join(t.TempDir(), "w17-ssr-worker")
	cmd := exec.Command(gobin, "build", "-trimpath", "-ldflags=-s -w", "-o", bin, "github.com/wandering-compiler/sdk/go/lib/ssr/cmd/w17-ssr-worker")
	cmd.Env = append(os.Environ(), "CGO_ENABLED=0")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("go build: %v\n%s", err, out)
	}
	prog, err := os.ReadFile(bin)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("worker program: %d MiB", len(prog)>>20)
	e := procengine.New(procengine.Options{Worker: prog, UID: -1})
	t.Cleanup(e.Close)
	if err := e.Compile(context.Background(), ssr.Bundle{Name: "t.js", Source: []byte(clock + `var __ssr = { render: function(url){ return {html: 'hi ' + url}; } };`)}); err != nil {
		t.Fatal(err)
	}
	rt, err := e.Spawn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rt.Close() }()
	res, err := renderPath(rt, "/p", 5*time.Second, nopHost{})
	if err != nil || res.HTML != "hi https://www.example.test/p" {
		t.Fatalf("%+v %v", res, err)
	}
	if runtime.GOOS == "linux" {
		exe, _ := os.Readlink("/proc/" + strconv.Itoa(pidOf(t, rt)) + "/exe")
		if !strings.HasPrefix(exe, "/memfd:") {
			t.Errorf("runs %q", exe)
		}
		for _, want := range []string{"seccomp", "no_new_privs", "rlimits"} {
			if !strings.Contains(e.Isolation(), want) {
				t.Errorf("isolation %q lacks %s", e.Isolation(), want)
			}
		}
		if requireIsolation() && !strings.Contains(e.Isolation(), "landlock abi") {
			t.Errorf("W17_REQUIRE_SSR_ISOLATION=1 and no Landlock: %s", e.Isolation())
		}
	}
}

// Review 2, M3: a bundle that logs at its top level loads, and its lines
// reach the log.
func TestTopLevelConsoleOutputLoads(t *testing.T) {
	var mu sync.Mutex
	var lines []string
	logf := func(f string, a ...any) {
		mu.Lock()
		lines = append(lines, sprintf(f, a...))
		mu.Unlock()
	}
	src := clock + `for (var i = 0; i < 150; i++) __w17_host.log(1, "a library warns at import " + i);
var __ssr = { render: function(){ __w17_host.log(0, "rendering"); return {html: 'x'}; } };`
	e := newReal(t, procengine.Options{Logf: logf}, src)
	rt, err := e.Spawn(context.Background())
	if err != nil {
		t.Fatalf("a bundle that logs at its top level: %v", err)
	}
	defer func() { _ = rt.Close() }()
	if res, err := render(t, rt, 5*time.Second, &fakeHost{}); err != nil || res.HTML != "x" {
		t.Fatalf("%+v %v", res, err)
	}
	mu.Lock()
	defer mu.Unlock()
	all := strings.Join(lines, "\n")
	if !strings.Contains(all, "warn: a library warns at import 0") || !strings.Contains(all, "info: rendering") {
		t.Fatalf("log:\n%s", all)
	}
	// 100 lines of the top level reach the log, the rest is dropped.
	if n := strings.Count(all, "a library warns at import"); n != 100 {
		t.Fatalf("%d top-level lines logged, want 100", n)
	}
}

// Break-proof (review 3): a spawn its cold start abandoned still runs in
// the worker, which holds the runtime until it is closed; its room is not
// given to another runtime before that — the worker would refuse the
// spawn over its runtimes and exit, failing every render in it.
func TestAbandonedSpawnHoldsItsRoom(t *testing.T) {
	e := newEngine(procengine.Options{Args: []string{probeArg}})
	e.SizePool(ssr.PoolShape{Max: 2, Processes: 1})
	if err := e.Compile(context.Background(), ssr.Bundle{Name: "probe.js", Source: []byte("slow-spawn")}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { e.Close(); waitNoWorkers(t, e) })
	a := spawnProbe(t, e)
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	_, err := e.Spawn(ctx)
	cancel()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("abandoned spawn: %v", err)
	}
	c := spawnProbe(t, e)
	for _, rt := range []ssr.Runtime{a, c} {
		if res, err := renderPath(rt, "/ok", 5*time.Second, nopHost{}); err != nil {
			t.Fatalf("worker %d: %v (%+v)", pidOf(t, rt), err, res)
		}
	}
	// The abandoned runtime is closed once it started, and its room comes
	// back: with a and c closed, no worker is left.
	_ = a.Close()
	_ = c.Close()
	waitWorkers(t, e, 0)
}

// Break-proof (review 3): the thread caps follow the worker's scheduler
// threads (WORKER_THREADS goes to 256): a worker of 128 starts — its
// confinement parks GOMAXPROCS+4 threads — and runs 120 goroutines at once.
func TestManyWorkerThreads(t *testing.T) {
	e := newEngine(procengine.Options{Args: []string{probeArg}, Threads: 128})
	t.Cleanup(func() { e.Close(); waitNoWorkers(t, e) })
	if err := e.Compile(context.Background(), ssr.Bundle{Name: "probe.js", Source: []byte("probe")}); err != nil {
		t.Fatalf("a worker of 128 threads: %v", err)
	}
	rt := spawnProbe(t, e)
	if res, err := renderPath(rt, "/busy?n=120", 10*time.Second, nopHost{}); err != nil || res.HTML != "busy 120" {
		t.Fatalf("%v (%+v)", err, res)
	}
	t.Logf("isolation: %s", e.Isolation())
}

// Break-proof (review 3): the workers share their user's task count; one
// that grows to its own thread cap leaves its sibling room for new
// threads (each one's bound counts its siblings at their cap).
func TestSiblingWorkersKeepTheirThreads(t *testing.T) {
	linuxOnly(t)
	e := newEngine(procengine.Options{Args: []string{probeArg}, UID: procengine.DefaultUID})
	e.SizePool(ssr.PoolShape{Max: 2, Processes: 2})
	if err := e.Compile(context.Background(), ssr.Bundle{Name: "probe.js", Source: []byte("probe")}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { e.Close(); waitNoWorkers(t, e) })
	a := spawnProbe(t, e)
	b := spawnProbe(t, e)
	if pidOf(t, a) == pidOf(t, b) {
		t.Fatalf("one process for both runtimes: %d", pidOf(t, a))
	}
	if !strings.Contains(e.Isolation(), "RLIMIT_NPROC") {
		if os.Geteuid() == 0 {
			t.Skipf("root without CAP_SETUID here: no thread bound (%s)", e.Isolation())
		}
		t.Fatalf("no thread bound: %s", e.Isolation())
	}
	// b: 70 more threads, within its own cap (64 + 8 + 2*2).
	if res, err := renderPath(b, "/hold?n=70", 10*time.Second, nopHost{}); err != nil {
		t.Fatalf("b: %v (%+v)", err, res)
	}
	if res, err := renderPath(a, "/hold?n=20", 10*time.Second, nopHost{}); err != nil {
		t.Fatalf("a, after b grew: %v (%+v)", err, res)
	}
}
