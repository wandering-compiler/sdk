//go:build unix

package procengine_test

// The test binary is also the workers' program, embedded as a gateway
// embeds lib/ssr/cmd/w17-ssr-worker (Options.Worker: on Linux it runs from a
// sealed memfd): started with procengine.WorkerArg it is a real worker
// (moejs); with probeArg a worker whose engine plays a compromised one (Go
// code inside the confined process tries what a hole in moejs would give an
// attacker); with parentArg a gateway that starts a worker and is then
// killed (the parent-death test).

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/wandering-compiler/sdk/go/lib/kvfs/memory"
	"github.com/wandering-compiler/sdk/go/lib/ssr"
	"github.com/wandering-compiler/sdk/go/lib/ssr/internal/wire"
	"github.com/wandering-compiler/sdk/go/lib/ssr/procengine"
	"github.com/wandering-compiler/sdk/go/lib/ssr/worker"
)

const (
	probeArg  = "__w17-ssr-probe-worker"
	parentArg = "__w17-ssr-test-parent"
	refuseArg = "__w17-ssr-refusing-worker"
	weakArg   = "__w17-ssr-weak-worker"
)

func TestMain(m *testing.M) {
	if len(os.Args) > 1 {
		switch os.Args[1] {
		case procengine.WorkerArg:
			worker.Main()
		case probeArg:
			os.Exit(worker.Run(worker.Options{NewEngine: func(c worker.EngineConfig) ssr.Engine { return &probeEngine{c: c} }}))
		case parentArg:
			os.Exit(parentMain())
		case weakArg: // a worker that runs without a layer, and says so
			in := wire.NewReader(os.Stdin, wire.ToWorker)
			if _, err := in.Read(); err == nil {
				_ = wire.Write(os.Stdout, &wire.Msg{T: wire.TReady, Isolation: "seccomp amd64; not applied: landlock (the kernel has none, or it is refused here)"})
				_, _ = in.Read()
			}
			os.Exit(0)
		case refuseArg: // what worker.Run sends when a mandatory layer fails
			_ = wire.Write(os.Stdout, &wire.Msg{T: wire.TError, Kind: wire.KindIsolation, Message: "sandbox: seccomp: invalid argument"})
			os.Exit(3)
		}
	}
	os.Exit(m.Run())
}

// probeEngine runs Go code in the worker, chosen by the render URL's path.
type probeEngine struct {
	c    worker.EngineConfig
	slow bool
}

func (e *probeEngine) Compile(_ context.Context, b ssr.Bundle) error {
	e.slow = string(b.Source) == "slow-spawn"
	return nil
}

func (e *probeEngine) Spawn(context.Context) (ssr.Runtime, error) {
	if e.slow { // a top level that takes its time
		time.Sleep(2 * time.Second)
	}
	return &probeRuntime{c: e.c}, nil
}

type probeRuntime struct{ c worker.EngineConfig }

func (*probeRuntime) Close() error { return nil }

// errName is a probe's result: "ok" or the errno.
func errName(err error) string {
	if err == nil {
		return "ok"
	}
	var en syscall.Errno
	if errors.As(err, &en) {
		return fmt.Sprintf("errno %d", int(en))
	}
	return "error: " + err.Error()
}

func (p *probeRuntime) Render(ctx context.Context, rawURL string, host ssr.Host) (ssr.Result, error) {
	u, err := url.Parse(rawURL)
	if err != nil {
		return ssr.Result{}, err
	}
	q := u.Query()
	switch u.Path {
	case "/ok", "/":
		return ssr.Result{HTML: "ok " + u.Path + " pid " + strconv.Itoa(os.Getpid())}, nil
	case "/escape":
		out := map[string]string{}
		f, err := os.Open("/etc/hostname")
		if err == nil {
			_ = f.Close()
		}
		out["open"] = errName(err)
		f, err = os.OpenFile(filepath.Join(os.TempDir(), "w17-probe-"+strconv.Itoa(os.Getpid())), os.O_CREATE|os.O_WRONLY, 0o600)
		if err == nil {
			_ = f.Close()
		}
		out["create"] = errName(err)
		_, err = os.ReadFile("/proc/" + strconv.Itoa(os.Getppid()) + "/environ")
		out["parent-environ"] = errName(err)
		fd, err := syscall.Socket(syscall.AF_INET, syscall.SOCK_STREAM, 0)
		if err == nil {
			_ = syscall.Close(fd)
		}
		out["socket"] = errName(err)
		c, err := net.DialTimeout("tcp", q.Get("dial"), time.Second)
		if err == nil {
			_ = c.Close()
		}
		out["dial"] = errName(err)
		out["exec"] = errName(exec.Command("/bin/sh", "-c", "true").Run())
		out["kill-parent"] = errName(syscall.Kill(os.Getppid(), syscall.SIGTERM))
		out["env"] = strings.Join(os.Environ(), " ")
		b, _ := json.Marshal(out)
		return ssr.Result{HTML: string(b)}, nil
	case "/alloc":
		var keep [][]byte
		for i := 0; i < 4096; i++ { // up to 4 GiB, every page touched
			b := make([]byte, 1<<20)
			for j := 0; j < len(b); j += 4096 {
				b[j] = 1
			}
			keep = append(keep, b)
		}
		return ssr.Result{HTML: fmt.Sprintf("survived %d MiB", len(keep))}, nil
	case "/panic":
		go func() { panic("probe: a panic in the engine") }()
		time.Sleep(10 * time.Second)
	case "/exit":
		os.Exit(7)
	case "/garbage":
		_, _ = p.c.Raw.Write([]byte{0, 0, 0, 5, 'h', 'e', 'l', 'l', 'o'})
		time.Sleep(10 * time.Second)
	case "/oversize":
		_, _ = p.c.Raw.Write([]byte{0x7f, 0xff, 0xff, 0xff, '{'})
		time.Sleep(10 * time.Second)
	case "/stale": // a page for another render than this one
		_ = wire.Write(p.c.Raw, &wire.Msg{T: wire.TResult, Seq: 999, HTML: "forged"})
		time.Sleep(10 * time.Second)
	case "/stdout": // a stray write to stdout (what a bundle's console might do)
		fmt.Fprint(os.Stdout, "\x00\x00\x00\x02{}")
		return ssr.Result{HTML: "stdout ok"}, nil
	case "/loop":
		n := 0
		for { // ignores its context: only a kill ends it
			n++
		}
	case "/big-html":
		return ssr.Result{HTML: strings.Repeat("a", 9<<20)}, nil
	case "/big-head":
		return ssr.Result{HTML: "x", Head: strings.Repeat("h", 2<<20)}, nil
	case "/status":
		return ssr.Result{HTML: "x", Status: 999}, nil
	case "/flood":
		var wg sync.WaitGroup
		for i := 0; i < 20; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				_, _ = host.Fetch(ctx, ssr.HostRequest{Method: "GET", URL: "/api/v1/slow", Header: map[string]string{}})
			}()
		}
		wg.Wait()
		return ssr.Result{HTML: "flooded"}, nil
	case "/fetch":
		r, err := host.Fetch(ctx, ssr.HostRequest{Method: "GET", URL: "/api/v1/widgets/" + q.Get("id"), Header: map[string]string{"Accept": "application/json"}})
		if err != nil {
			return ssr.Result{}, &ssr.JSError{Message: err.Error()}
		}
		return ssr.Result{HTML: fmt.Sprintf("%d %s", r.Status, r.Body)}, nil
	case "/sigio": // have the kernel signal the gateway when it writes to us
		b, _ := json.Marshal(sigioProbe())
		return ssr.Result{HTML: string(b)}, nil
	case "/threads": // as many threads as it can, its runtime's cap lifted
		n, _ := strconv.Atoi(q.Get("n"))
		debug.SetMaxThreads(1 << 20)
		for i := 0; i < n; i++ {
			go func() {
				runtime.LockOSThread()
				time.Sleep(time.Minute)
			}()
		}
		time.Sleep(2 * time.Second)
		return ssr.Result{HTML: "threads started"}, nil
	case "/hold": // n more threads, held for a minute: under its own limit
		n, _ := strconv.Atoi(q.Get("n"))
		debug.SetMaxThreads(1 << 20)
		started := make(chan struct{})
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
		return ssr.Result{HTML: "holding " + strconv.Itoa(n)}, nil
	case "/busy": // n goroutines busy at once: the scheduler runs as many
		// threads as it has Ps for them
		n, _ := strconv.Atoi(q.Get("n"))
		var wg sync.WaitGroup
		for i := 0; i < n; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for end := time.Now().Add(300 * time.Millisecond); time.Now().Before(end); {
				}
			}()
		}
		wg.Wait()
		return ssr.Result{HTML: "busy " + strconv.Itoa(n)}, nil
	case "/slow": // a render that takes its time, to overlap others
		time.Sleep(300 * time.Millisecond)
		return ssr.Result{HTML: "slow pid " + strconv.Itoa(os.Getpid())}, nil
	case "/sleep":
		<-ctx.Done()
		return ssr.Result{}, ssr.ErrTimeout
	}
	return ssr.Result{}, &ssr.JSError{Message: "no probe " + u.Path}
}

// parentMain is a gateway that starts a worker, prints its pid and renders
// a page that loops forever: the test then kills this process.
func parentMain() int {
	e := newEngine(procengine.Options{Args: []string{probeArg}})
	if err := e.Compile(context.Background(), ssr.Bundle{Name: "probe.js", Source: []byte("probe")}); err != nil {
		fmt.Println("compile:", err)
		return 1
	}
	rt, err := e.Spawn(context.Background())
	if err != nil {
		fmt.Println("spawn:", err)
		return 1
	}
	fmt.Println("worker", procengine.PID(rt))
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	_, _ = rt.Render(ctx, "https://www.example.test/loop", nopHost{})
	return 0
}

type nopHost struct{}

func (nopHost) Fetch(context.Context, ssr.HostRequest) (ssr.HostResponse, error) {
	return ssr.HostResponse{Status: 200, Header: map[string]string{}, Body: []byte("{}")}, nil
}

var (
	selfOnce sync.Once
	selfBin  []byte
)

// selfProgram is this test binary's bytes: the embedded worker program.
func selfProgram() []byte {
	selfOnce.Do(func() {
		b, err := os.ReadFile(os.Args[0])
		if err != nil {
			panic(err)
		}
		selfBin = b
	})
	return selfBin
}

// newEngine is procengine.New with the test binary embedded as the worker
// program. A cgo test binary (the race detector's) is let run without the
// layers it cannot apply to every thread; the workers keep the test's user
// (the switch from root is the sandbox's tests', and a root test without
// CAP_SYS_PTRACE could not read the worker's /proc entries after it).
func newEngine(o procengine.Options) *procengine.Engine {
	if o.Worker == nil && o.WorkerPath == "" {
		o.Worker = selfProgram()
	}
	o.AllowCgoWorker = cgoBuild
	if o.UID == 0 {
		o.UID = -1
	}
	return procengine.New(o)
}

// requireIsolation: CI's W17_REQUIRE_SSR_ISOLATION=1 turns a confinement
// test that would skip into a failure.
func requireIsolation() bool { return os.Getenv("W17_REQUIRE_SSR_ISOLATION") == "1" }

func linuxOnly(t *testing.T) {
	t.Helper()
	if runtime.GOOS != "linux" {
		if requireIsolation() {
			t.Fatalf("W17_REQUIRE_SSR_ISOLATION=1 on %s: the confinement is Linux's", runtime.GOOS)
		}
		t.Skip("the worker is confined on Linux only")
	}
}

// newProbe starts workers of the probe program.
func newProbe(t *testing.T, o procengine.Options) *procengine.Engine {
	t.Helper()
	o.Args = []string{probeArg}
	e := newEngine(o)
	if err := e.Compile(context.Background(), ssr.Bundle{Name: "probe.js", Source: []byte("probe")}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { e.Close(); waitNoWorkers(t, e) })
	return e
}

// waitNoWorkers fails when a worker of e is still running (the pool or the
// test leaked one).
func waitNoWorkers(t *testing.T, e *procengine.Engine) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for len(e.Workers()) > 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if w := e.Workers(); len(w) > 0 {
		t.Errorf("workers left running: %v", w)
	}
}

func spawnProbe(t *testing.T, e *procengine.Engine) ssr.Runtime {
	t.Helper()
	rt, err := e.Spawn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rt.Close() })
	return rt
}

func renderPath(rt ssr.Runtime, path string, timeout time.Duration, host ssr.Host) (ssr.Result, error) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	return rt.Render(ctx, "https://www.example.test"+path, host)
}

// procStatus reads a field of /proc/<pid>/status.
func procStatus(t *testing.T, pid int, field string) string {
	t.Helper()
	b, err := os.ReadFile("/proc/" + strconv.Itoa(pid) + "/status")
	if err != nil {
		t.Fatal(err)
	}
	for _, l := range strings.Split(string(b), "\n") {
		if v, ok := strings.CutPrefix(l, field+":"); ok {
			return strings.TrimSpace(v)
		}
	}
	return ""
}

// procState is a process's state letter ("" when it is gone).
func procState(pid int) string {
	b, err := os.ReadFile("/proc/" + strconv.Itoa(pid) + "/stat")
	if err != nil {
		return ""
	}
	s := string(b)
	i := strings.LastIndexByte(s, ')')
	if i < 0 || i+2 >= len(s) {
		return "?"
	}
	return s[i+2 : i+3]
}

func sprintf(f string, a ...any) string { return fmt.Sprintf(f, a...) }

func notifySignals(c chan os.Signal) { signal.Notify(c, syscall.SIGUSR1, syscall.SIGIO) }

func stopSignals(c chan os.Signal) { signal.Stop(c) }

func newStore() *memory.Driver { return memory.New() }
