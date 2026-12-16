//go:build unix

package procengine_test

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"github.com/wandering-compiler/sdk/go/lib/kvfs/memory"
	"github.com/wandering-compiler/sdk/go/lib/ssr"
	"github.com/wandering-compiler/sdk/go/lib/ssr/procengine"
)

// Break-proof: a worker whose engine is compromised (Go code running in it)
// can open no file, create none, read no other process's environment, make
// no socket, connect nowhere, exec nothing and signal nobody; its
// environment holds none of the gateway's variables, from its start.
func TestWorkerCannotEscape(t *testing.T) {
	linuxOnly(t)
	t.Setenv("W17_SSR_TEST_SECRET", "hunter2-in-the-gateway")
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
	e := newProbe(t, procengine.Options{})
	rt := spawnProbe(t, e)
	pid := procengine.PID(rt)
	// The environment the worker was started with (Go's os.Clearenv does
	// not touch /proc/<pid>/environ): the gateway passed none of its own.
	env, err := os.ReadFile("/proc/" + strconv.Itoa(pid) + "/environ")
	if err != nil {
		t.Fatal(err)
	}
	for _, kv := range strings.Split(strings.TrimRight(string(env), "\x00"), "\x00") {
		if !strings.HasPrefix(kv, "GOMAXPROCS=") && !strings.HasPrefix(kv, "W17_SSR_WORKER_") && (!cgoBuild || kv != "MALLOC_ARENA_MAX=1") {
			t.Errorf("the worker was started with %q", kv)
		}
	}
	res, err := renderPath(rt, "/escape?dial="+ln.Addr().String(), 10*time.Second, nopHost{})
	if err != nil {
		t.Fatal(err)
	}
	var got map[string]string
	if err := json.Unmarshal([]byte(res.HTML), &got); err != nil {
		t.Fatalf("%v: %s", err, res.HTML)
	}
	const eperm = "errno 1"
	for _, k := range []string{"open", "create", "parent-environ", "socket", "dial", "exec", "kill-parent"} {
		if got[k] != eperm && !(k == "dial" && strings.Contains(got[k], "operation not permitted")) {
			t.Errorf("%s: %s, want EPERM", k, got[k])
		}
	}
	if got["env"] != "" {
		t.Errorf("the worker's environment: %q", got["env"])
	}
	select {
	case <-accepted:
		t.Error("the worker connected to the gateway's listener")
	case <-time.After(100 * time.Millisecond):
	}
}

// Break-proof: the worker runs under seccomp with no_new_privs, in a
// process group of its own, in an empty temporary directory, with the
// resource limits, and holds no descriptor but its pipes and the Go
// runtime's poller — not even one the gateway left open without
// close-on-exec. The isolation is reported (Landlock required in CI).
func TestWorkerIsConfined(t *testing.T) {
	linuxOnly(t)
	leak := filepath.Join(t.TempDir(), "gateway-secret.key")
	if err := os.WriteFile(leak, []byte("secret"), 0o600); err != nil {
		t.Fatal(err)
	}
	fd, err := syscall.Open(leak, syscall.O_RDONLY, 0) // no O_CLOEXEC: inherited by a child
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = syscall.Close(fd) }()
	// An anonymous-inode descriptor left open too (review 2, L2: kept by its
	// target's name before).
	defer leakAnonFD(t)()
	e := newProbe(t, procengine.Options{Heap: 64 << 20})
	rt := spawnProbe(t, e)
	pid := procengine.PID(rt)
	if s := procStatus(t, pid, "Seccomp"); s != "2" {
		t.Errorf("Seccomp: %q, want 2 (filter)", s)
	}
	if s := procStatus(t, pid, "NoNewPrivs"); s != "1" {
		t.Errorf("NoNewPrivs: %q, want 1", s)
	}
	stat, _ := os.ReadFile("/proc/" + strconv.Itoa(pid) + "/stat")
	if f := strings.Fields(string(stat)[strings.LastIndexByte(string(stat), ')')+2:]); len(f) < 3 || f[2] != strconv.Itoa(pid) {
		t.Errorf("process group: %v, want %d (its own)", f[:3], pid)
	}
	cwd, err := os.Readlink("/proc/" + strconv.Itoa(pid) + "/cwd")
	if err != nil || !strings.Contains(filepath.Base(cwd), "w17-ssr-worker-") {
		t.Errorf("cwd %q %v", cwd, err)
	} else if ents, err := os.ReadDir(cwd); err != nil || len(ents) != 0 {
		t.Errorf("cwd %s: %d entries %v", cwd, len(ents), err)
	}
	limits, _ := os.ReadFile("/proc/" + strconv.Itoa(pid) + "/limits")
	for _, want := range []string{"Max core file size        0", "Max open files            16", "Max file size             0"} {
		if !strings.Contains(string(limits), want) {
			t.Errorf("limits lack %q:\n%s", want, limits)
		}
	}
	if raceBuild {
		t.Log("race build: no RLIMIT_AS")
	} else if strings.Contains(string(limits), "Max address space         unlimited") {
		t.Errorf("no address-space limit:\n%s", limits)
	}
	// Every descriptor past stderr is one the worker (its Go runtime) made
	// itself, with close-on-exec: whatever was inherited is closed, by
	// number, whatever it is.
	fds, err := os.ReadDir("/proc/" + strconv.Itoa(pid) + "/fd")
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range fds {
		n, _ := strconv.Atoi(f.Name())
		target, _ := os.Readlink("/proc/" + strconv.Itoa(pid) + "/fd/" + f.Name())
		if strings.Contains(target, "gateway-secret.key") {
			t.Errorf("fd %d → %s: the gateway's leak reached the worker", n, target)
		}
		if n <= 2 {
			continue
		}
		info, _ := os.ReadFile("/proc/" + strconv.Itoa(pid) + "/fdinfo/" + f.Name())
		var flags uint64
		for _, l := range strings.Split(string(info), "\n") {
			if v, ok := strings.CutPrefix(l, "flags:"); ok {
				flags, _ = strconv.ParseUint(strings.TrimSpace(v), 8, 64)
			}
		}
		if flags&unix.O_CLOEXEC == 0 {
			t.Errorf("fd %d → %s has no close-on-exec: inherited, not closed", n, target)
		}
	}
	if !strings.Contains(e.Isolation(), "closed ") {
		t.Errorf("isolation %q does not say it closed the inherited descriptors", e.Isolation())
	}
	iso := e.Isolation()
	t.Logf("isolation: %s", iso)
	for _, want := range []string{"rlimits", "no_new_privs", "seccomp"} {
		if !strings.Contains(iso, want) {
			t.Errorf("isolation %q lacks %s", iso, want)
		}
	}
	if !strings.Contains(iso, "landlock abi") {
		if requireIsolation() {
			t.Errorf("W17_REQUIRE_SSR_ISOLATION=1 and Landlock was not applied: %s", iso)
		} else {
			t.Logf("Landlock not applied here: %s", iso)
		}
	}
}

// Break-proof: RLIMIT_AS is a wall: a runaway allocation in a worker ends
// that worker process (an out-of-memory render), and another process keeps
// rendering.
func TestAddressSpaceLimitKillsOnlyThatWorker(t *testing.T) {
	linuxOnly(t)
	if raceBuild {
		t.Skip("a race-detector build gets no RLIMIT_AS (the CGO_ENABLED=0 lane runs this)")
	}
	e := newProbe(t, procengine.Options{Heap: 16 << 20, Processes: 2, MaxRuntimes: 2})
	a, b := spawnProbe(t, e), spawnProbe(t, e)
	_, err := renderPath(a, "/alloc", 30*time.Second, nopHost{})
	var xe *procengine.ExitError
	if !errors.Is(err, ssr.ErrOutOfMemory) || !errors.As(err, &xe) {
		t.Fatalf("err = %v, want the worker's out-of-memory exit", err)
	}
	if res, err := renderPath(b, "/ok", 5*time.Second, nopHost{}); err != nil || !strings.HasPrefix(res.HTML, "ok /ok pid ") {
		t.Fatalf("the other worker: %+v %v", res, err)
	}
}

// Break-proof: a worker dies with its gateway, even one stuck in a loop
// that never reads its stdin again.
func TestWorkerDiesWithTheGateway(t *testing.T) {
	linuxOnly(t)
	cmd := exec.Command(os.Args[0], parentArg)
	cmd.Env = []string{"GOMAXPROCS=2"}
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	line, err := bufio.NewReader(out).ReadString('\n')
	pid, perr := strconv.Atoi(strings.TrimSpace(strings.TrimPrefix(line, "worker ")))
	if err != nil || perr != nil || pid <= 0 {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		t.Fatalf("parent said %q (%v)", line, err)
	}
	defer func() { _ = syscall.Kill(-pid, syscall.SIGKILL) }()
	time.Sleep(200 * time.Millisecond) // the render is under way
	if s := procState(pid); s == "" || s == "Z" {
		t.Fatalf("the worker ended before its gateway: %q", s)
	}
	_ = cmd.Process.Kill()
	_ = cmd.Wait()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if s := procState(pid); s == "" || s == "Z" {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("worker %d still running (%s) 5s after its gateway was killed", pid, procState(pid))
}

// childZombies are this process's children that ended and were not reaped.
func childZombies(t *testing.T) []int {
	t.Helper()
	ents, err := os.ReadDir("/proc")
	if err != nil {
		t.Fatal(err)
	}
	me := strconv.Itoa(os.Getpid())
	var out []int
	for _, e := range ents {
		pid, err := strconv.Atoi(e.Name())
		if err != nil {
			continue
		}
		b, err := os.ReadFile("/proc/" + e.Name() + "/stat")
		if err != nil {
			continue
		}
		s := string(b)
		f := strings.Fields(s[strings.LastIndexByte(s, ')')+2:])
		if len(f) > 1 && f[0] == "Z" && f[1] == me {
			out = append(out, pid)
		}
	}
	return out
}

// gatewayAPI answers the probes' API calls.
type gatewayAPI struct{}

func (gatewayAPI) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/api/v1/slow" {
		select {
		case <-r.Context().Done():
		case <-time.After(2 * time.Second):
		}
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write([]byte(`{"path":"` + r.URL.Path + `"}`))
}

// reports collects what the handler reports.
type reports struct {
	ch chan error
}

func (r *reports) report(_ context.Context, err error) {
	select {
	case r.ch <- err:
	default:
	}
}

func newHandler(t *testing.T, e *procengine.Engine, cfg ssr.Config) (*ssr.Handler, *reports) {
	t.Helper()
	rep := &reports{ch: make(chan error, 64)}
	if cfg.Name == "" {
		cfg.Name = "web"
	}
	cfg.MissPerMinute = -1
	h, err := ssr.New(cfg, ssr.Deps{Engine: e, Bundle: ssr.Bundle{Name: "probe.js", Source: []byte("probe")}, Store: memory.New(), StorePath: "ssr", Gateway: gatewayAPI{}, Report: rep.report})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(h.Close)
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) && (!h.Ready() || len(e.Workers()) < cfg.Pool.Min) {
		time.Sleep(5 * time.Millisecond)
	}
	if err := h.Broken(); err != nil {
		t.Fatal(err)
	}
	return h, rep
}

const shell = `<!doctype html><html><head><title>Shell</title><!--w17-ssr-head--></head><body><div id="root"><!--w17-ssr-body--></div></body></html>`

func botGet(h *ssr.Handler, path string) *httptest.ResponseRecorder {
	r := httptest.NewRequest("GET", path, nil)
	r.Host = "www.example.test"
	r.Header.Set("User-Agent", "Mozilla/5.0 (compatible; Googlebot/2.1)")
	w := httptest.NewRecorder()
	h.ServePage(w, r, []byte(shell))
	return w
}

func contains(pids []int, pid int) bool {
	for _, p := range pids {
		if p == pid {
			return true
		}
	}
	return false
}

// Break-proof: a worker that crashes, panics, writes garbage or an
// oversized frame, loops without end, or sends what the protocol caps
// refuse is discarded (killed and reaped) alone: the bot gets 503 with
// Retry-After 30 and a report (a timeout for the loop), the other worker
// keeps running, and the next render works.
func TestBrokenWorkerIsDiscardedAlone(t *testing.T) {
	cases := map[string]string{
		"/panic": "failed", "/exit": "failed", "/garbage": "protocol", "/oversize": "protocol",
		"/loop": "timeout", "/stale": "protocol", "/big-html": "protocol", "/big-head": "protocol", "/status": "protocol", "/flood": "protocol",
	}
	for path, want := range cases {
		t.Run(strings.TrimPrefix(path, "/"), func(t *testing.T) {
			e := newProbe(t, procengine.Options{Grace: 300 * time.Millisecond})
			h, rep := newHandler(t, e, ssr.Config{Pool: ssr.PoolConfig{Min: 2, Max: 2}, Timeout: 1500 * time.Millisecond})
			before := e.Workers()
			if len(before) != 2 {
				t.Fatalf("workers %v, want 2 warm", before)
			}
			start := time.Now()
			w := botGet(h, path)
			if w.Code != 503 || w.Header().Get("Retry-After") != "30" {
				t.Fatalf("%s: %d %q %q", path, w.Code, w.Header().Get("Retry-After"), w.Body.String())
			}
			if took := time.Since(start); took > 5*time.Second {
				t.Fatalf("%s took %s", path, took)
			}
			var err error
			select {
			case err = <-rep.ch:
			case <-time.After(time.Second):
				t.Fatal("nothing reported")
			}
			var pe *procengine.ProtocolError
			var te *ssr.RenderTimeoutError
			var fe *ssr.RenderFailedError
			switch want {
			case "protocol":
				if !errors.As(err, &pe) {
					t.Fatalf("reported %v, want a ProtocolError", err)
				}
			case "timeout":
				if !errors.As(err, &te) {
					t.Fatalf("reported %v, want a RenderTimeoutError", err)
				}
			default:
				if !errors.As(err, &fe) {
					t.Fatalf("reported %v, want a RenderFailedError", err)
				}
			}
			after := e.Workers()
			kept := 0
			for _, p := range before {
				if contains(after, p) {
					kept++
					if s := procState(p); s == "" || s == "Z" {
						t.Errorf("kept worker %d is %q", p, s)
					}
				}
			}
			if kept != 1 {
				t.Fatalf("workers before %v after %v: want exactly the one that failed gone", before, after)
			}
			if runtime.GOOS == "linux" {
				for _, p := range before {
					if !contains(after, p) {
						if s := procState(p); s != "" {
							t.Errorf("the failed worker %d is still there (%q): not killed and reaped", p, s)
						}
					}
				}
			}
			if ok := botGet(h, "/ok"); ok.Code != 200 || !strings.Contains(ok.Body.String(), "ok /ok") {
				t.Fatalf("next render: %d %q", ok.Code, ok.Body.String())
			}
		})
	}
}

// Break-proof: recycling (pool.MaxRenders) and discarding leave no zombie:
// every worker is reaped.
func TestNoZombiesAfterRecycle(t *testing.T) {
	linuxOnly(t)
	e := newProbe(t, procengine.Options{})
	h, _ := newHandler(t, e, ssr.Config{Pool: ssr.PoolConfig{Min: 1, Max: 2, MaxRenders: 1}})
	seen := map[int]bool{}
	for i := 0; i < 6; i++ {
		path := "/ok?n=" + strconv.Itoa(i)
		if i%3 == 2 {
			path = "/exit?n=" + strconv.Itoa(i)
		}
		body := botGet(h, path).Body.String()
		if _, pid, ok := strings.Cut(body, " pid "); ok {
			n, _ := strconv.Atoi(pid[:strings.IndexByte(pid+"<", '<')])
			seen[n] = true
		}
	}
	if len(seen) < 4 {
		t.Fatalf("only %d workers rendered the 4 pages: not recycled (%v)", len(seen), seen)
	}
	time.Sleep(200 * time.Millisecond)
	if z := childZombies(t); len(z) > 0 {
		t.Fatalf("zombies: %v", z)
	}
	for p := range seen {
		if !contains(e.Workers(), p) {
			if s := procState(p); s != "" {
				t.Errorf("recycled worker %d is %q", p, s)
			}
		}
	}
}

// A render's API calls cross the pipe to the gateway's handler and back.
func TestHostCallCrossesThePipe(t *testing.T) {
	e := newProbe(t, procengine.Options{})
	h, _ := newHandler(t, e, ssr.Config{Pool: ssr.PoolConfig{Min: 1, Max: 1}})
	w := botGet(h, "/fetch?id=w7")
	if w.Code != 200 || !strings.Contains(w.Body.String(), `200 {"path":"/api/v1/widgets/w7"}`) {
		t.Fatalf("%d %q", w.Code, w.Body.String())
	}
}

// Break-proof: a stray write to the worker's stdout (fd 1) never reaches
// the protocol: the worker moved it off fd 1 before anything ran.
func TestStrayStdoutStaysOffTheProtocol(t *testing.T) {
	e := newProbe(t, procengine.Options{})
	h, rep := newHandler(t, e, ssr.Config{Pool: ssr.PoolConfig{Min: 1, Max: 1}})
	if w := botGet(h, "/stdout"); w.Code != 200 || !strings.Contains(w.Body.String(), "stdout ok") {
		select {
		case err := <-rep.ch:
			t.Fatalf("%d: %v", w.Code, err)
		default:
			t.Fatalf("%d %q", w.Code, w.Body.String())
		}
	}
}

// A worker that refuses to run unconfined is a bundle that does not load:
// Compile fails with the worker's reason (lib/ssr then gives bots the shell
// and reports it).
func TestUnconfinedWorkerRefusalIsReported(t *testing.T) {
	e := newEngine(procengine.Options{Args: []string{refuseArg}})
	err := e.Compile(context.Background(), ssr.Bundle{Name: "x.js", Source: []byte("x")})
	var se *procengine.StartError
	if !errors.As(err, &se) || se.Kind != "isolation" || !errors.Is(err, ssr.ErrIsolation) || !strings.Contains(err.Error(), "refused to run unconfined: sandbox: seccomp: invalid argument") {
		t.Fatalf("err = %v", err)
	}
	if w := e.Workers(); len(w) != 0 {
		t.Fatalf("workers left: %v", w)
	}
}
