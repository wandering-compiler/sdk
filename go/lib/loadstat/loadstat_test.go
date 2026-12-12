package loadstat_test

import (
	"context"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	natsserver "github.com/nats-io/nats-server/v2/test"

	"github.com/wandering-compiler/sdk/go/lib/loadstat"
)

// The sampler reads the container's cgroup: CPU used over the quota between
// two readings, memory over its limit.
func TestSampler_Cgroup(t *testing.T) {
	root := t.TempDir()
	write := func(name, body string) {
		if err := os.WriteFile(filepath.Join(root, name), []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	write("cpu.max", "200000 100000\n") // 2 CPUs
	write("cpu.stat", "usage_usec 1000000\nuser_usec 1\n")
	write("memory.current", "268435456\n")
	write("memory.max", "1073741824\n")
	s := &loadstat.Sampler{Root: root, DiskPath: root}
	t0 := time.Unix(1000, 0)
	first := s.Sample(t0)
	if first.CPU != -1 {
		t.Errorf("first CPU %v, want unknown (-1): a share needs two readings", first.CPU)
	}
	if first.Memory != 0.25 {
		t.Errorf("memory %v, want 0.25", first.Memory)
	}
	if first.Disk < 0 || first.Disk > 1 {
		t.Errorf("disk %v outside [0, 1]", first.Disk)
	}
	write("cpu.stat", "usage_usec 2000000\n") // +1 s of CPU in 1 s on 2 CPUs
	if got := s.Sample(t0.Add(time.Second)).CPU; got != 0.5 {
		t.Errorf("CPU %v, want 0.5", got)
	}

	write("memory.max", "max\n")
	if got := s.Sample(t0.Add(2 * time.Second)).Memory; got != -1 {
		t.Errorf("memory without a limit %v, want unknown (-1)", got)
	}
}

func TestSample_Pressure(t *testing.T) {
	if p := (loadstat.Sample{CPU: 0.2, Memory: 0.7, Disk: -1}).Pressure(); p != 0.7 {
		t.Errorf("pressure %v, want the busiest share 0.7", p)
	}
	if p := (loadstat.Sample{CPU: 0.2, Memory: 0.3, Disk: 0.95}).Pressure(); p != 0.3 {
		t.Errorf("a full disk counted in the pressure: %v, want 0.3", p)
	}
	if p := (loadstat.Sample{CPU: -1, Memory: -1, Disk: -1}).Pressure(); p != -1 {
		t.Errorf("pressure %v, want unknown", p)
	}
}

// Instances report into the NATS bucket; a view reads every live one and a
// service's pressure; an instance that stops reporting ages out.
func TestNATSStore_ReportAndView(t *testing.T) {
	if testing.Short() {
		t.Skip("embedded NATS")
	}
	opts := natsserver.DefaultTestOptions
	opts.Port = -1
	opts.JetStream = true
	opts.StoreDir = t.TempDir()
	srv := natsserver.RunServer(&opts)
	t.Cleanup(srv.Shutdown)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	store, err := loadstat.OpenNATS(ctx, srv.ClientURL(), 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = store.Close() }()

	now := time.Now()
	for _, s := range []loadstat.Sample{
		{Service: "app-storage", Instance: "a1", CPU: 0.8, Memory: 0.2, Disk: 0.1, At: now},
		{Service: "app-storage", Instance: "a2", CPU: 0.4, Memory: 0.1, Disk: 0.1, At: now},
		{Service: "app-gateway", Instance: "g.1/x", CPU: 0.1, Memory: 0.1, Disk: 0.1, At: now},
	} {
		if err := store.Put(ctx, s); err != nil {
			t.Fatal(err)
		}
	}
	all, err := store.All(ctx)
	if err != nil || len(all) != 3 {
		t.Fatalf("All = %d samples, %v; want 3", len(all), err)
	}
	view := loadstat.NewView(ctx, store, 100*time.Millisecond)
	if got := view.Pressure("app-storage")(); got < 0.59 || got > 0.61 {
		t.Errorf("app-storage pressure %v, want the mean of 0.8 and 0.4", got)
	}
	if got := view.Pressure("nobody")(); got != 0 {
		t.Errorf("an unknown service's pressure %v, want 0", got)
	}

	// A reporter keeps its instance alive; the silent ones age out.
	rctx, stop := context.WithCancel(ctx)
	go loadstat.Report(rctx, store, "app-business", "b1", &loadstat.Sampler{Root: t.TempDir()}, 200*time.Millisecond)
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if len(view.Samples("app-storage")) == 0 && len(view.Samples("app-business")) == 1 {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	stop()
	if n := len(view.Samples("app-storage")); n != 0 {
		t.Errorf("%d app-storage instances still live after their lifetime", n)
	}
	if n := len(view.Samples("app-business")); n != 1 {
		t.Errorf("the reporting instance is not live (%d)", n)
	}
}

// Without W17_LOAD_DSN nothing starts.
func TestStart_WithoutDSN(t *testing.T) {
	t.Setenv(loadstat.EnvDSN, "")
	stop := loadstat.Start(context.Background(), "app-storage")
	stop()
}

// A store that is not up when the binary starts is retried: the reports
// begin once it is.
func TestStart_RetriesUntilTheStoreIsUp(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := l.Addr().(*net.TCPAddr).Port
	_ = l.Close()
	opts := natsserver.DefaultTestOptions
	opts.Port = port
	opts.JetStream = true
	opts.StoreDir = t.TempDir()
	url := fmt.Sprintf("nats://127.0.0.1:%d", port)

	t.Setenv(loadstat.EnvDSN, url)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stop := loadstat.Start(ctx, "late")
	defer stop()

	time.Sleep(300 * time.Millisecond)
	srv := natsserver.RunServer(&opts)
	defer srv.Shutdown()
	store, err := loadstat.OpenNATS(ctx, url, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = store.Close() }()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if all, _ := store.All(ctx); len(all) > 0 && all[0].Service == "late" {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatal("no sample after the store came up")
}
