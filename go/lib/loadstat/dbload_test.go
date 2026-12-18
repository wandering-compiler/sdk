package loadstat

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"os"
	"sync"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
	natsserver "github.com/nats-io/nats-server/v2/test"

	"github.com/wandering-compiler/sdk/go/lib/adaptive"
)

// memStore records every put.
type memStore struct {
	mu   sync.Mutex
	puts []Sample
}

func (m *memStore) Put(_ context.Context, s Sample) error {
	m.mu.Lock()
	m.puts = append(m.puts, s)
	m.mu.Unlock()
	return nil
}
func (m *memStore) All(context.Context) ([]Sample, error) { return nil, nil }
func (m *memStore) Close() error                          { return nil }

func (m *memStore) of(service string) []Sample {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []Sample
	for _, s := range m.puts {
		if s.Service == service {
			out = append(out, s)
		}
	}
	return out
}

// nopDriver opens nothing; sql.Open does not connect, so a pool of it is a
// *sql.DB that is not a Postgres one.
type nopDriver struct{}

func (nopDriver) Open(string) (driver.Conn, error) { return nil, errors.New("nop") }

func init() { sql.Register("loadstat-nop", nopDriver{}) }

// A database's sample counts its connections in use and a replica's lag;
// an older sample without them keeps its old pressure.
func TestSample_DatabasePressure(t *testing.T) {
	if p := (Sample{CPU: -1, Memory: -1, Disk: -1, Connections: 0.92, Active: 0.3}).Pressure(); p != 0.92 {
		t.Errorf("pressure %v, want the connections in use 0.92", p)
	}
	if p := (Sample{CPU: -1, Memory: -1, Disk: -1, Connections: 0.1, ReplicaLag: 5}).Pressure(); p != 0.5 {
		t.Errorf("pressure %v, want 5 s of lag over 10 s = 0.5", p)
	}
	if p := (Sample{CPU: -1, Memory: -1, Disk: -1, Connections: 0.1, ReplicaLag: 60}).Pressure(); p != 1 {
		t.Errorf("pressure %v, want a lag past the ceiling to saturate (1)", p)
	}
	if p := (Sample{CPU: 0.4, Memory: 0.2, Disk: -1}).Pressure(); p != 0.4 {
		t.Errorf("a binary's sample: pressure %v, want 0.4", p)
	}
}

// Every named Postgres pool is reported under its connection's name, from
// this instance; a pool of another engine, an unnamed pool and a failing
// probe report nothing.
func TestReportDatabases(t *testing.T) {
	named, err := sql.Open("loadstat-nop", "")
	if err != nil {
		t.Fatal(err)
	}
	other, _ := sql.Open("loadstat-nop", "")
	failing, _ := sql.Open("loadstat-nop", "")
	unnamed, _ := sql.Open("loadstat-nop", "")
	t.Cleanup(func() { _, _, _, _ = named.Close(), other.Close(), failing.Close(), unnamed.Close() })
	adaptive.NameTarget(named, "orders-db")
	adaptive.NameTarget(other, "sqlite-db")
	adaptive.NameTarget(failing, "down-db")

	probe := func(_ context.Context, db *sql.DB) (Sample, error) {
		if db == failing {
			return Sample{}, errors.New("connection refused")
		}
		return Sample{CPU: -1, Memory: -1, Disk: -1, Connections: 0.25, Active: 0.05}, nil
	}
	eligible := func(db *sql.DB) bool { return db != other }
	store := &memStore{}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		reportDatabases(ctx, store, "storage-1", 20*time.Millisecond, probe, eligible)
	}()
	deadline := time.Now().Add(5 * time.Second)
	for len(store.of("orders-db")) < 2 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	<-done

	got := store.of("orders-db")
	if len(got) < 2 {
		t.Fatalf("orders-db reported %d times, want one per round", len(got))
	}
	if s := got[0]; s.Instance != "storage-1" || s.Connections != 0.25 || s.At.IsZero() {
		t.Errorf("orders-db sample %+v", s)
	}
	for _, svc := range []string{"sqlite-db", "down-db", ""} {
		if n := len(store.of(svc)); n != 0 {
			t.Errorf("%q reported %d samples, want none", svc, n)
		}
	}
}

func TestIsPostgres(t *testing.T) {
	nop, _ := sql.Open("loadstat-nop", "")
	pgx, _ := sql.Open("pgx", "postgres://nobody@127.0.0.1:1/x")
	t.Cleanup(func() { _, _ = nop.Close(), pgx.Close() })
	if isPostgres(nop) {
		t.Error("a non-Postgres driver read as Postgres")
	}
	if !isPostgres(pgx) {
		t.Error("pgx's stdlib driver not read as Postgres")
	}
}

// Against a live server (W17_PG_DSN): the probe's one query runs and its
// figures are in range — at least this probe's own connection is in use.
func TestProbePostgres_Live(t *testing.T) {
	dsn := os.Getenv("W17_PG_DSN")
	if dsn == "" {
		t.Skip("W17_PG_DSN not set — live test skipped")
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	s, err := ProbePostgres(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	if s.Connections <= 0 || s.Connections > 1 || s.Active < 0 || s.Active > s.Connections || s.ReplicaLag != 0 {
		t.Errorf("probe %+v: want 0 < connections ≤ 1, 0 ≤ active ≤ connections, no lag on a primary", s)
	}
	if s.CPU != -1 || s.Memory != -1 {
		t.Errorf("probe %+v: CPU and memory are not visible over SQL", s)
	}
}

// Start on swarm (a NATS store) reports a named Postgres pool's load under
// the connection's name beside the binary's own, and the view answers the
// database's pressure from it.
func TestStart_ReportsTheNamedDatabase_Live(t *testing.T) {
	dsn := os.Getenv("W17_PG_DSN")
	if dsn == "" {
		t.Skip("W17_PG_DSN not set — live test skipped")
	}
	opts := natsserver.DefaultTestOptions
	opts.Port = -1
	opts.JetStream = true
	opts.StoreDir = t.TempDir()
	srv := natsserver.RunServer(&opts)
	t.Cleanup(srv.Shutdown)

	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	adaptive.NameTarget(db, "live-orders-db")

	t.Setenv(EnvDSN, srv.ClientURL())
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stop := Start(ctx, "app-storage")
	defer stop()

	store, err := OpenNATS(ctx, srv.ClientURL(), DefaultTTL)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = store.Close() }()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		all, _ := store.All(ctx)
		var dbSample, own bool
		for _, s := range all {
			dbSample = dbSample || (s.Service == "live-orders-db" && s.Connections > 0)
			own = own || s.Service == "app-storage"
		}
		if dbSample && own {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatal("the named database's load never reached the store beside the binary's own")
}
