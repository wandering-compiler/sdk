package sysevents

import (
	"context"
	"testing"

	"github.com/alicebob/miniredis/v2"
)

func TestOpen_OffOrNoBroker(t *testing.T) {
	t.Setenv(EnvEnabled, "off")
	r, closeFn, err := Open("svc", OriginStorage, StreamOptions{NatsDSN: "nats://unreachable:1"})
	if err != nil || r != nil || closeFn(context.Background()) != nil {
		t.Fatal("off: no recorder, no broker dialed")
	}
	t.Setenv(EnvEnabled, "on")
	r, closeFn, err = Open("svc", OriginStorage, StreamOptions{})
	if err != nil || r != nil || closeFn(context.Background()) != nil {
		t.Fatal("no DSN: no recorder")
	}
	if b, err := OpenStream(StreamOptions{}); b != nil || err != nil {
		t.Fatal("no DSN: no stream")
	}
}

// A composed binary opens once per folded node: one queue, each node its
// own origin, and the queue drains only when the last node closes.
func TestOpen_FoldedNodesShareOneQueue(t *testing.T) {
	t.Setenv(EnvEnabled, "on")
	dsn := "redis://" + miniredis.RunT(t).Addr() + "/0"
	gw, closeGW, err := Open("app-server", OriginREST, StreamOptions{RedisDSN: dsn, Domain: "app", DurablePrefix: "app-sysevents"})
	if err != nil || gw == nil {
		t.Fatalf("Open gateway: %v %v", gw, err)
	}
	st, closeST, err := Open("app-storage", OriginStorage, StreamOptions{RedisDSN: dsn, Domain: "app", DurablePrefix: "app-storage-sysevents"})
	if err != nil || st == nil {
		t.Fatalf("Open storage: %v %v", st, err)
	}
	if gw.recorderCore != st.recorderCore {
		t.Fatal("two queues in one process")
	}
	if gw.origin != OriginREST || st.origin != OriginStorage {
		t.Fatalf("origins %q %q", gw.origin, st.origin)
	}
	other, closeOther, err := Open("app-server", OriginREST, StreamOptions{RedisDSN: dsn, Domain: "billing", DurablePrefix: "billing-sysevents"})
	if err != nil || other == nil || other.recorderCore == gw.recorderCore {
		t.Fatalf("another domain: %v %v shared=%v", other, err, other != nil && other.recorderCore == gw.recorderCore)
	}
	ctx := context.Background()
	if err := closeGW(ctx); err != nil || closeGW(ctx) != nil {
		t.Fatalf("first close: %v", err)
	}
	if st.closed.Load() {
		t.Fatal("the first node's close stopped its sibling's recording")
	}
	if err := closeST(ctx); err != nil {
		t.Fatalf("last close: %v", err)
	}
	if !st.closed.Load() {
		t.Fatal("the last close did not drain the queue")
	}
	if err := closeOther(ctx); err != nil {
		t.Fatal(err)
	}
	// Reopened after the last close: a fresh queue, not the closed one.
	again, closeAgain, err := Open("app-server", OriginREST, StreamOptions{RedisDSN: dsn, Domain: "app", DurablePrefix: "app-sysevents"})
	if err != nil || again == nil || again.closed.Load() {
		t.Fatal("reopen after the last close")
	}
	_ = closeAgain(ctx)
}

// SetProcessService names the process: a composed binary's queue carries
// the binary's name, not the first folded node's.
func TestOpen_ProcessServiceNamesTheQueue(t *testing.T) {
	t.Setenv(EnvEnabled, "on")
	SetProcessService("app-server")
	defer SetProcessService("")
	dsn := "redis://" + miniredis.RunT(t).Addr() + "/0"
	st, closeST, err := Open("app-storage", OriginStorage, StreamOptions{RedisDSN: dsn, Domain: "app", DurablePrefix: "app-sysevents"})
	if err != nil || st == nil {
		t.Fatalf("Open: %v %v", st, err)
	}
	defer func() { _ = closeST(context.Background()) }()
	if st.cfg.Service != "app-server" {
		t.Fatalf("service %q, want the process's", st.cfg.Service)
	}
	SetProcessService("")
	other, closeOther, err := Open("billing-storage", OriginStorage, StreamOptions{RedisDSN: dsn, Domain: "billing", DurablePrefix: "billing-sysevents"})
	if err != nil || other == nil {
		t.Fatalf("Open: %v %v", other, err)
	}
	defer func() { _ = closeOther(context.Background()) }()
	if other.cfg.Service != "billing-storage" {
		t.Fatalf("cleared: service %q", other.cfg.Service)
	}
}
