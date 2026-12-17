package queuedwrite_test

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	natsserver "github.com/nats-io/nats-server/v2/test"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/structpb"
	_ "modernc.org/sqlite"

	"github.com/wandering-compiler/sdk/go/internal/callmeta/callmetatest"
	"github.com/wandering-compiler/sdk/go/lib/batchwrite"
	"github.com/wandering-compiler/sdk/go/lib/dqlbind"
	"github.com/wandering-compiler/sdk/go/lib/eventbus"
	"github.com/wandering-compiler/sdk/go/lib/queuedwrite"
)

// The whole path on an embedded NATS JetStream and SQLite: concurrent calls
// are accepted and stored in multi-row batches under the accepted caller's
// metadata; a row whose parent arrives later is stored on a retry; a row
// that breaks a CHECK is dead-lettered after one attempt; Drain and Close
// end it cleanly.
func TestOpen_StoresAcceptedRowsInBatches(t *testing.T) {
	if testing.Short() {
		t.Skip("embedded NATS")
	}
	opts := natsserver.DefaultTestOptions
	opts.Port = -1
	opts.JetStream = true
	opts.StoreDir = t.TempDir()
	srv := natsserver.RunServer(&opts)
	t.Cleanup(srv.Shutdown)

	db, err := sql.Open("sqlite", "file:"+t.Name()+"?mode=memory&cache=shared&_pragma=foreign_keys(1)")
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = db.Close() })
	for _, ddl := range []string{
		`CREATE TABLE "parents" ("id" TEXT PRIMARY KEY)`,
		`CREATE TABLE "samples" ("id" TEXT PRIMARY KEY, "parent_id" TEXT NOT NULL REFERENCES "parents" ("id"), "value" INTEGER NOT NULL CHECK ("value" >= 0), "org_id" TEXT NOT NULL)`,
		`INSERT INTO "parents" ("id") VALUES ('p1')`,
	} {
		if _, err := db.Exec(ddl); err != nil {
			t.Fatal(err)
		}
	}

	const method = "SampleMutation.QueueSample"
	var group batchwrite.Group
	cfg := func() batchwrite.Config {
		return batchwrite.Config{
			Method: method, MaxRows: 100, MaxWait: 20 * time.Millisecond, Writers: 2, TupleSize: 4,
			Flush: batchwrite.SQLInsert{
				DB:        db,
				Insert:    `INSERT INTO "samples" ("id", "parent_id", "value", "org_id") VALUES (?, ?, ?, ?)`,
				Key:       `"id"`,
				Same:      `SELECT 1 FROM "samples" WHERE "id" IS ? AND "parent_id" IS ? AND "value" IS ? AND "org_id" IS ?`,
				TupleSize: 4,
				Expand:    dqlbind.ExpandValuesQMChecked,
			}.Flush,
		}
	}
	var attempts sync.Map // id → *int64
	store := func(ctx context.Context, m proto.Message) error {
		f := m.(*structpb.Struct).GetFields()
		id := f["id"].GetStringValue()
		n, _ := attempts.LoadOrStore(id, new(int64))
		atomic.AddInt64(n.(*int64), 1)
		// The generated store function reads the caller's scope from the
		// restored metadata, as the scope guard does.
		md, _ := callmetatest.FromIncomingContext(ctx)
		org := md.Get("x-w17-scope-org_id")
		if len(org) != 1 {
			return fmt.Errorf("no scope on the delivery")
		}
		return group.Buffer(method, cfg).Submit(ctx, batchwrite.Row{Key: id, Args: []any{id, f["parent_id"].GetStringValue(), int64(f["value"].GetNumberValue()), org[0]}})
	}
	consumer := queuedwrite.Consumer{
		Method: method, Channel: "samples", Topic: queuedwrite.Topic(method),
		Concurrency: queuedwrite.Concurrency(100, 2),
		Handle:      queuedwrite.Handler(method, func() proto.Message { return &structpb.Struct{} }, store),
	}
	ctx := context.Background()
	q, err := queuedwrite.Open(ctx, queuedwrite.Options{
		NatsDSN: srv.ClientURL(),
		Domain:  "app",
		// An attempt may take AckWait before it is redelivered: generous, so a
		// slow (-race, shared CI) runner's batch is not cut off mid-write and
		// retried until the test's wait runs out.
		Retries: map[string]eventbus.ChannelRetry{"samples": {MaxDeliver: 10, AckWait: 5 * time.Second, Backoff: eventbus.BackoffConstant}},
	}, []queuedwrite.Consumer{consumer})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	closed := false
	t.Cleanup(func() {
		if !closed {
			_ = q.Drain(ctx)
			_ = group.Close(ctx)
			_ = q.Close(ctx)
		}
	})

	caller := callmetatest.NewIncomingContext(ctx, metadata.Pairs("x-w17-scope-org_id", "org-1"))
	accept := func(id, parent string, value int) error {
		req, err := structpb.NewStruct(map[string]any{"id": id, "parent_id": parent, "value": value})
		if err != nil {
			t.Fatal(err)
		}
		return queuedwrite.Accept(caller, q, "samples", method, req)
	}

	// Concurrent callers, each answered once the broker has its row.
	const n = 300
	var wg sync.WaitGroup
	errs := make(chan error, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			errs <- accept(fmt.Sprintf("s-%03d", i), "p1", i)
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("Accept: %v", err)
		}
	}
	// A row whose parent is not there yet, and one that breaks the CHECK.
	if err := accept("late", "p-late", 1); err != nil {
		t.Fatal(err)
	}
	if err := accept("bad", "p1", -1); err != nil {
		t.Fatal(err)
	}

	count := func(where string) int {
		var c int
		if err := db.QueryRow(`SELECT COUNT(*) FROM "samples" WHERE ` + where).Scan(&c); err != nil {
			t.Fatal(err)
		}
		return c
	}
	waitFor(t, 60*time.Second, func() bool { return count(`"id" LIKE 's-%' AND "org_id" = 'org-1'`) == n }, "the accepted rows were not all stored under the caller's scope")
	if st := group.Buffer(method, cfg).Stats(); st.Batches >= st.Written || st.Written < n {
		t.Errorf("rows were not batched: %+v", st)
	}

	// The late row is retried until its parent exists.
	time.Sleep(300 * time.Millisecond)
	if count(`"id" = 'late'`) != 0 {
		t.Fatal("a row without its parent was stored")
	}
	if _, err := db.Exec(`INSERT INTO "parents" ("id") VALUES ('p-late')`); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 60*time.Second, func() bool { return count(`"id" = 'late'`) == 1 }, "the row was not stored once its parent existed")
	if n, _ := attempts.Load("late"); atomic.LoadInt64(n.(*int64)) < 2 {
		t.Error("the late row was stored without a retry")
	}

	// The CHECK violation: one attempt, never stored.
	time.Sleep(500 * time.Millisecond)
	if count(`"id" = 'bad'`) != 0 {
		t.Fatal("a row breaking the CHECK was stored")
	}
	if n, _ := attempts.Load("bad"); atomic.LoadInt64(n.(*int64)) != 1 {
		t.Errorf("a permanent failure was tried %d times; want 1 (dead-lettered at once)", atomic.LoadInt64(n.(*int64)))
	}

	// A channel without a broker refuses instead of dropping.
	req, _ := structpb.NewStruct(map[string]any{"id": "x"})
	if err := queuedwrite.Accept(caller, q, "elsewhere", method, req); err == nil || !strings.Contains(err.Error(), "no broker") {
		t.Errorf("a channel without a broker: got %v", err)
	}

	closed = true
	if err := q.Drain(ctx); err != nil {
		t.Errorf("Drain: %v", err)
	}
	if err := group.Close(ctx); err != nil {
		t.Errorf("CloseBatched: %v", err)
	}
	if err := q.Close(ctx); err != nil {
		t.Errorf("Close: %v", err)
	}
}

// Two queued methods on one channel are refused.
func TestOpen_OneMethodPerChannel(t *testing.T) {
	h := func(context.Context, string, []byte) error { return nil }
	_, err := queuedwrite.Open(context.Background(), queuedwrite.Options{}, []queuedwrite.Consumer{
		{Method: "A.M", Channel: "c", Handle: h},
		{Method: "B.M", Channel: "c", Handle: h},
	})
	if err == nil || !strings.Contains(err.Error(), "one queued method per channel") {
		t.Fatalf("got %v", err)
	}
}

func waitFor(t *testing.T, d time.Duration, cond func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal(msg)
}
