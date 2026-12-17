package batchwrite

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/wandering-compiler/sdk/go/internal/callmeta/callmetatest"
	"github.com/wandering-compiler/sdk/go/lib/dqlbind"
)

// recorder is a FlushFunc that records every statement's rows and fails the
// rows whose key starts with "bad" (as a constraint would: the whole
// statement fails while one of them is in it).
type recorder struct {
	mu      sync.Mutex
	batches [][]string
	active  atomic.Int32
	maxAct  atomic.Int32
	delay   time.Duration
	gate    chan struct{} // when non-nil, every flush waits for it
}

var errBad = errors.New("check constraint violated")

func (r *recorder) flush(ctx context.Context, rows []Row) ([]error, error) {
	n := r.active.Add(1)
	defer r.active.Add(-1)
	for {
		m := r.maxAct.Load()
		if n <= m || r.maxAct.CompareAndSwap(m, n) {
			break
		}
	}
	if r.gate != nil {
		select {
		case <-r.gate:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if r.delay > 0 {
		time.Sleep(r.delay)
	}
	keys := make([]string, len(rows))
	for i, row := range rows {
		keys[i] = row.Key
		if strings.HasPrefix(row.Key, "bad") {
			return nil, fmt.Errorf("row %s: %w", row.Key, errBad)
		}
	}
	r.mu.Lock()
	r.batches = append(r.batches, keys)
	r.mu.Unlock()
	return make([]error, len(rows)), nil
}

func (r *recorder) written() map[string]int {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := map[string]int{}
	for _, b := range r.batches {
		for _, k := range b {
			out[k]++
		}
	}
	return out
}

func submitAll(t *testing.T, b *Buffer, keys []string) map[string]error {
	t.Helper()
	var mu sync.Mutex
	out := map[string]error{}
	var wg sync.WaitGroup
	for _, k := range keys {
		wg.Go(func() {
			err := b.Submit(context.Background(), Row{Key: k, Args: []any{k}})
			mu.Lock()
			out[k] = err
			mu.Unlock()
		})
	}
	wg.Wait()
	return out
}

func keys(prefix string, n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = fmt.Sprintf("%s%04d", prefix, i)
	}
	return out
}

func TestMaxRowsClosesTheBatch(t *testing.T) {
	r := &recorder{}
	b := New(Config{Method: "T.M", MaxRows: 10, MaxWait: time.Hour, Writers: 1, TupleSize: 1, Flush: r.flush})
	defer func() { _ = b.Close(context.Background()) }()
	res := submitAll(t, b, keys("k", 30))
	for k, err := range res {
		if err != nil {
			t.Fatalf("%s: %v", k, err)
		}
	}
	for _, batch := range r.batches {
		if len(batch) != 10 {
			t.Fatalf("batch of %d rows, want 10 (max_wait is an hour, so only max_rows closes one)", len(batch))
		}
	}
	if st := b.Stats(); st.Statements != 3 || st.FullBatches != 3 || st.Written != 30 {
		t.Fatalf("stats %+v", st)
	}
}

func TestMaxWaitClosesAPartialBatch(t *testing.T) {
	r := &recorder{}
	b := New(Config{Method: "T.M", MaxRows: 1000, MaxWait: 30 * time.Millisecond, Writers: 1, TupleSize: 1, Flush: r.flush})
	defer func() { _ = b.Close(context.Background()) }()
	start := time.Now()
	if err := b.Submit(context.Background(), Row{Key: "a"}); err != nil {
		t.Fatal(err)
	}
	if el := time.Since(start); el < 25*time.Millisecond || el > 2*time.Second {
		t.Fatalf("a lone row was answered after %v, want ≈ max_wait (30ms)", el)
	}
	if len(r.batches) != 1 || len(r.batches[0]) != 1 {
		t.Fatalf("batches %v", r.batches)
	}
}

func TestBatchIsCappedByBoundValues(t *testing.T) {
	b := New(Config{Method: "T.M", MaxRows: 100000, TupleSize: 7, Flush: (&recorder{}).flush})
	defer func() { _ = b.Close(context.Background()) }()
	if got, want := b.MaxRows(), dqlbind.MaxPlaceholders/7; got != want {
		t.Fatalf("MaxRows %d, want %d (rows × 7 values within %d)", got, want, dqlbind.MaxPlaceholders)
	}
}

func TestWritersBoundConcurrentStatements(t *testing.T) {
	r := &recorder{delay: 20 * time.Millisecond}
	b := New(Config{Method: "T.M", MaxRows: 5, MaxWait: time.Millisecond, Writers: 3, TupleSize: 1, Flush: r.flush})
	defer func() { _ = b.Close(context.Background()) }()
	submitAll(t, b, keys("k", 200))
	if m := r.maxAct.Load(); m > 3 || m < 2 {
		t.Fatalf("%d statements ran at once, want at most writers=3 (and more than one)", m)
	}
}

func TestEveryCallerGetsItsOwnAnswerAfterASplit(t *testing.T) {
	r := &recorder{}
	b := New(Config{Method: "T.M", MaxRows: 64, MaxWait: 50 * time.Millisecond, Writers: 1, TupleSize: 1, Flush: r.flush})
	defer func() { _ = b.Close(context.Background()) }()
	ks := append(keys("ok", 61), "bad1", "bad2", "bad3")
	res := submitAll(t, b, ks)
	for k, err := range res {
		switch {
		case strings.HasPrefix(k, "bad") && !errors.Is(err, errBad):
			t.Errorf("%s: %v, want its own constraint error", k, err)
		case strings.HasPrefix(k, "bad") && !strings.Contains(err.Error(), k):
			t.Errorf("%s got another row's error: %v", k, err)
		case strings.HasPrefix(k, "ok") && err != nil:
			t.Errorf("%s: %v — a good row must be written despite a bad one in its batch", k, err)
		}
	}
	w := r.written()
	for _, k := range ks {
		if strings.HasPrefix(k, "ok") && w[k] != 1 {
			t.Errorf("%s written %d times", k, w[k])
		}
	}
	if b.Stats().Splits == 0 {
		t.Fatal("no split recorded")
	}
}

func TestAConnectionErrorIsNotSplit(t *testing.T) {
	var calls atomic.Int32
	flush := func(ctx context.Context, rows []Row) ([]error, error) {
		calls.Add(1)
		return nil, context.DeadlineExceeded
	}
	b := New(Config{Method: "T.M", MaxRows: 16, MaxWait: 10 * time.Millisecond, Writers: 1, TupleSize: 1, Flush: flush})
	defer func() { _ = b.Close(context.Background()) }()
	res := submitAll(t, b, keys("k", 16))
	for _, err := range res {
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("got %v", err)
		}
	}
	if calls.Load() != 1 {
		t.Fatalf("%d statements for an unsplittable error, want 1", calls.Load())
	}
}

func TestCallerDeadlineEndsTheWait(t *testing.T) {
	r := &recorder{gate: make(chan struct{})}
	b := New(Config{Method: "T.M", MaxRows: 1, MaxWait: time.Millisecond, Writers: 1, TupleSize: 1, Flush: r.flush})
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	err := b.Submit(ctx, Row{Key: "slow"})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("got %v, want the caller's deadline", err)
	}
	if st := status.Convert(Status(ctx, "T.M", err, func(e error) error { return e })); st.Code() != codes.DeadlineExceeded {
		t.Fatalf("mapped to %v", st.Code())
	}
	close(r.gate)
	_ = b.Close(context.Background())
	// The row was already in a statement when the caller gave up: it is
	// written — what the docs promise ("may still be written").
	if r.written()["slow"] != 1 {
		t.Fatalf("written %v", r.written())
	}
}

func TestACallerThatGaveUpBeforeTheFlushIsSkipped(t *testing.T) {
	r := &recorder{}
	b := New(Config{Method: "T.M", MaxRows: 100, MaxWait: 80 * time.Millisecond, Writers: 1, TupleSize: 1, Flush: r.flush})
	defer func() { _ = b.Close(context.Background()) }()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- b.Submit(ctx, Row{Key: "gone"}) }()
	time.Sleep(10 * time.Millisecond)
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v", err)
	}
	if err := b.Submit(context.Background(), Row{Key: "stays"}); err != nil {
		t.Fatal(err)
	}
	w := r.written()
	if w["gone"] != 0 || w["stays"] != 1 {
		t.Fatalf("written %v", w)
	}
}

func TestCloseDrainsWhatWasHandedIn(t *testing.T) {
	r := &recorder{}
	b := New(Config{Method: "T.M", MaxRows: 1000, MaxWait: time.Hour, Writers: 2, TupleSize: 1, Flush: r.flush})
	res := make(chan error, 50)
	for _, k := range keys("k", 50) {
		go func() { res <- b.Submit(context.Background(), Row{Key: k}) }()
	}
	for b.Stats().Submitted < 50 {
		time.Sleep(time.Millisecond)
	}
	if err := b.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	for range 50 {
		if err := <-res; err != nil {
			t.Fatal(err)
		}
	}
	if len(r.written()) != 50 {
		t.Fatalf("drain wrote %d rows, want 50", len(r.written()))
	}
	if err := b.Submit(context.Background(), Row{Key: "late"}); !errors.Is(err, ErrClosed) {
		t.Fatalf("after Close: %v, want ErrClosed", err)
	}
	if st := status.Convert(Status(context.Background(), "T.M", ErrClosed, nil)); st.Code() != codes.Unavailable {
		t.Fatalf("ErrClosed mapped to %v", st.Code())
	}
}

func TestCloseGivesUpAtItsDeadline(t *testing.T) {
	r := &recorder{gate: make(chan struct{})} // never opens
	b := New(Config{Method: "T.M", MaxRows: 1, MaxWait: time.Millisecond, Writers: 1, TupleSize: 1, Flush: r.flush})
	res := make(chan error, 1)
	go func() { res <- b.Submit(context.Background(), Row{Key: "stuck"}) }()
	for b.Stats().Statements == 0 {
		time.Sleep(time.Millisecond)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := b.Close(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Close: %v", err)
	}
	// The abandoned statement's context ended, so its caller is answered.
	select {
	case err := <-res:
		if err == nil {
			t.Fatal("the stuck row was answered success")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the stuck caller was never answered")
	}
}

func TestPanicInFlushAnswersTheRows(t *testing.T) {
	b := New(Config{Method: "T.M", MaxRows: 1, MaxWait: time.Millisecond, Writers: 1, TupleSize: 1,
		Flush: func(context.Context, []Row) ([]error, error) { panic("boom") }})
	defer func() { _ = b.Close(context.Background()) }()
	if err := b.Submit(context.Background(), Row{Key: "a"}); err == nil || !strings.Contains(err.Error(), "panicked") {
		t.Fatalf("got %v", err)
	}
}

func TestWrongResultLength(t *testing.T) {
	b := New(Config{Method: "T.M", MaxRows: 1, MaxWait: time.Millisecond, Writers: 1, TupleSize: 1,
		Flush: func(context.Context, []Row) ([]error, error) { return nil, nil }})
	defer func() { _ = b.Close(context.Background()) }()
	if err := b.Submit(context.Background(), Row{Key: "a"}); !errors.Is(err, ErrResult) {
		t.Fatalf("got %v", err)
	}
}

func TestInvalidConfig(t *testing.T) {
	b := New(Config{Method: "T.M"})
	if err := b.Submit(context.Background(), Row{}); err == nil || !strings.Contains(err.Error(), "no Flush") {
		t.Fatalf("got %v", err)
	}
	if err := b.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func TestInCallerTx(t *testing.T) {
	if InCallerTx(context.Background()) {
		t.Fatal("no metadata")
	}
	ctx := callmetatest.NewIncomingContext(context.Background(), metadata.Pairs("w17-tx-id", "tx-1"))
	if !InCallerTx(ctx) {
		t.Fatal("w17-tx-id not seen")
	}
	ctx = callmetatest.NewIncomingContext(context.Background(), metadata.Pairs("w17-tx-id", ""))
	if InCallerTx(ctx) {
		t.Fatal("an empty id is no transaction")
	}
}

func TestStatusMapping(t *testing.T) {
	wrapped := errors.New("wrapped")
	wrap := func(error) error { return wrapped }
	ctx := context.Background()
	if Status(ctx, "T.M", nil, wrap) != nil {
		t.Fatal("nil")
	}
	if st := status.Convert(Status(ctx, "T.M", ErrConflict, wrap)); st.Code() != codes.InvalidArgument || len(st.Details()) != 1 {
		t.Fatalf("conflict → %v", st.Code())
	}
	if Status(ctx, "T.M", errBad, wrap) != wrapped {
		t.Fatal("a database error must go through the single-row method's wrap")
	}
	cctx, cancel := context.WithCancel(ctx)
	cancel()
	if st := status.Convert(Status(cctx, "T.M", context.Canceled, wrap)); st.Code() != codes.Canceled {
		t.Fatalf("canceled → %v", st.Code())
	}
}

func TestGroup(t *testing.T) {
	var g Group
	r := &recorder{}
	starts := 0
	cfg := func() Config {
		starts++
		return Config{Method: "T.M", MaxRows: 4, MaxWait: time.Millisecond, Writers: 1, TupleSize: 1, Flush: r.flush}
	}
	b1 := g.Buffer("T.M", cfg)
	b2 := g.Buffer("T.M", cfg)
	if b1 != b2 || starts != 1 {
		t.Fatalf("a method's buffer is started once (%d starts)", starts)
	}
	if err := b1.Submit(context.Background(), Row{Key: "a"}); err != nil {
		t.Fatal(err)
	}
	if err := g.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := g.Buffer("T.Other", cfg).Submit(context.Background(), Row{}); !errors.Is(err, ErrClosed) {
		t.Fatalf("after Close: %v", err)
	}
	if err := b1.Submit(context.Background(), Row{}); !errors.Is(err, ErrClosed) {
		t.Fatalf("closed buffer: %v", err)
	}
	// The stand-in a closed group hands out closes at once too.
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := g.Buffer("T.Late", cfg).Close(ctx); err != nil {
		t.Fatalf("closing the closed stand-in: %v", err)
	}
}

// TestManyCallersFanOut is the race detector's test: thousands of callers
// on few writers, every one answered exactly once with its own result.
func TestManyCallersFanOut(t *testing.T) {
	r := &recorder{}
	b := New(Config{Method: "T.M", MaxRows: 128, MaxWait: 2 * time.Millisecond, Writers: 4, TupleSize: 3, Flush: r.flush})
	ks := keys("k", 5000)
	res := submitAll(t, b, ks)
	if err := b.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	for k, err := range res {
		if err != nil {
			t.Fatalf("%s: %v", k, err)
		}
	}
	w := r.written()
	for _, k := range ks {
		if w[k] != 1 {
			t.Fatalf("%s written %d times", k, w[k])
		}
	}
	st := b.Stats()
	if st.Written != 5000 || st.Submitted != 5000 || st.Statements >= 5000/2 {
		t.Fatalf("stats %+v — 5000 callers must share statements", st)
	}
}

// A database that keeps refusing (UNAVAILABLE) gets fewer statements at
// once: the adaptive limit backs off from Writers, and the callers are
// still answered.
func TestWritersBackOffWhenTheDatabaseRefuses(t *testing.T) {
	var flushes atomic.Int32
	b := New(Config{Method: "T.M", MaxRows: 2, MaxWait: time.Millisecond, Writers: 8, TupleSize: 1,
		Flush: func(context.Context, []Row) ([]error, error) {
			flushes.Add(1)
			time.Sleep(time.Millisecond)
			return nil, status.Error(codes.Unavailable, "too many connections")
		}})
	defer func() { _ = b.Close(context.Background()) }()
	if got := b.Stats().WriteLimit; got != 8 {
		t.Fatalf("starts at %d, want Writers 8", got)
	}
	var wg sync.WaitGroup
	for i := range 200 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := b.Submit(context.Background(), Row{Key: fmt.Sprint(i), Args: []any{i}}); err == nil {
				t.Error("a refused statement answered success")
			}
		}()
	}
	wg.Wait()
	if got := b.Stats().WriteLimit; got >= 8 {
		t.Fatalf("WriteLimit %d after %d refused statements, want it backed off", got, flushes.Load())
	}
}
