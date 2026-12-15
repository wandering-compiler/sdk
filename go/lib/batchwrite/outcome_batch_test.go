package batchwrite

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	w17pb "github.com/wandering-compiler/sdk/go/pb/w17"
)

// ctxLog records the publish context every outcome received.
type ctxLog struct {
	mu   sync.Mutex
	ctxs map[string]context.Context
	all  chan struct{}
	want int
}

func (l *ctxLog) outcome(_, publishCtx context.Context, r Row, _ error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.ctxs[r.Key] = publishCtx
	if len(l.ctxs) == l.want {
		close(l.all)
	}
}

// The accepted rows of one written batch share ONE publish context, whose
// deadline is the per-row budget times the batch's accepted rows — what the
// rows had when each had its own — and which ends once all of them were
// delivered. A batch whose statement was split keeps one context too.
func TestOutcomesShareOneContextPerBatch(t *testing.T) {
	for _, split := range []bool{false, true} {
		t.Run(fmt.Sprint("split=", split), func(t *testing.T) {
			const rows = 5
			log := &ctxLog{ctxs: map[string]context.Context{}, all: make(chan struct{}), want: rows}
			flush := func(_ context.Context, rs []Row) ([]error, error) {
				if split && len(rs) > 1 {
					return nil, errors.New("split me")
				}
				return make([]error, len(rs)), nil
			}
			b := New(Config{Method: "S.M", MaxRows: rows, MaxWait: time.Hour, Writers: 1, Flush: flush, Outcome: log.outcome})
			defer func() { _ = b.Close(context.Background()) }()
			start := time.Now()
			for i := range rows {
				if err := b.Accept(context.Background(), Row{Key: fmt.Sprint("r", i)}); err != nil {
					t.Fatal(err)
				}
			}
			select {
			case <-log.all:
			case <-time.After(5 * time.Second):
				t.Fatal("outcomes never arrived")
			}
			var shared context.Context
			for k, ctx := range log.ctxs {
				if shared == nil {
					shared = ctx
				}
				if ctx != shared {
					t.Fatalf("row %s got its own context; want one per batch", k)
				}
			}
			dl, ok := shared.Deadline()
			if !ok {
				t.Fatal("the batch's publish context has no deadline")
			}
			budget := rows * OutcomePublishTimeout
			if dl.Before(start.Add(budget)) || dl.After(time.Now().Add(budget)) {
				t.Errorf("deadline %v from the start, want %v (per-row timeout × rows)", dl.Sub(start), budget)
			}
			deadline := time.Now().Add(5 * time.Second)
			for shared.Err() == nil && time.Now().Before(deadline) {
				time.Sleep(5 * time.Millisecond)
			}
			if !errors.Is(shared.Err(), context.Canceled) {
				t.Errorf("after every outcome was delivered the context is %v, want cancelled", shared.Err())
			}
		})
	}
}

// One row's failed publish loses that row's outcome only: every other row
// of the batch is still published, and the failure is counted.
func TestOutcomesAFailedPublishDoesNotDropTheRest(t *testing.T) {
	const rows = 6
	var mu sync.Mutex
	published := map[string]bool{}
	done := make(chan struct{})
	publish := func(ctx context.Context, _ bool, out *w17pb.WriteOutcome) error {
		mu.Lock()
		defer mu.Unlock()
		published[out.GetId()] = true
		if len(published) == rows {
			close(done)
		}
		if out.GetId() == "r1" || out.GetId() == "r4" {
			return errors.New("broker down")
		}
		return ctx.Err()
	}
	flush := func(_ context.Context, rs []Row) ([]error, error) { return make([]error, len(rs)), nil }
	b := New(Config{Method: "S.M", MaxRows: rows, MaxWait: time.Hour, Writers: 1, OutcomeWorkers: 1, Flush: flush,
		Outcome: Outcomes("S.M", publish, func(_ context.Context, err error) error { return err })})
	for i := range rows {
		if err := b.Accept(context.Background(), Row{Key: fmt.Sprint("r", i)}); err != nil {
			t.Fatal(err)
		}
	}
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatalf("published %d of %d outcomes", len(published), rows)
	}
	if err := b.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if st := b.Stats(); st.Outcomes != rows {
		t.Errorf("Stats.Outcomes = %d, want %d", st.Outcomes, rows)
	}
}
