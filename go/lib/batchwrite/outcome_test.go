package batchwrite

import (
	"context"
	"encoding/base64"
	"errors"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protowire"

	"github.com/wandering-compiler/sdk/go/internal/callmeta/callmetatest"
	"github.com/wandering-compiler/sdk/go/lib/restgw"
	w17pb "github.com/wandering-compiler/sdk/go/pb/w17"
)

// outcomeSink records what Config.Outcome received.
type outcomeSink struct {
	mu   sync.Mutex
	got  map[string]error
	rows map[string]Row
	all  chan struct{}
	want int
}

func newSink(want int) *outcomeSink {
	return &outcomeSink{got: map[string]error{}, rows: map[string]Row{}, all: make(chan struct{}), want: want}
}

func (s *outcomeSink) outcome(_, _ context.Context, r Row, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.got[r.Key] = err
	s.rows[r.Key] = r
	if len(s.got) == s.want {
		close(s.all)
	}
}

func (s *outcomeSink) wait(t *testing.T) {
	t.Helper()
	select {
	case <-s.all:
	case <-time.After(5 * time.Second):
		t.Fatalf("outcomes: got %d of %d", len(s.got), s.want)
	}
}

func TestAcceptAnswersBeforeTheWriteAndReportsTheOutcome(t *testing.T) {
	rec := &recorder{gate: make(chan struct{})}
	sink := newSink(3)
	b := New(Config{Method: "S.M", MaxRows: 10, MaxWait: time.Millisecond, Writers: 1, Flush: rec.flush, Outcome: OutcomeFunc(sink.outcome)})
	defer func() { _ = b.Close(context.Background()) }()

	for _, k := range []string{"a", "bad-b", "c"} {
		// Every Accept returns while the flush is still held at its gate.
		if err := b.Accept(context.Background(), Row{Key: k, User: "u-" + k, Labels: map[string]string{"org_id": "o1"}}); err != nil {
			t.Fatalf("Accept(%s): %v", k, err)
		}
	}
	if st := b.Stats(); st.Accepted != 3 || st.Outcomes != 0 {
		t.Fatalf("before the write: %+v", st)
	}
	close(rec.gate)
	sink.wait(t)
	if sink.got["a"] != nil || sink.got["c"] != nil {
		t.Fatalf("written rows reported %v / %v", sink.got["a"], sink.got["c"])
	}
	if !errors.Is(sink.got["bad-b"], errBad) {
		t.Fatalf("the failing row's outcome is %v, want its own error", sink.got["bad-b"])
	}
	if r := sink.rows["a"]; r.User != "u-a" || r.Labels["org_id"] != "o1" {
		t.Fatalf("the outcome lost the row's caller: %+v", r)
	}
}

func TestAnAcceptedRowOutlivesItsCaller(t *testing.T) {
	rec := &recorder{gate: make(chan struct{})}
	sink := newSink(1)
	b := New(Config{Method: "S.M", MaxRows: 10, MaxWait: time.Millisecond, Writers: 1, Flush: rec.flush, Outcome: OutcomeFunc(sink.outcome)})
	defer func() { _ = b.Close(context.Background()) }()
	ctx, cancel := context.WithCancel(context.Background())
	if err := b.Accept(ctx, Row{Key: "k"}); err != nil {
		t.Fatal(err)
	}
	cancel() // the call ended: an ACK_AFTER_COMMIT row would be skipped now
	close(rec.gate)
	sink.wait(t)
	if sink.got["k"] != nil || rec.written()["k"] != 1 {
		t.Fatalf("outcome %v, written %d", sink.got["k"], rec.written()["k"])
	}
}

func TestAcceptRefusals(t *testing.T) {
	rec := &recorder{}
	noOutcome := New(Config{Method: "S.M", Flush: rec.flush})
	defer func() { _ = noOutcome.Close(context.Background()) }()
	if err := noOutcome.Accept(context.Background(), Row{Key: "k"}); !errors.Is(err, ErrNoOutcome) {
		t.Fatalf("no Outcome: %v", err)
	}

	b := New(Config{Method: "S.M", Flush: rec.flush, Outcome: OutcomeFunc(func(context.Context, context.Context, Row, error) {})})
	if err := b.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := b.Accept(context.Background(), Row{Key: "k"}); !errors.Is(err, ErrClosed) {
		t.Fatalf("closed: %v", err)
	}
	var g Group
	_ = g.Close(context.Background())
	if err := g.Buffer("S.M", func() Config { return Config{} }).Accept(context.Background(), Row{Key: "k"}); !errors.Is(err, ErrClosed) {
		t.Fatalf("closed group: %v", err)
	}
}

func TestAFullBufferRefusesAtTheCallersDeadline(t *testing.T) {
	rec := &recorder{gate: make(chan struct{})}
	var outcomes sync.Map
	b := New(Config{Method: "S.M", MaxRows: 1, MaxWait: time.Millisecond, Writers: 1, Flush: rec.flush,
		Outcome: OutcomeFunc(func(_, _ context.Context, r Row, err error) { outcomes.Store(r.Key, err) })})
	defer func() { _ = b.Close(context.Background()) }()
	// One row in the held flush, one waiting for the writer, the channel's
	// room (MaxRows × (Writers+1) = 2): the next caller waits for room.
	refused := ""
	for i, k := range keys("k", 8) {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
		err := b.Accept(ctx, Row{Key: k})
		cancel()
		if err != nil {
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("row %d: %v", i, err)
			}
			refused = k
			break
		}
	}
	if refused == "" {
		t.Fatal("a full buffer accepted every row")
	}
	close(rec.gate)
	_ = b.Close(context.Background())
	if _, ok := outcomes.Load(refused); ok {
		t.Fatalf("a row that was not accepted got an outcome")
	}
	if st := b.Stats(); st.Refused != 1 || st.Outcomes != st.Accepted {
		t.Fatalf("stats %+v", st)
	}
}

func TestCloseWaitsForTheOutcomes(t *testing.T) {
	rec := &recorder{}
	var mu sync.Mutex
	delivered := 0
	b := New(Config{Method: "S.M", MaxRows: 50, MaxWait: time.Hour, Writers: 2, OutcomeWorkers: 2, Flush: rec.flush,
		Outcome: OutcomeFunc(func(context.Context, context.Context, Row, error) {
			time.Sleep(2 * time.Millisecond) // a publish
			mu.Lock()
			delivered++
			mu.Unlock()
		})})
	for _, k := range keys("k", 120) {
		if err := b.Accept(context.Background(), Row{Key: k}); err != nil {
			t.Fatal(err)
		}
	}
	if err := b.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if delivered != 120 {
		t.Fatalf("Close returned with %d of 120 outcomes delivered", delivered)
	}
}

func TestAnOutcomePanicIsContained(t *testing.T) {
	rec := &recorder{}
	sink := newSink(2)
	b := New(Config{Method: "S.M", MaxRows: 10, MaxWait: time.Millisecond, Writers: 1, OutcomeWorkers: 1, Flush: rec.flush,
		Outcome: OutcomeFunc(func(ctx, _ context.Context, r Row, err error) {
			if r.Key == "boom" {
				panic("publish")
			}
			sink.outcome(ctx, ctx, r, err)
		})})
	defer func() { _ = b.Close(context.Background()) }()
	for _, k := range []string{"boom", "a", "b"} {
		if err := b.Accept(context.Background(), Row{Key: k}); err != nil {
			t.Fatal(err)
		}
	}
	sink.wait(t)
}

func TestAbandonedAcceptedRowsFail(t *testing.T) {
	rec := &recorder{gate: make(chan struct{})} // never opened
	sink := newSink(1)
	b := New(Config{Method: "S.M", MaxRows: 10, MaxWait: time.Millisecond, Writers: 1, Flush: rec.flush, Outcome: OutcomeFunc(sink.outcome)})
	if err := b.Accept(context.Background(), Row{Key: "k"}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(20 * time.Millisecond) // in the held flush
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	_ = b.Close(ctx)
	sink.wait(t)
	if !errors.Is(sink.got["k"], context.Canceled) {
		t.Fatalf("abandoned row's outcome %v", sink.got["k"])
	}
}

func TestOutcomesPublishesTheRowsResult(t *testing.T) {
	type sent struct {
		written bool
		out     *w17pb.WriteOutcome
	}
	var got []sent
	pubErr := error(nil)
	publish := func(_ context.Context, written bool, out *w17pb.WriteOutcome) error {
		got = append(got, sent{written, out})
		return pubErr
	}
	wrapped := status.New(codes.InvalidArgument, "S.M: duplicate key")
	wrapped, _ = wrapped.WithDetails(&w17pb.ErrorDetail{Code: "UNIQUE_VIOLATION"})
	wrap := func(context.Context, error) error { return wrapped.Err() }
	f := Outcomes("S.M", Publish(publish), wrap)

	ctx := context.Background()
	f.Outcomes(ctx, []RowOutcome{
		{Ctx: ctx, Row: Row{Key: "id-1", User: "u1", Labels: map[string]string{"org_id": "o"}}},
		{Ctx: ctx, Row: Row{Key: "id-2", User: "u1"}, Err: errors.New("pq: duplicate key")},
		{Ctx: ctx, Row: Row{Key: "id-3", User: "u1"}, Err: ErrClosed},
	})
	pubErr = errors.New("broker down")
	f.Outcomes(ctx, []RowOutcome{{Ctx: ctx, Row: Row{Key: "id-4", User: "u1"}}}) // counted, logged, not fatal

	if len(got) != 4 {
		t.Fatalf("published %d", len(got))
	}
	w := got[0]
	if !w.written || w.out.GetId() != "id-1" || w.out.GetMethod() != "S.M" || w.out.GetUser() != "u1" || w.out.GetLabels()["org_id"] != "o" || w.out.GetCode() != "" {
		t.Fatalf("written outcome %+v", w)
	}
	f2 := got[1]
	if f2.written || f2.out.GetCode() != "INVALID_ARGUMENT" || f2.out.GetReason() != "UNIQUE_VIOLATION" || f2.out.GetMessage() != "S.M: duplicate key" {
		t.Fatalf("failed outcome %+v", f2.out)
	}
	if got[2].written || got[2].out.GetCode() != "UNAVAILABLE" {
		t.Fatalf("shutdown outcome %+v", got[2].out)
	}
}

func TestCodeNameIsTheGatewaysSpelling(t *testing.T) {
	for c := codes.OK; c <= codes.Unauthenticated; c++ {
		if got, want := codeName(c), restgw.GRPCCodeName(c); got != want {
			t.Errorf("%v: %q, the gateway says %q", c, got, want)
		}
	}
}

func TestCallerReadsTheGatewayStamps(t *testing.T) {
	env := protowire.AppendTag(nil, 1, protowire.VarintType)
	env = protowire.AppendVarint(env, 7)
	env = protowire.AppendTag(env, 2, protowire.BytesType)
	env = protowire.AppendString(env, "user-9")
	md := metadata.Pairs("x-w17-user", base64.StdEncoding.EncodeToString(env), "w17-label-org_id", "org-1")
	user, labels := Caller(callmetatest.NewIncomingContext(context.Background(), md))
	if user != "user-9" || labels["org_id"] != "org-1" || len(labels) != 1 {
		t.Fatalf("Caller = %q %v", user, labels)
	}
	if user, labels := Caller(context.Background()); user != "" || labels != nil {
		t.Fatalf("no metadata: %q %v", user, labels)
	}
}
