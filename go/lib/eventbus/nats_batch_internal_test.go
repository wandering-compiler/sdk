package eventbus

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	natsserver "github.com/nats-io/nats-server/v2/test"
	natsgo "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"google.golang.org/protobuf/proto"

	w17pb "github.com/wandering-compiler/sdk/go/pb/w17"
)

// batchServer starts an embedded JetStream server the test may stop.
func batchServer(t *testing.T) *server.Server {
	t.Helper()
	opts := natsserver.DefaultTestOptions
	opts.Port = -1
	opts.JetStream = true
	opts.StoreDir = t.TempDir()
	srv := natsserver.RunServer(&opts)
	t.Cleanup(srv.Shutdown)
	if !srv.ReadyForConnections(5 * time.Second) {
		t.Fatal("embedded nats-server not ready")
	}
	return srv
}

// emitLog records the observer's emit calls.
type emitLog struct {
	NopObserver
	mu       sync.Mutex
	ok, fail int
}

func (l *emitLog) OnEmitSuccess(string, string) { l.mu.Lock(); l.ok++; l.mu.Unlock() }
func (l *emitLog) OnEmitFailure(string, string, error) {
	l.mu.Lock()
	l.fail++
	l.mu.Unlock()
}

func (l *emitLog) counts() (ok, fail int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.ok, l.fail
}

func newBatchBus(t *testing.T, url string, obs Observer, publishTimeout time.Duration) *NatsBus {
	t.Helper()
	bus, err := NewNatsBus(NatsBusOptions{DSN: url, DurablePrefix: "batch", Domain: "dom-a", Observer: obs, PublishTimeout: publishTimeout, ConnectWait: -1})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = bus.Close(context.Background()) })
	return bus
}

// outcomeRows fills the i-th outcome of a batch: id "row-<i>", written for
// even rows, and pad bytes of message for the rows pad marks.
func outcomeRows(pad func(i int) int) func(i int, out *w17pb.WriteOutcome) bool {
	return func(i int, out *w17pb.WriteOutcome) bool {
		out.Method, out.Id, out.User = "S.M", fmt.Sprintf("row-%03d", i), "u"
		if pad != nil {
			out.Message = strings.Repeat("x", pad(i))
		}
		return i%2 == 0
	}
}

// storedOutcomes reads channel's stream in order and returns each message's
// subject and decoded outcome id.
func storedOutcomes(t *testing.T, url, channel string) (subjects, ids []string) {
	t.Helper()
	nc, err := natsgo.Connect(url)
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	st, err := js.Stream(ctx, channel)
	if err != nil {
		t.Fatal(err)
	}
	info, err := st.Info(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for seq := info.State.FirstSeq; seq <= info.State.LastSeq && info.State.Msgs > 0; seq++ {
		m, err := st.GetMsg(ctx, seq)
		if err != nil {
			t.Fatal(err)
		}
		var out w17pb.WriteOutcome
		if err := proto.Unmarshal(m.Data, &out); err != nil {
			t.Fatal(err)
		}
		subjects = append(subjects, m.Subject)
		ids = append(ids, out.GetId())
	}
	return subjects, ids
}

// Every outcome of a batch is its own event on its own topic, stored in the
// batch's order with its own bytes — although one message was refilled for
// all of them, and their acknowledgements were awaited together.
func TestNatsBus_DispatchBatch_OrderAndPayloads_Embedded(t *testing.T) {
	srv := batchServer(t)
	obs := &emitLog{}
	bus := newBatchBus(t, srv.ClientURL(), obs, 0)
	const n = 300
	errs := make([]error, n)
	PublishWriteOutcome(bus, "batchorder").PublishOutcomes(context.Background(), errs, outcomeRows(func(i int) int { return i % 37 }))
	for i, err := range errs {
		if err != nil {
			t.Fatalf("row %d: %v", i, err)
		}
	}
	subjects, ids := storedOutcomes(t, srv.ClientURL(), "batchorder")
	if len(ids) != n {
		t.Fatalf("stored %d of %d", len(ids), n)
	}
	for i := range n {
		topic := W17FailedTopic
		if i%2 == 0 {
			topic = W17WrittenTopic
		}
		if want := fmt.Sprintf("row-%03d", i); ids[i] != want || subjects[i] != "batchorder."+topic {
			t.Fatalf("message %d is %s on %s, want %s on %s", i, ids[i], subjects[i], want, topic)
		}
	}
	if ok, fail := obs.counts(); ok != n || fail != 0 {
		t.Fatalf("observer: %d successes, %d failures", ok, fail)
	}
}

// The broker refuses some events of a batch (too large for the stream):
// those rows, and only those, answer an error — each its own, as Dispatch
// would have — and the observer hears about each.
func TestNatsBus_DispatchBatch_PartialAckFailure_Embedded(t *testing.T) {
	srv := batchServer(t)
	nc, err := natsgo.Connect(srv.ClientURL())
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	js, _ := jetstream.New(nc)
	// The stream as the bus makes it, plus a message size limit the bus
	// does not manage (so it keeps it).
	cfg := jetstream.StreamConfig{Name: "partial", Subjects: []string{"partial.>"}, Retention: jetstream.LimitsPolicy, MaxMsgSize: 256}
	applyNatsRetention(&cfg, StreamRetention{}, DefaultStreamMaxAge)
	if _, err := js.CreateStream(context.Background(), cfg); err != nil {
		t.Fatal(err)
	}
	obs := &emitLog{}
	bus := newBatchBus(t, srv.ClientURL(), obs, 0)
	const n = 40
	big := func(i int) bool { return i%5 == 3 }
	errs := make([]error, n)
	PublishWriteOutcome(bus, "partial").PublishOutcomes(context.Background(), errs, outcomeRows(func(i int) int {
		if big(i) {
			return 1024
		}
		return 0
	}))
	refused := 0
	for i, err := range errs {
		if big(i) != (err != nil) {
			t.Fatalf("row %d (big %v): %v", i, big(i), err)
		}
		if err != nil {
			refused++
		}
	}
	_, ids := storedOutcomes(t, srv.ClientURL(), "partial")
	if len(ids) != n-refused {
		t.Fatalf("stored %d, want %d", len(ids), n-refused)
	}
	for k := 1; k < len(ids); k++ {
		if ids[k-1] >= ids[k] {
			t.Fatalf("stored out of order: %s before %s", ids[k-1], ids[k])
		}
	}
	if ok, fail := obs.counts(); ok != n-refused || fail != refused {
		t.Fatalf("observer: %d successes, %d failures; want %d, %d", ok, fail, n-refused, refused)
	}
}

// A batch whose acknowledgements do not come returns when its context ends
// — the batch's one deadline — with that context's error for every row
// still unanswered, not after a timeout per row.
func TestNatsBus_DispatchBatch_Timeout_Embedded(t *testing.T) {
	srv := batchServer(t)
	obs := &emitLog{}
	bus := newBatchBus(t, srv.ClientURL(), obs, time.Minute)
	if err := bus.Dispatch(context.Background(), "batchtimeout", "warm", &w17pb.WriteOutcome{}); err != nil {
		t.Fatal(err)
	}
	srv.Shutdown() // every publish now waits for an acknowledgement that never comes
	const n = 50
	errs := make([]error, n)
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	start := time.Now()
	PublishWriteOutcome(bus, "batchtimeout").PublishOutcomes(ctx, errs, outcomeRows(nil))
	if took := time.Since(start); took > 3*time.Second {
		t.Fatalf("the batch took %v, its deadline was 300ms", took)
	}
	for i, err := range errs {
		if err == nil {
			t.Fatalf("row %d was answered published with the broker down", i)
		}
	}
	if ok, fail := obs.counts(); ok != 1 || fail != n {
		t.Fatalf("observer: %d successes, %d failures", ok, fail)
	}
}

// The connection drops in the middle of a batch: the rows sent before were
// acknowledged or fail, the rows after fail, every row is answered, and the
// batch returns within the per-event acknowledgement bound (PublishTimeout)
// rather than the batch's much longer deadline.
func TestNatsBus_DispatchBatch_ConnectionLostMidBatch_Embedded(t *testing.T) {
	srv := batchServer(t)
	obs := &emitLog{}
	bus := newBatchBus(t, srv.ClientURL(), obs, 500*time.Millisecond)
	if err := bus.Dispatch(context.Background(), "batchlost", "warm", &w17pb.WriteOutcome{}); err != nil {
		t.Fatal(err)
	}
	const n, cut = 60, 30
	errs := make([]error, n)
	fill := outcomeRows(nil)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	start := time.Now()
	PublishWriteOutcome(bus, "batchlost").PublishOutcomes(ctx, errs, func(i int, out *w17pb.WriteOutcome) bool {
		if i == cut {
			srv.Shutdown()
		}
		return fill(i, out)
	})
	if took := time.Since(start); took > 10*time.Second {
		t.Fatalf("the batch took %v", took)
	}
	failed := 0
	for i, err := range errs {
		if err != nil {
			failed++
		} else if i >= cut {
			t.Fatalf("row %d, sent after the broker went away, was answered published", i)
		}
	}
	if ok, fail := obs.counts(); ok+fail != n+1 || fail != failed {
		t.Fatalf("observer: %d successes, %d failures; %d rows failed", ok, fail, failed)
	}
}

// The broker lost the stream the bus had cached: the batch's events find no
// stream, the bus re-creates it and publishes them once more — all of them,
// in order — as Dispatch does for one.
func TestNatsBus_DispatchBatch_StreamLost_Embedded(t *testing.T) {
	srv := batchServer(t)
	obs := &emitLog{}
	bus := newBatchBus(t, srv.ClientURL(), obs, 0)
	if err := bus.Dispatch(context.Background(), "batchlost2", "warm", &w17pb.WriteOutcome{}); err != nil {
		t.Fatal(err)
	}
	nc, err := natsgo.Connect(srv.ClientURL())
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	js, _ := jetstream.New(nc)
	if err := js.DeleteStream(context.Background(), "batchlost2"); err != nil {
		t.Fatal(err)
	}
	const n = 20
	errs := make([]error, n)
	PublishWriteOutcome(bus, "batchlost2").PublishOutcomes(context.Background(), errs, outcomeRows(nil))
	for i, err := range errs {
		if err != nil {
			t.Fatalf("row %d: %v", i, err)
		}
	}
	_, ids := storedOutcomes(t, srv.ClientURL(), "batchlost2")
	if len(ids) != n {
		t.Fatalf("stored %d of %d", len(ids), n)
	}
	for i, id := range ids {
		if want := fmt.Sprintf("row-%03d", i); id != want {
			t.Fatalf("message %d is %s, want %s", i, id, want)
		}
	}
}

// A closed connection fails the whole batch at once, every row with the
// error Dispatch answers.
func TestNatsBus_DispatchBatch_ClosedConnection_Embedded(t *testing.T) {
	srv := batchServer(t)
	obs := &emitLog{}
	bus := newBatchBus(t, srv.ClientURL(), obs, 0)
	bus.conn.Close()
	errs := make([]error, 5)
	PublishWriteOutcome(bus, "batchclosed").PublishOutcomes(context.Background(), errs, outcomeRows(nil))
	for i, err := range errs {
		if !errors.Is(err, natsgo.ErrConnectionClosed) {
			t.Fatalf("row %d: %v", i, err)
		}
	}
	if ok, fail := obs.counts(); ok != 0 || fail != 5 {
		t.Fatalf("observer: %d successes, %d failures", ok, fail)
	}
}

// recordingBus is a Dispatcher that does not publish batches.
type recordingBus struct {
	msgs   []proto.Message
	topics []string
	fail   map[int]error
}

func (r *recordingBus) Dispatch(_ context.Context, _, topic string, m proto.Message) error {
	r.msgs = append(r.msgs, m)
	r.topics = append(r.topics, topic)
	return r.fail[len(r.msgs)-1]
}

// A bus that does not publish batches (memory, Redis, Service Bus, any
// wrapper) gets one Dispatch per outcome, in order, each with a message of
// its own — what it got before — and each row its own error.
func TestPublishOutcomes_OtherBusesOneDispatchPerOutcome(t *testing.T) {
	for _, d := range []Dispatcher{NewMemoryBus(), (*RedisBus)(nil), (*ServiceBusBus)(nil)} {
		if _, ok := d.(BatchDispatcher); ok {
			t.Fatalf("%T publishes batches; this test covers the ones that do not", d)
		}
	}
	bus := &recordingBus{fail: map[int]error{2: errors.New("down")}}
	errs := make([]error, 4)
	PublishWriteOutcome(bus, "hub").PublishOutcomes(context.Background(), errs, outcomeRows(nil))
	if len(bus.msgs) != 4 {
		t.Fatalf("%d dispatches", len(bus.msgs))
	}
	for i, m := range bus.msgs {
		if got := m.(*w17pb.WriteOutcome).GetId(); got != fmt.Sprintf("row-%03d", i) {
			t.Fatalf("dispatch %d carried %s", i, got)
		}
		for j := range i {
			if bus.msgs[j] == m {
				t.Fatalf("dispatches %d and %d shared one message", j, i)
			}
		}
		if (i%2 == 0) != (bus.topics[i] == W17WrittenTopic) {
			t.Fatalf("dispatch %d on %s", i, bus.topics[i])
		}
		if (i == 2) != (errs[i] != nil) {
			t.Fatalf("row %d: %v", i, errs[i])
		}
	}
	nilErrs := make([]error, 2)
	PublishWriteOutcome(nil, "hub").PublishOutcomes(context.Background(), nilErrs, outcomeRows(nil))
	for _, err := range nilErrs {
		if !errors.Is(err, ErrNoBus) {
			t.Fatalf("nil bus: %v", err)
		}
	}
}

// The memory bus delivers every outcome of a batch, as before.
func TestPublishOutcomes_MemoryBusDelivers(t *testing.T) {
	bus := NewMemoryBus()
	sub, err := bus.Subscriber(context.Background(), "hub")
	if err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	got := map[string]string{}
	if err := sub.Subscribe(context.Background(), EveryTopic, func(_ context.Context, topic string, raw []byte) error {
		var out w17pb.WriteOutcome
		if err := proto.Unmarshal(raw, &out); err != nil {
			return err
		}
		mu.Lock()
		got[out.GetId()] = topic
		mu.Unlock()
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	const n = 10
	errs := make([]error, n)
	PublishWriteOutcome(bus, "hub").PublishOutcomes(context.Background(), errs, outcomeRows(nil))
	if err := sub.Drain(context.Background()); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	for i := range n {
		if errs[i] != nil {
			t.Fatalf("row %d: %v", i, errs[i])
		}
		want := W17FailedTopic
		if i%2 == 0 {
			want = W17WrittenTopic
		}
		if topic := got[fmt.Sprintf("row-%03d", i)]; topic != want {
			t.Fatalf("row %d delivered on %q, want %q", i, topic, want)
		}
	}
}

// A batch whose context ended forgets its unsettled publishes: their late
// answers change nothing (the batch's errs belongs to its caller again),
// while publishes settled in time keep their answers, and a batch done
// before its context ended is not touched by it.
func TestPubWaits_LateAnswersAfterTheBatchGaveUp(t *testing.T) {
	var w pubWaits
	errs := make([]error, 3)
	msgs := make([]natsgo.Msg, 3)
	b := w.begin(errs)
	for i := range msgs {
		w.add(b, &msgs[i], i)
	}
	refused := errors.New("refused")
	w.settle(&msgs[0], nil)
	w.settle(&msgs[1], refused)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	w.await(ctx, b, msgs)
	if errs[0] != nil || !errors.Is(errs[1], refused) || !errors.Is(errs[2], context.Canceled) {
		t.Fatalf("errs %v", errs)
	}
	errs[2] = nil // the caller's again
	w.settle(&msgs[2], refused)
	if errs[2] != nil || len(w.m) != 0 {
		t.Fatalf("a late answer wrote %v; %d entries left", errs[2], len(w.m))
	}

	// All settled before await: done, whatever ctx says afterwards.
	b = w.begin(errs)
	w.add(b, &msgs[0], 0)
	w.settle(&msgs[0], nil)
	w.await(ctx, b, msgs[:1])
	if errs[0] != nil {
		t.Fatalf("a settled publish answered %v", errs[0])
	}
}
