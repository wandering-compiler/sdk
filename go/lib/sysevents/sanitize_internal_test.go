package sysevents

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/wandering-compiler/sdk/go/internal/callmeta/callmetatest"
	syseventspb "github.com/wandering-compiler/sdk/go/pb/w17/sysevents"
)

const badUTF8 = "\xff\xfe"

// brokerDispatcher is a broker: it marshals what it is handed (and so
// refuses what proto.Marshal refuses), fails the first fails dispatches as
// a broker that is down does, and keeps every batch it took.
type brokerDispatcher struct {
	mu      sync.Mutex
	fails   int
	calls   int
	refused int
	batches []*syseventspb.SystemEvents
}

func (d *brokerDispatcher) Dispatch(_ context.Context, _, _ string, m proto.Message) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.calls++
	if d.calls <= d.fails {
		return errors.New("broker unavailable")
	}
	raw, err := proto.Marshal(m)
	if err != nil {
		d.refused++
		return err
	}
	var b syseventspb.SystemEvents
	if err := proto.Unmarshal(raw, &b); err != nil {
		return err
	}
	d.batches = append(d.batches, &b)
	return nil
}

func (d *brokerDispatcher) events() []*syseventspb.SystemEvent {
	d.mu.Lock()
	defer d.mu.Unlock()
	var out []*syseventspb.SystemEvent
	for _, b := range d.batches {
		out = append(out, b.GetEvents()...)
	}
	return out
}

func failWith(msg string) func(context.Context, any) (any, error) {
	return func(context.Context, any) (any, error) { return nil, status.Error(codes.Internal, msg) }
}

// One event whose status message is not UTF-8, among good ones in the same
// batch: every event reaches the broker, the bad one with U+FFFD, and the
// batch is written once — nothing is retried. With a broker that is down
// for the first writes, the same batch is still retried.
func TestWriter_InvalidUTF8EventDoesNotBlockItsBatch(t *testing.T) {
	for _, downFor := range []int{0, 3} {
		d := &brokerDispatcher{fails: downFor}
		r := New(Config{
			Service: "orders", Queues: 1, BatchWait: time.Hour,
			RetryMin: time.Millisecond, RetryMax: 4 * time.Millisecond,
			Sink: StreamSink{Dispatcher: d},
		})
		_, _ = call(t, r, context.Background(), "a", echo)
		_, _ = call(t, r, context.Background(), "b", failWith("no order "+badUTF8+" here"))
		_, _ = call(t, r, context.Background(), "c", echo)
		closeOK(t, r)

		evs := d.events()
		if len(evs) != 3 {
			t.Fatalf("down %d: %d events reached the broker, want 3", downFor, len(evs))
		}
		// A run of invalid bytes becomes one U+FFFD.
		if got := evs[1].GetError(); got != "no order \uFFFD here" {
			t.Fatalf("down %d: error = %q", downFor, got)
		}
		if evs[0].GetError() != "" || evs[2].GetError() != "" {
			t.Fatalf("down %d: good events changed: %v %v", downFor, evs[0], evs[2])
		}
		s := r.Stats()
		if s.Batches != 1 || s.Written != 3 || s.Sanitized != 1 || s.Dropped != 0 || s.WriteFailures != uint64(downFor) {
			t.Fatalf("down %d: stats %+v", downFor, s)
		}
		if d.refused != 0 || d.calls != downFor+1 {
			t.Fatalf("down %d: %d dispatches, %d refused", downFor, d.calls, d.refused)
		}
	}
}

// A sink that is handed messages (MemorySink) gets the sanitized event too:
// whatever its subscriber does with it, it marshals.
func TestWriter_InvalidUTF8MetadataMemorySink(t *testing.T) {
	sink := newCollect()
	r := New(Config{Service: "orders", Sink: sink})
	ctx := callmetatest.NewIncomingContext(context.Background(), metadata.Pairs("x-w17-label-src", "v"+badUTF8))
	_, _ = call(t, r, ctx, "a", echo)
	_, _ = call(t, r, context.Background(), "b", echo)
	closeOK(t, r)
	evs := sink.events()
	if len(evs) != 2 {
		t.Fatalf("%d events", len(evs))
	}
	for _, ev := range evs {
		if _, err := proto.Marshal(ev); err != nil {
			t.Fatalf("event does not marshal: %v", err)
		}
	}
	if s := r.Stats(); s.Written != 2 || s.Sanitized != 1 {
		t.Fatalf("stats %+v", s)
	}
}

// validUTF8 reaches every string of an event — singular, repeated, map
// key and value, nested — and leaves the event it was given as it was:
// its slices and maps may be another event's too.
func TestValidUTF8_EveryStringAndACopy(t *testing.T) {
	ev := &syseventspb.SystemEvent{
		TypeId:   1,
		Request:  []byte{0xff}, // bytes are not text: kept
		Error:    badUTF8,
		Origin:   "rest" + badUTF8,
		Chain:    []string{"ok", badUTF8},
		Metadata: map[string]string{"k": badUTF8, badUTF8: "v", "fine": "yes"},
		Edge: &syseventspb.Edge{
			Route: badUTF8, RequestId: badUTF8, HttpMethod: badUTF8,
			Client: &syseventspb.Client{Ip: badUTF8, UserAgent: badUTF8, Referrer: badUTF8, Utm: map[string]string{"utm_source": badUTF8}},
		},
		Outbound: &syseventspb.Outbound{
			Peer: badUTF8, Name: badUTF8, Attributes: map[string]string{"a": badUTF8},
			Notes: []*syseventspb.Note{{Name: badUTF8, Attrs: map[string]string{badUTF8: badUTF8}}},
		},
		Metrics: &syseventspb.MetricsSnapshot{Series: []*syseventspb.MetricSeries{{Name: badUTF8, Description: badUTF8, Attributes: map[string]string{"x": badUTF8}}}},
	}
	orig := proto.Clone(ev)
	got := validUTF8(ev)
	if !proto.Equal(ev, orig) {
		t.Fatal("validUTF8 changed its input")
	}
	if _, err := proto.Marshal(got); err != nil {
		t.Fatalf("still does not marshal: %v", err)
	}
	if _, err := marshalEvent(got); err != nil {
		t.Fatalf("the hand encoder still refuses it: %v", err)
	}
	const r = "\uFFFD"
	if got.GetError() != r || got.GetOrigin() != "rest"+r || got.GetChain()[0] != "ok" || got.GetChain()[1] != r {
		t.Fatalf("top-level strings: %v", got)
	}
	if md := got.GetMetadata(); len(md) != 3 || md["k"] != r || md[r] != "v" || md["fine"] != "yes" {
		t.Fatalf("metadata: %v", md)
	}
	if got.GetEdge().GetClient().GetUtm()["utm_source"] != r || got.GetOutbound().GetNotes()[0].GetAttrs()[r] != r {
		t.Fatalf("nested maps: %v", got)
	}
	if string(got.GetRequest()) != "\xff" {
		t.Fatalf("request bytes changed: %x", got.GetRequest())
	}
}
