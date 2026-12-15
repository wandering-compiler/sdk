package subscriber

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/bufbuild/protocompile"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/dynamicpb"

	"github.com/wandering-compiler/sdk/go/lib/eventbus"
	"github.com/wandering-compiler/sdk/go/lib/metrics"
	"github.com/wandering-compiler/sdk/go/lib/redact"
	"github.com/wandering-compiler/sdk/go/lib/sysevents"
	syseventspb "github.com/wandering-compiler/sdk/go/pb/w17/sysevents"
)

// A project's service, as the subscriber binary would link it: compiled
// here, with the plans its generated `_redact.pb.go` would register
// (`password`, `token` and `secret` are sensitive).
const testProto = `
syntax = "proto3";
package sysevsubtest;

message CreateReq { string title = 1; string password = 2; Inner inner = 3; }
message Inner { string note = 1; string token = 2; }
message CreateRes { string id = 1; string secret = 2; }

service Notes {
  rpc Create(CreateReq) returns (CreateRes);
  rpc Watch(CreateReq) returns (stream CreateRes);
}
`

const (
	createMethod = "/sysevsubtest.Notes/Create"
	watchMethod  = "/sysevsubtest.Notes/Watch"
)

var (
	setupOnce sync.Once
	testFiles *protoregistry.Files
	reqDesc   protoreflect.MessageDescriptor
	resDesc   protoreflect.MessageDescriptor
)

func setup(t testing.TB) {
	t.Helper()
	setupOnce.Do(func() {
		c := protocompile.Compiler{Resolver: protocompile.WithStandardImports(&protocompile.SourceResolver{
			Accessor: protocompile.SourceAccessorFromMap(map[string]string{"sysevsubtest.proto": testProto}),
		})}
		files, err := c.Compile(context.Background(), "sysevsubtest.proto")
		if err != nil {
			panic(err)
		}
		testFiles = new(protoregistry.Files)
		if err := testFiles.RegisterFile(files[0]); err != nil {
			panic(err)
		}
		reqDesc = files[0].Messages().ByName("CreateReq")
		resDesc = files[0].Messages().ByName("CreateRes")
		redact.Register(map[string]redact.Plan{
			"sysevsubtest.CreateReq": {Skip: []protowire.Number{2}},
			"sysevsubtest.Inner":     {Skip: []protowire.Number{2}},
			"sysevsubtest.CreateRes": {Skip: []protowire.Number{2}},
		})
	})
}

func newReq(title, password, note, token string) *dynamicpb.Message {
	m := dynamicpb.NewMessage(reqDesc)
	fs := reqDesc.Fields()
	m.Set(fs.ByName("title"), protoreflect.ValueOfString(title))
	m.Set(fs.ByName("password"), protoreflect.ValueOfString(password))
	inner := m.Mutable(fs.ByName("inner")).Message()
	ifs := inner.Descriptor().Fields()
	inner.Set(ifs.ByName("note"), protoreflect.ValueOfString(note))
	inner.Set(ifs.ByName("token"), protoreflect.ValueOfString(token))
	return m
}

func newRes(id, secret string) *dynamicpb.Message {
	m := dynamicpb.NewMessage(resDesc)
	m.Set(resDesc.Fields().ByName("id"), protoreflect.ValueOfString(id))
	m.Set(resDesc.Fields().ByName("secret"), protoreflect.ValueOfString(secret))
	return m
}

func str(m proto.Message, path ...string) string {
	r := m.ProtoReflect()
	for i, name := range path {
		fd := r.Descriptor().Fields().ByName(protoreflect.Name(name))
		if i == len(path)-1 {
			return r.Get(fd).String()
		}
		r = r.Get(fd).Message()
	}
	return ""
}

func mustMarshal(t testing.TB, m proto.Message) []byte {
	t.Helper()
	b, err := proto.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// mustRecord is m as a recorder writes it into an event: redacted at the
// source (sysevents' record), its sensitive fields left out.
func mustRecord(t testing.TB, m proto.Message) []byte {
	t.Helper()
	b, _, err := redact.Default.Append(nil, m, 0)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// unary is a written unary event of Create: its bodies as the recorder
// writes them, from messages whose sensitive fields are all set.
func unary(t testing.TB, n byte) *syseventspb.SystemEvent {
	return &syseventspb.SystemEvent{
		TypeId:   sysevents.TypeID(createMethod),
		Kind:     syseventspb.Kind_KIND_UNARY,
		Request:  mustRecord(t, newReq("t", "hunter2", "n", "tok")),
		Response: mustRecord(t, newRes("id-1", "s3cret")),
		TraceId:  []byte{n, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16},
		SpanId:   []byte{n, 1, 1, 1, 1, 1, 1, 1},
		Origin:   sysevents.OriginStorage,
	}
}

// fakeBus is a SubscriberFactory whose deliveries the test makes, retried
// like a broker's (up to three attempts, none after a Permanent error).
type fakeBus struct {
	mu         sync.Mutex
	h          eventbus.HandlerFunc
	subscribed chan struct{}
	drained    chan struct{}
}

func newFakeBus() *fakeBus {
	return &fakeBus{subscribed: make(chan struct{}), drained: make(chan struct{})}
}

func (f *fakeBus) Subscriber(_ context.Context, channel string) (eventbus.Subscriber, error) {
	if channel != sysevents.Channel {
		return nil, errors.New("wrong channel " + channel)
	}
	return f, nil
}

func (f *fakeBus) Subscribe(_ context.Context, _ string, h eventbus.HandlerFunc) error {
	f.mu.Lock()
	f.h = h
	f.mu.Unlock()
	close(f.subscribed)
	return nil
}

func (f *fakeBus) Drain(context.Context) error { close(f.drained); return nil }

func (f *fakeBus) deliver(t testing.TB, b *syseventspb.SystemEvents) (attempts int, err error) {
	t.Helper()
	return f.deliverBytes(mustMarshal(t, b))
}

func (f *fakeBus) deliverBytes(env []byte) (attempts int, err error) {
	<-f.subscribed
	f.mu.Lock()
	h := f.h
	f.mu.Unlock()
	for attempts = 1; attempts <= 3; attempts++ {
		err = h(context.Background(), "sysevents.app", env)
		if err == nil || eventbus.IsPermanent(err) {
			return attempts, err
		}
	}
	return attempts - 1, err
}

// run starts Run on a fakeBus; stop ends it and returns its error.
func run(t *testing.T, consumers ...Registered) (bus *fakeBus, stop func() error) {
	t.Helper()
	setup(t)
	bus = newFakeBus()
	ctx, cancel := context.WithCancel(context.Background())
	errc := make(chan error, 1)
	go func() {
		errc <- Run(ctx, Options{Factory: bus, Consumers: consumers, Files: testFiles, Types: new(protoregistry.Types)})
	}()
	stopped := false
	stop = func() error {
		if stopped {
			return nil
		}
		stopped = true
		cancel()
		select {
		case err := <-errc:
			return err
		case <-time.After(10 * time.Second):
			t.Fatal("Run did not return")
			return nil
		}
	}
	t.Cleanup(func() { _ = stop() })
	return bus, stop
}

// keep is a consumer that keeps every batch.
type keep struct {
	mu      sync.Mutex
	batches []*Batch
	fail    int // fail this many calls first
	log     *[]string
	name    string
}

func (k *keep) Consume(_ context.Context, b *Batch) error {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.log != nil {
		*k.log = append(*k.log, k.name)
	}
	if k.fail > 0 {
		k.fail--
		return errors.New("not now")
	}
	k.batches = append(k.batches, b)
	return nil
}

func (k *keep) all() []*Batch {
	k.mu.Lock()
	defer k.mu.Unlock()
	return append([]*Batch(nil), k.batches...)
}

// counter is the subscriber's counter name for consumer, read from the
// process registry the instruments record into.
func counter(t *testing.T, name, consumer string) int64 {
	t.Helper()
	var n int64
	for _, s := range metrics.Default.Snapshot().GetSeries() {
		if s.GetName() == name && s.GetAttributes()["consumer"] == consumer {
			n += s.GetIntValue()
		}
	}
	return n
}

func TestDecode_ByTypeIDAndRedacted(t *testing.T) {
	k := &keep{}
	bus, stop := run(t, Registered{Name: "decode", Consumer: k})
	ev := unary(t, 1)
	if _, err := bus.deliver(t, &syseventspb.SystemEvents{Service: "app-storage", Instance: "i1", Dropped: 7, Events: []*syseventspb.SystemEvent{ev}}); err != nil {
		t.Fatal(err)
	}
	if err := stop(); err != nil {
		t.Fatal(err)
	}
	bs := k.all()
	if len(bs) != 1 || bs[0].Service != "app-storage" || bs[0].Instance != "i1" || bs[0].Dropped != 7 || len(bs[0].Events) != 1 {
		t.Fatalf("batch: %+v", bs)
	}
	e := bs[0].Events[0]
	if e.Method() != createMethod || e.Raw().GetOrigin() != sysevents.OriginStorage {
		t.Fatalf("event: %+v", e)
	}
	if e.Raw().GetRequest() != nil || e.Raw().GetResponse() != nil {
		t.Fatal("Raw still carries the bodies")
	}
	if e.TraceID() != [16]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16} {
		t.Fatalf("trace id %x", e.TraceID())
	}
	if str(e.Request(), "title") != "t" || str(e.Request(), "inner", "note") != "n" || str(e.Response(), "id") != "id-1" {
		t.Fatalf("decoded: %v / %v", e.Request(), e.Response())
	}
	// A sensitive field, top-level or nested, is gone.
	if str(e.Request(), "password") != "" || str(e.Request(), "inner", "token") != "" || str(e.Response(), "secret") != "" {
		t.Fatalf("a sensitive field reached the consumer: %v / %v", e.Request(), e.Response())
	}
}

func TestUnknownTypeID_RefusedAndStream_StillDelivered(t *testing.T) {
	k := &keep{}
	bus, _ := run(t, Registered{Name: "unknown", Consumer: k})
	unknown := unary(t, 2)
	unknown.TypeId = sysevents.TypeID("/other.Svc/Gone")
	refused := &syseventspb.SystemEvent{Origin: sysevents.OriginREST, Edge: &syseventspb.Edge{Refused: true, HttpStatus: 401}}
	stream := &syseventspb.SystemEvent{TypeId: sysevents.TypeID(watchMethod), Kind: syseventspb.Kind_KIND_STREAM, MessagesOut: 3}
	failed := unary(t, 3)
	failed.Code, failed.Response = uint32(codes.NotFound), nil
	if _, err := bus.deliver(t, &syseventspb.SystemEvents{Events: []*syseventspb.SystemEvent{unknown, refused, stream, failed}}); err != nil {
		t.Fatal(err)
	}
	evs := k.all()[0].Events
	if len(evs) != 4 {
		t.Fatalf("events: %d", len(evs))
	}
	if e := evs[0]; e.Method() != "" || e.Request() != nil || e.Response() != nil || e.Raw().GetRequest() != nil {
		t.Fatalf("unknown: %+v", e)
	}
	if e := evs[1]; e.Method() != "" || !e.Raw().GetEdge().GetRefused() {
		t.Fatalf("refused: %+v", e)
	}
	if e := evs[2]; e.Method() != watchMethod || e.Request() != nil || e.Response() != nil || e.Raw().GetMessagesOut() != 3 {
		t.Fatalf("stream: %+v", e)
	}
	if e := evs[3]; e.Method() != createMethod || e.Request() == nil || e.Response() != nil {
		t.Fatalf("failed call: %+v", e)
	}
}

func TestFanOut_OnceInRegistrationOrder(t *testing.T) {
	var order []string
	a, b, c := &keep{name: "a", log: &order}, &keep{name: "b", log: &order}, &keep{name: "c", log: &order}
	d := &keep{}
	consumed0 := counter(t, "w17.sysevents.consumed", "fan-b")
	bus, stop := run(t,
		Registered{Name: "fan-a", Consumer: a},
		Registered{Name: "fan-d", Strategy: Drop, Consumer: d},
		Registered{Name: "fan-b", Consumer: b},
		Registered{Name: "fan-c", Consumer: c},
	)
	for i := range 3 {
		if _, err := bus.deliver(t, &syseventspb.SystemEvents{Events: []*syseventspb.SystemEvent{unary(t, byte(i))}}); err != nil {
			t.Fatal(err)
		}
	}
	if err := stop(); err != nil {
		t.Fatal(err)
	}
	want := []string{"a", "b", "c", "a", "b", "c", "a", "b", "c"}
	if len(order) != len(want) {
		t.Fatalf("order %v", order)
	}
	for i := range want {
		if order[i] != want[i] {
			t.Fatalf("order %v, want %v", order, want)
		}
	}
	// Decoded once: every consumer holds the very same batch.
	for i := range 3 {
		if a.all()[i] != b.all()[i] || b.all()[i] != c.all()[i] || c.all()[i] != d.all()[i] {
			t.Fatalf("batch %d decoded more than once", i)
		}
	}
	if n := counter(t, "w17.sysevents.consumed", "fan-b") - consumed0; n != 3 {
		t.Fatalf("consumed{fan-b} = %d", n)
	}
}

// A Slow consumer's error fails the delivery: it is redelivered, and a
// consumer that succeeded the first time sees the batch again.
func TestSlowError_Redelivered(t *testing.T) {
	ok := &keep{}
	flaky := &keep{fail: 1}
	after := &keep{}
	bus, _ := run(t,
		Registered{Name: "redeliver-ok", Consumer: ok},
		Registered{Name: "redeliver-flaky", Consumer: flaky},
		Registered{Name: "redeliver-after", Consumer: after},
	)
	attempts, err := bus.deliver(t, &syseventspb.SystemEvents{Events: []*syseventspb.SystemEvent{unary(t, 1)}})
	if err != nil || attempts != 2 {
		t.Fatalf("attempts %d, err %v", attempts, err)
	}
	if len(ok.all()) != 2 || len(flaky.all()) != 1 || len(after.all()) != 2 {
		t.Fatalf("ok %d, flaky %d, after %d", len(ok.all()), len(flaky.all()), len(after.all()))
	}

	// A delivery that is not a batch is permanent: no retry decodes it.
	attempts, err = bus.deliverBytes([]byte{0xff, 0xff, 0xff})
	if attempts != 1 || !eventbus.IsPermanent(err) {
		t.Fatalf("garbage: attempts %d, err %v", attempts, err)
	}
}

// A Drop consumer whose buffer is full loses the batch, counted, while
// the others get everything and nobody waits for it.
func TestDrop_FullDropsAndCountsOthersGetEverything(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	var once sync.Once
	slow := &keep{}
	var mu sync.Mutex
	var got int
	drop := ConsumerFunc(func(context.Context, *Batch) error {
		once.Do(func() { close(entered) })
		<-release
		mu.Lock()
		got++
		mu.Unlock()
		return nil
	})
	dropped0 := counter(t, "w17.sysevents.consumer_dropped", "dropper")
	consumed0 := counter(t, "w17.sysevents.consumed", "dropper")
	bus, stop := run(t,
		Registered{Name: "dropper", Strategy: Drop, DropBuffer: 1, Consumer: drop},
		Registered{Name: "dropper-peer", Consumer: slow},
	)
	t.Cleanup(unblock) // after run: cleanups run last-in first-out, so before Run's stop
	two := func(n byte) *syseventspb.SystemEvents {
		return &syseventspb.SystemEvents{Events: []*syseventspb.SystemEvent{unary(t, n), unary(t, n)}}
	}
	if _, err := bus.deliver(t, two(0)); err != nil {
		t.Fatal(err)
	}
	<-entered // the drop consumer holds batch 0; its buffer is empty
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 1; i <= 4; i++ { // 1 fills the buffer, 2–4 are dropped
			if _, err := bus.deliver(t, two(byte(i))); err != nil {
				t.Error(err)
			}
		}
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the deliveries waited for the Drop consumer")
	}
	if len(slow.all()) != 5 {
		t.Fatalf("the slow consumer got %d batches", len(slow.all()))
	}
	if n := counter(t, "w17.sysevents.consumer_dropped", "dropper") - dropped0; n != 6 {
		t.Fatalf("consumer_dropped{dropper} = %d events, want 6", n)
	}
	unblock()
	// Run's drain lets the Drop consumer empty its buffer.
	if err := stop(); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if got != 2 {
		t.Fatalf("the drop consumer consumed %d batches, want 2", got)
	}
	if n := counter(t, "w17.sysevents.consumed", "dropper") - consumed0; n != 4 {
		t.Fatalf("consumed{dropper} = %d", n)
	}
}

func TestRun_RefusesABadConfiguration(t *testing.T) {
	setup(t)
	k := &keep{}
	for name, opts := range map[string]Options{
		"no factory":  {Consumers: []Registered{{Name: "x", Consumer: k}}},
		"no name":     {Factory: newFakeBus(), Consumers: []Registered{{Consumer: k}}},
		"no consumer": {Factory: newFakeBus(), Consumers: []Registered{{Name: "x"}}},
		"duplicate":   {Factory: newFakeBus(), Consumers: []Registered{{Name: "x", Consumer: k}, {Name: "x", Consumer: k}}},
	} {
		if err := Run(context.Background(), opts); err == nil {
			t.Errorf("%s: no error", name)
		}
	}
}

func TestMethodTable(t *testing.T) {
	setup(t)
	m := methodTable(testFiles)
	if len(m) != 2 || m[sysevents.TypeID(createMethod)].desc.Name() != "Create" || m[sysevents.TypeID(watchMethod)].desc.Name() != "Watch" || m[sysevents.TypeID(createMethod)].name != createMethod {
		t.Fatalf("table: %v", m)
	}
}

// Weight reads SystemEvent.weight with an absent weight as one call, and
// the accessors hand back what the event was built from.
func TestEvent_WeightAndAccessors(t *testing.T) {
	for w, want := range map[uint32]uint64{0: 1, 1: 1, 10: 10} {
		if got := NewEvent(&syseventspb.SystemEvent{Weight: w}, "", nil, nil).Weight(); got != want {
			t.Errorf("weight %d read as %d, want %d", w, got, want)
		}
	}
	raw := &syseventspb.SystemEvent{Origin: "storage", Chain: []string{"rest"}, TraceId: []byte{1}}
	e := NewEvent(raw, "/a.S/M", nil, nil)
	if e.Raw() != raw || e.Method() != "/a.S/M" || e.Origin() != "storage" || len(e.Chain()) != 1 || e.TraceID()[0] != 1 || e.Request() != nil || e.Response() != nil {
		t.Fatalf("accessors: %v %q %q %v", e.Raw(), e.Method(), e.Origin(), e.Chain())
	}
}
