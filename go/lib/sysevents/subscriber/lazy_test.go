package subscriber

import (
	"context"
	"fmt"
	"reflect"
	"sync"
	"testing"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoregistry"

	"github.com/wandering-compiler/sdk/go/lib/eventbus"
	"github.com/wandering-compiler/sdk/go/lib/sysevents"
	syseventspb "github.com/wandering-compiler/sdk/go/pb/w17/sysevents"
)

// skips are every combination of omitted parts a runner can have.
var skips = []Parts{0, Metadata, Bodies, Metadata | Bodies}

// testRunner is a runner whose consumers omit skip.
func testRunner(t testing.TB, skip Parts) *runner {
	t.Helper()
	setup(t)
	s, err := newRunner(Options{
		Consumers: []Registered{{Name: "c", Consumer: ConsumerFunc(func(context.Context, *Batch) error { return nil }), Omits: skip}},
		Files:     testFiles, Types: new(protoregistry.Types),
	})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// field appends one length-delimited field.
func field(b []byte, num protowire.Number, v []byte) []byte {
	b = protowire.AppendTag(b, num, protowire.BytesType)
	return protowire.AppendBytes(b, v)
}

func varintField(b []byte, num protowire.Number, v uint64) []byte {
	b = protowire.AppendTag(b, num, protowire.VarintType)
	return protowire.AppendVarint(b, v)
}

// envelopeOf is a SystemEvents of the encoded events.
func envelopeOf(service string, events ...[]byte) []byte {
	b := field(nil, fieldService, []byte(service))
	for _, ev := range events {
		b = field(b, fieldEvents, ev)
	}
	return b
}

// corpus is valid envelopes of every shape the subscriber decodes, and
// hand-made ones on the edges of the wire format, valid or not.
func corpus(t testing.TB) [][]byte {
	setup(t)
	edge := unary(t, 4)
	edge.Origin, edge.Chain = sysevents.OriginREST, nil
	edge.Edge = &syseventspb.Edge{Route: "/notes", HttpStatus: 201, Client: &syseventspb.Client{Ip: "1.2.3.4", Utm: map[string]string{"source": "x"}}, Purposes: []syseventspb.Purpose{1, 2}}
	edge.Metadata = map[string]string{"x-w17-user": "u1", "w17-language": "cs"}
	edge.Weight = 7
	inner := unary(t, 5)
	inner.Chain = []string{sysevents.OriginREST, "custom-origin"}
	inner.Origin = "custom-origin"
	failed := unary(t, 6)
	failed.Code = 5
	unknown := unary(t, 7)
	unknown.TypeId = sysevents.TypeID("/gone.S/M")
	stream := &syseventspb.SystemEvent{TypeId: sysevents.TypeID(watchMethod), Kind: syseventspb.Kind_KIND_STREAM, MessagesOut: 3, Request: []byte{1, 2}}
	refused := &syseventspb.SystemEvent{Origin: sysevents.OriginREST, Edge: &syseventspb.Edge{Refused: true, HttpStatus: 401}}
	metricsEv := &syseventspb.SystemEvent{Kind: syseventspb.Kind_KIND_METRICS, Metrics: &syseventspb.MetricsSnapshot{
		StartUnixNano: 1, TimeUnixNano: 2,
		Series: []*syseventspb.MetricSeries{
			{Name: "a", Kind: syseventspb.MetricKind_METRIC_KIND_HISTOGRAM, Attributes: map[string]string{"k": "v"}, Value: &syseventspb.MetricSeries_Histogram{Histogram: &syseventspb.HistogramData{Bounds: []float64{1, 2}, BucketCounts: []uint64{3, 4, 5}, Sum: 9, Count: 12}}},
			{Name: "b", Value: &syseventspb.MetricSeries_IntValue{IntValue: 3}},
		},
	}}
	outbound := &syseventspb.SystemEvent{Kind: syseventspb.Kind_KIND_CLIENT, Outbound: &syseventspb.Outbound{Peer: "p", Notes: []*syseventspb.Note{{Name: "n", Attrs: map[string]string{"a": "b"}}}}}
	omittedBoth := unary(t, 10)
	omittedBoth.Request, omittedBoth.Response, omittedBoth.Omitted = nil, nil, sysevents.OmittedRequest|sysevents.OmittedResponse
	omittedResp := unary(t, 11)
	omittedResp.Response, omittedResp.Omitted, omittedResp.Truncated = nil, sysevents.OmittedResponse, []string{"request.title"}
	notRedactable := unary(t, 8)
	notRedactable.Request = []byte{0xff} // does not decode as CreateReq
	full := mustMarshal(t, &syseventspb.SystemEvents{
		Service: "app", Instance: "i1", Dropped: 3, Environment: "prod", ServiceVersion: "v1",
		Events: []*syseventspb.SystemEvent{edge, inner, failed, unknown, stream, refused, metricsEv, outbound, notRedactable, omittedBoth, omittedResp, {}},
	})
	plain := mustMarshal(t, unary(t, 9))

	// Hand-made events.
	badUTF8 := []byte{0xff, 0xfe}
	ev := func(fields ...[]byte) []byte {
		var b []byte
		for _, f := range fields {
			b = append(b, f...)
		}
		return b
	}
	mapEntry := func(k, v []byte) []byte { return field(field(nil, 1, k), 2, v) }
	out := [][]byte{
		nil,
		full,
		envelopeOf("s"),
		envelopeOf("s", plain),
		envelopeOf("s", nil, nil),
		// Duplicates: the last wins, a repeated field appends, a message merges.
		envelopeOf("s", ev(plain, field(nil, fieldOrigin, []byte("business")), field(nil, fieldTraceID, []byte{9}), field(nil, fieldChain, []byte("rest")), field(nil, fieldChain, []byte("rpc")), field(nil, fieldEdge, nil), field(nil, fieldEdge, mustMarshal(t, &syseventspb.Edge{Route: "/x"})), varintField(nil, fieldWeight, 4), varintField(nil, fieldWeight, 1<<40|3), field(nil, fieldRequest, nil))),
		// A known field of the wrong wire type is an unknown field.
		envelopeOf("s", ev(plain, varintField(nil, fieldTypeID, 1), varintField(nil, fieldOrigin, 1), varintField(nil, fieldRequest, 1), protowire.AppendFixed32(protowire.AppendTag(nil, fieldEdge, protowire.Fixed32Type), 1), field(nil, fieldWeight, []byte{1}), field(nil, fieldCode, []byte{1}))),
		append(envelopeOf("s", plain), varintField(nil, fieldEvents, 1)...),
		// Unknown fields, a group among them.
		envelopeOf("s", ev(plain, varintField(nil, 99, 1), protowire.AppendTag(protowire.AppendTag(nil, 98, protowire.StartGroupType), 98, protowire.EndGroupType))),
		append(envelopeOf("s", plain), varintField(nil, 77, 5)...),
		// Strings that are not UTF-8, at every depth.
		envelopeOf("s", ev(plain, field(nil, fieldOrigin, badUTF8))),
		envelopeOf("s", ev(plain, field(nil, fieldChain, badUTF8))),
		envelopeOf("s", ev(plain, field(nil, fieldMetadata, mapEntry(badUTF8, []byte("v"))))),
		envelopeOf("s", ev(plain, field(nil, fieldMetadata, mapEntry([]byte("k"), badUTF8)))),
		envelopeOf("s", ev(plain, field(nil, fieldEdge, field(nil, 3, field(nil, 4, mapEntry([]byte("k"), badUTF8)))))),
		envelopeOf("s", ev(plain, field(nil, 17, field(nil, 3, field(nil, 1, badUTF8))))),
		field(envelopeOf("s", plain), fieldService, badUTF8),
		// A metadata entry with a field of the wrong wire type, or unknown.
		envelopeOf("s", ev(plain, field(nil, fieldMetadata, varintField(field(nil, 2, []byte("v")), 1, 3)))),
		envelopeOf("s", ev(plain, field(nil, fieldMetadata, varintField(nil, 9, 3)))),
		// Packed fields: whole, and not.
		envelopeOf("s", ev(plain, field(nil, fieldEdge, field(nil, 5, []byte{1, 2, 0x80})))),
		envelopeOf("s", ev(plain, field(nil, fieldEdge, field(nil, 5, []byte{1, 2})))),
		envelopeOf("s", ev(plain, field(nil, 17, field(nil, 3, field(nil, 8, field(nil, 1, []byte{0, 0, 0, 0, 0, 0, 0, 0, 1})))))),
		envelopeOf("s", ev(plain, field(nil, 17, field(nil, 3, field(nil, 8, field(nil, 2, []byte{0x80, 0x80})))))),
		// Framing: field number 0, past the maximum, reserved wire types, a
		// stray end group, a length past the end.
		envelopeOf("s", ev(plain, []byte{0x00, 0x01})),
		envelopeOf("s", ev(plain, protowire.AppendVarint(nil, uint64(protowire.MaxValidNumber+1)<<3))),
		envelopeOf("s", ev(plain, []byte{0x0e})),
		envelopeOf("s", ev(plain, []byte{0x0f})),
		envelopeOf("s", ev(plain, protowire.AppendTag(nil, 5, protowire.EndGroupType))),
		append(envelopeOf("s", plain), 0x1a, 0x7f),
		envelopeOf("s", ev(plain, []byte{0x12, 0x05, 1})),
	}
	return out
}

// mutations are env cut short at every length and with each byte changed.
func mutations(env []byte) [][]byte {
	var out [][]byte
	for i := range env {
		out = append(out, env[:i])
		for _, x := range []byte{0x00, 0xff, 0x80, env[i] ^ 0x07} {
			m := append([]byte(nil), env...)
			m[i] = x
			out = append(out, m)
		}
	}
	return out
}

// sameBatch fails t when the lazy decode of env answers otherwise than the
// eager one, error included.
func sameBatch(t testing.TB, s *runner, env []byte) {
	t.Helper()
	want, werr := s.decodeEager(env)
	got, gerr := s.decodeBatch(append([]byte(nil), env...))
	if (werr == nil) != (gerr == nil) || werr != nil && (werr.Error() != gerr.Error() || eventbus.IsPermanent(werr) != eventbus.IsPermanent(gerr)) {
		t.Fatalf("skip %d, envelope %x: error %v, want %v", s.skip, env, gerr, werr)
	}
	if werr != nil {
		return
	}
	if got.Service != want.Service || got.Instance != want.Instance || got.Dropped != want.Dropped || got.Environment != want.Environment || got.ServiceVersion != want.ServiceVersion || len(got.Events) != len(want.Events) {
		t.Fatalf("skip %d, envelope %x: batch %+v, want %+v", s.skip, env, got, want)
	}
	for i, w := range want.Events {
		if err := sameEvent(got.Events[i], w, s.skip&Bodies == 0); err != nil {
			t.Fatalf("skip %d, envelope %x: event %d: %v", s.skip, env, i, err)
		}
	}
}

func sameEvent(got, want *Event, lazy bool) error {
	switch {
	case (got.lazy != nil) != lazy:
		return fmt.Errorf("decoded lazily: %v, want %v", got.lazy != nil, lazy)
	case got.Method() != want.Method():
		return fmt.Errorf("method %q, want %q", got.Method(), want.Method())
	case got.Origin() != want.Origin():
		return fmt.Errorf("origin %q, want %q", got.Origin(), want.Origin())
	case !reflect.DeepEqual(got.Chain(), want.Chain()):
		return fmt.Errorf("chain %q, want %q", got.Chain(), want.Chain())
	case got.Weight() != want.Weight():
		return fmt.Errorf("weight %d, want %d", got.Weight(), want.Weight())
	case got.TraceID() != want.TraceID():
		return fmt.Errorf("trace id %x, want %x", got.TraceID(), want.TraceID())
	case !proto.Equal(got.Raw(), want.Raw()):
		return fmt.Errorf("raw %v, want %v", got.Raw(), want.Raw())
	case (got.Raw().GetMetadata() == nil) != (want.Raw().GetMetadata() == nil):
		return fmt.Errorf("metadata %v, want %v", got.Raw().GetMetadata(), want.Raw().GetMetadata())
	case got.Raw().GetRequest() != nil || got.Raw().GetResponse() != nil:
		return fmt.Errorf("raw carries the bodies")
	case (got.Request() == nil) != (want.Request() == nil) || got.Request() != nil && !proto.Equal(got.Request(), want.Request()):
		return fmt.Errorf("request %v, want %v", got.Request(), want.Request())
	case (got.Response() == nil) != (want.Response() == nil) || got.Response() != nil && !proto.Equal(got.Response(), want.Response()):
		return fmt.Errorf("response %v, want %v", got.Response(), want.Response())
	}
	return nil
}

// The lazy decode answers what the eager one does — the batch, every
// accessor, and the error of an envelope that does not decode — on the
// corpus and on every truncation and byte change of it.
func TestLazy_MatchesEager(t *testing.T) {
	var all [][]byte
	for _, env := range corpus(t) {
		all = append(all, env)
		all = append(all, mutations(env)...)
	}
	refused, accepted := 0, 0
	for _, skip := range skips {
		s := testRunner(t, skip)
		for _, env := range all {
			sameBatch(t, s, env)
			if _, err := s.decodeEager(env); err != nil {
				refused++
			} else {
				accepted++
			}
		}
	}
	if refused == 0 || accepted == 0 {
		t.Fatalf("the corpus does not exercise both verdicts: %d refused, %d accepted", refused, accepted)
	}
	t.Logf("%d envelopes × %d skips: %d refused, %d accepted", len(all), len(skips), refused, accepted)
}

// The validation agrees with proto.Unmarshal: the fallback to the eager
// decode is for a refusal's error, never for an envelope it accepts.
func TestLazy_ValidationAgreesWithUnmarshal(t *testing.T) {
	for _, env := range corpus(t) {
		for _, m := range append(mutations(env), env) {
			err := proto.Unmarshal(m, new(syseventspb.SystemEvents))
			if got := validMessage(systemEventsSpec(), m); got != (err == nil) {
				t.Fatalf("envelope %x: valid %v, proto.Unmarshal %v", m, got, err)
			}
		}
	}
}

func FuzzLazy_MatchesEager(f *testing.F) {
	for _, env := range corpus(f) {
		f.Add(env)
	}
	runners := make([]*runner, len(skips))
	for i, skip := range skips {
		runners[i] = testRunner(f, skip)
	}
	f.Fuzz(func(t *testing.T, env []byte) {
		err := proto.Unmarshal(env, new(syseventspb.SystemEvents))
		if got := validMessage(systemEventsSpec(), env); got != (err == nil) {
			t.Fatalf("valid %v, proto.Unmarshal %v", got, err)
		}
		for _, s := range runners {
			sameBatch(t, s, env)
		}
	})
}

// Every accessor may be called from several goroutines at once (a Drop
// consumer reads the batch a Slow one is reading): run under -race.
func TestLazy_ConcurrentAccessors(t *testing.T) {
	s := testRunner(t, 0)
	env := corpus(t)[1]
	b, err := s.decodeBatch(env)
	if err != nil {
		t.Fatal(err)
	}
	want, _ := s.decodeEager(env)
	var wg sync.WaitGroup
	errs := make(chan error, 16*len(b.Events))
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i, e := range b.Events {
				if err := sameEvent(e, want.Events[i], true); err != nil {
					errs <- err
				}
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	// And each call answers the very same value.
	e := b.Events[0]
	r1, q1, p1 := e.Raw(), e.Request(), e.Response()
	if r1 != e.Raw() || q1 != e.Request() || p1 != e.Response() {
		t.Fatal("an accessor decoded twice")
	}
}

// A batch does not alias the buffer the bus handed over: a transport may
// reuse it once the handler returned, while a Drop consumer still reads.
func TestLazy_OwnsItsBytes(t *testing.T) {
	env := corpus(t)[1]
	for _, skip := range skips {
		s := testRunner(t, skip)
		want, err := s.decodeEager(env)
		if err != nil {
			t.Fatal(err)
		}
		buf := append([]byte(nil), env...)
		got, err := s.decodeBatch(buf)
		if err != nil {
			t.Fatal(err)
		}
		for i := range buf {
			buf[i] = 0xff
		}
		for i, w := range want.Events {
			if err := sameEvent(got.Events[i], w, skip&Bodies == 0); err != nil {
				t.Fatalf("skip %d, event %d after the buffer was reused: %v", skip, i, err)
			}
		}
	}
}

// TestLazy_CopySharesDecodedParts: an Event copied by value before its
// first accessor call still answers what the original decoded, because
// the decoded parts live on the shared lazy state, not on the copy.
func TestLazy_CopySharesDecodedParts(t *testing.T) {
	s := testRunner(t, 0)
	env := corpus(t)[1]
	b, err := s.decodeBatch(env)
	if err != nil {
		t.Fatal(err)
	}
	want, _ := s.decodeEager(env)
	for i, e := range b.Events {
		cp := *e
		_, _, _ = e.Raw(), e.Request(), e.Response()
		if err := sameEvent(&cp, want.Events[i], true); err != nil {
			t.Fatalf("event %d, copy taken before the first call: %v", i, err)
		}
	}
}

// benchBatch is a batch as an edge service writes it: n calls, each with
// both bodies and the metadata.
func benchBatch(b *testing.B, n int) []byte {
	evs := make([]*syseventspb.SystemEvent, n)
	for i := range evs {
		ev := unary(b, byte(i))
		ev.Metadata = map[string]string{"x-w17-user": "u1", "x-w17-org": "o1", "w17-language": "cs"}
		ev.Chain = []string{sysevents.OriginREST}
		ev.StartUnixNano, ev.DurationNanos = int64(i), 1000
		evs[i] = ev
	}
	return mustMarshal(b, &syseventspb.SystemEvents{Service: "app-storage", Instance: "i1", Events: evs})
}

var sinkU uint64

// readHeader is a consumer of the header only: what it filters and counts
// by.
func readHeader(b *Batch) {
	for _, e := range b.Events {
		sinkU += uint64(len(e.Method())+len(e.Origin())+len(e.Chain())) + e.Weight() + uint64(e.TraceID()[0])
	}
}

// readRaw is a consumer of everything but the bodies (the telemetry one).
func readRaw(b *Batch) {
	readHeader(b)
	for _, e := range b.Events {
		r := e.Raw()
		sinkU += uint64(r.GetCode()) + uint64(r.GetStartUnixNano()) + uint64(r.GetDurationNanos()) + uint64(len(r.GetMetadata())) //nolint:gosec // G115: a benchmark sink.
	}
}

// readFull is a consumer of every part (the eventlog one).
func readFull(b *Batch) {
	readRaw(b)
	for _, e := range b.Events {
		if e.Request() != nil && e.Response() != nil {
			sinkU++
		}
	}
}

// BenchmarkDecode measures a batch of 64 calls decoded and read by one
// consumer: the eager decode (what the subscriber did before) and the lazy
// one, for a consumer of the header, of Raw and of every part.
func BenchmarkDecode(b *testing.B) {
	setup(b)
	env := benchBatch(b, 64)
	reads := []struct {
		name string
		read func(*Batch)
	}{{"header", readHeader}, {"raw", readRaw}, {"full", readFull}}
	for _, skip := range []Parts{0, Metadata, Metadata | Bodies} {
		s := testRunner(b, skip)
		for _, r := range reads {
			if skip != 0 && r.name == "full" {
				continue
			}
			for _, mode := range []string{"eager", "lazy"} {
				decode := s.decodeEager
				if mode == "lazy" {
					decode = s.decodeBatch
				}
				b.Run(fmt.Sprintf("omits=%d/%s/%s", skip, r.name, mode), func(b *testing.B) {
					b.ReportAllocs()
					b.SetBytes(int64(len(env)))
					for b.Loop() {
						batch, err := decode(env)
						if err != nil {
							b.Fatal(err)
						}
						r.read(batch)
					}
				})
			}
		}
	}
}
