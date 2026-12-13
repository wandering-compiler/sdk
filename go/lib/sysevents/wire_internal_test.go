package sysevents

import (
	"bytes"
	"encoding/binary"
	"math"
	"math/rand/v2"
	"strings"
	"testing"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	syseventspb "github.com/wandering-compiler/sdk/go/pb/w17/sysevents"
)

var deterministic = proto.MarshalOptions{Deterministic: true}

// checkWire asserts the hand encoding of ev is byte for byte the
// deterministic marshal, decodes back to ev, and that sizeEvent is its
// length.
func checkWire(t testing.TB, ev *syseventspb.SystemEvent) {
	t.Helper()
	want, werr := deterministic.Marshal(ev)
	got, gerr := marshalEvent(ev)
	if (werr != nil) != (gerr != nil) {
		t.Fatalf("hand encoder error %v, proto.Marshal error %v\nevent %v", gerr, werr, ev)
	}
	if werr != nil {
		return
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("hand encoding differs from the deterministic marshal\n got %x\nwant %x\nevent %v", got, want, ev)
	}
	if n := sizeEvent(ev); n != len(got) {
		t.Fatalf("sizeEvent %d, encoding is %d bytes", n, len(got))
	}
	if n := proto.Size(ev); n != len(got) {
		t.Fatalf("proto.Size %d, encoding is %d bytes", n, len(got))
	}
	var back syseventspb.SystemEvent
	if err := proto.Unmarshal(got, &back); err != nil {
		t.Fatalf("decoding the hand encoding: %v", err)
	}
	if !proto.Equal(&back, ev) {
		t.Fatalf("decoded %v\nwant    %v", &back, ev)
	}
}

// reachable is every message type an event reaches, with the field path
// from SystemEvent to it.
func reachable() map[protoreflect.FullName][]protoreflect.FieldDescriptor {
	root := (&syseventspb.SystemEvent{}).ProtoReflect().Descriptor()
	paths := map[protoreflect.FullName][]protoreflect.FieldDescriptor{root.FullName(): nil}
	queue := []protoreflect.MessageDescriptor{root}
	for len(queue) > 0 {
		md := queue[0]
		queue = queue[1:]
		fields := md.Fields()
		for i := 0; i < fields.Len(); i++ {
			fd := fields.Get(i)
			if fd.Message() == nil || fd.IsMap() {
				continue
			}
			sub := fd.Message()
			if _, seen := paths[sub.FullName()]; seen {
				continue
			}
			paths[sub.FullName()] = append(append([]protoreflect.FieldDescriptor(nil), paths[md.FullName()]...), fd)
			queue = append(queue, sub)
		}
	}
	return paths
}

// TestWire_ReachableMessages pins the message types the encoder writes: a
// new message type an event reaches needs its own encoder function.
func TestWire_ReachableMessages(t *testing.T) {
	want := []string{
		"w17.sysevents.SystemEvent", "w17.sysevents.Edge", "w17.sysevents.Client",
		"w17.sysevents.MetricsSnapshot", "w17.sysevents.MetricSeries", "w17.sysevents.HistogramData",
		"w17.sysevents.Outbound", "w17.sysevents.Note",
	}
	got := reachable()
	if len(got) != len(want) {
		t.Fatalf("an event reaches %d message types, the encoder writes %d: %v", len(got), len(want), got)
	}
	for _, n := range want {
		if _, ok := got[protoreflect.FullName(n)]; !ok {
			t.Fatalf("%s is no longer reached", n)
		}
	}
}

// TestWire_EveryField sets each field of every message an event reaches,
// alone, to each of several values: a field the encoder does not write
// (one added to the proto) makes the bytes differ.
func TestWire_EveryField(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 2))
	fields := 0
	for name, path := range reachable() {
		md := leafDescriptor(path)
		for i := 0; i < md.Fields().Len(); i++ {
			fd := md.Fields().Get(i)
			fields++
			for j := 0; j < 8; j++ {
				ev := &syseventspb.SystemEvent{}
				leaf := walk(ev.ProtoReflect(), path)
				setField(leaf, fd, r, 1)
				t.Run(string(name)+"."+string(fd.Name()), func(t *testing.T) { checkWire(t, ev) })
			}
		}
	}
	if fields < 59 {
		t.Fatalf("only %d fields covered", fields)
	}
}

func leafDescriptor(path []protoreflect.FieldDescriptor) protoreflect.MessageDescriptor {
	if len(path) == 0 {
		return (&syseventspb.SystemEvent{}).ProtoReflect().Descriptor()
	}
	return path[len(path)-1].Message()
}

// walk sets the message fields of path on m and returns the last one.
func walk(m protoreflect.Message, path []protoreflect.FieldDescriptor) protoreflect.Message {
	for _, fd := range path {
		if fd.IsList() {
			l := m.Mutable(fd).List()
			v := l.NewElement()
			l.Append(v)
			m = v.Message()
		} else {
			m = m.Mutable(fd).Message()
		}
	}
	return m
}

var stringPool = []string{
	"", "a", "rest", "x-w17-user", "/api/v1/notes/{id}", "žluťoučký kůň", "日本語",
	"emoji 🙂", "\x00nul", strings.Repeat("long", 100), "Mozilla/5.0 (X11; Linux x86_64)",
}

func randString(r *rand.Rand) string {
	if r.IntN(4) == 0 {
		b := make([]rune, r.IntN(20))
		for i := range b {
			b[i] = rune(r.IntN(0x10000))
			if b[i] >= 0xd800 && b[i] < 0xe000 { // surrogates are not UTF-8
				b[i] = 'x'
			}
		}
		return string(b)
	}
	return stringPool[r.IntN(len(stringPool))]
}

func randScalar(fd protoreflect.FieldDescriptor, r *rand.Rand) protoreflect.Value {
	edgeInt := []int64{0, 1, -1, 127, 128, math.MaxInt64, math.MinInt64, math.MaxInt32, math.MinInt32}
	switch fd.Kind() {
	case protoreflect.BoolKind:
		return protoreflect.ValueOfBool(r.IntN(2) == 0)
	case protoreflect.EnumKind:
		vals := fd.Enum().Values()
		switch r.IntN(5) {
		case 0:
			return protoreflect.ValueOfEnum(-1) // open enum: an undeclared, negative value
		case 1:
			return protoreflect.ValueOfEnum(1000)
		}
		return protoreflect.ValueOfEnum(vals.Get(r.IntN(vals.Len())).Number())
	case protoreflect.Int64Kind:
		if r.IntN(2) == 0 {
			return protoreflect.ValueOfInt64(edgeInt[r.IntN(len(edgeInt))])
		}
		return protoreflect.ValueOfInt64(r.Int64() - r.Int64())
	case protoreflect.Uint32Kind:
		if r.IntN(2) == 0 {
			return protoreflect.ValueOfUint32([]uint32{0, 1, 127, 128, math.MaxUint32}[r.IntN(5)])
		}
		return protoreflect.ValueOfUint32(r.Uint32())
	case protoreflect.Uint64Kind, protoreflect.Fixed64Kind:
		if r.IntN(2) == 0 {
			return protoreflect.ValueOfUint64([]uint64{0, 1, 127, 128, math.MaxUint64}[r.IntN(5)])
		}
		return protoreflect.ValueOfUint64(r.Uint64())
	case protoreflect.DoubleKind:
		return protoreflect.ValueOfFloat64([]float64{
			0, math.Copysign(0, -1), 1.5, -2.25, math.Inf(1), math.Inf(-1), math.MaxFloat64, math.SmallestNonzeroFloat64, r.NormFloat64(),
		}[r.IntN(9)])
	case protoreflect.StringKind:
		return protoreflect.ValueOfString(randString(r))
	case protoreflect.BytesKind:
		b := make([]byte, []int{0, 1, 8, 16, 300}[r.IntN(5)])
		for i := range b {
			b[i] = byte(r.IntN(256))
		}
		return protoreflect.ValueOfBytes(b)
	}
	panic("sysevents test: no generator for " + fd.Kind().String())
}

// setField gives fd a value on m: a list one to four elements, a map up to
// thirty entries, a message filled to depth.
func setField(m protoreflect.Message, fd protoreflect.FieldDescriptor, r *rand.Rand, depth int) {
	switch {
	case fd.IsMap():
		mp := m.Mutable(fd).Map()
		for n := 1 + r.IntN([]int{1, 3, 30}[r.IntN(3)]); n > 0; n-- {
			mp.Set(randScalar(fd.MapKey(), r).MapKey(), randScalar(fd.MapValue(), r))
		}
	case fd.IsList():
		l := m.Mutable(fd).List()
		for n := 1 + r.IntN(4); n > 0; n-- {
			if fd.Message() != nil {
				v := l.NewElement()
				fill(v.Message(), r, depth+1)
				l.Append(v)
			} else {
				l.Append(randScalar(fd, r))
			}
		}
	case fd.Message() != nil:
		fill(m.Mutable(fd).Message(), r, depth+1)
	default:
		m.Set(fd, randScalar(fd, r))
	}
}

// fill sets a random subset of m's fields, sometimes adds unknown fields;
// past depth 4 it leaves sub-messages empty.
func fill(m protoreflect.Message, r *rand.Rand, depth int) {
	if depth > 4 {
		return
	}
	fields := m.Descriptor().Fields()
	all := r.IntN(3) == 0
	for i := 0; i < fields.Len(); i++ {
		fd := fields.Get(i)
		if all || r.IntN(2) == 0 {
			setField(m, fd, r, depth)
		}
	}
	if r.IntN(5) == 0 {
		var u []byte
		u = protowire.AppendTag(u, 1000+protowire.Number(r.IntN(100)), protowire.VarintType)
		u = protowire.AppendVarint(u, r.Uint64())
		u = protowire.AppendTag(u, 2000, protowire.BytesType)
		u = protowire.AppendString(u, "unknown")
		m.SetUnknown(u)
	}
}

func randomEvent(r *rand.Rand) *syseventspb.SystemEvent {
	ev := &syseventspb.SystemEvent{}
	fill(ev.ProtoReflect(), r, 0)
	return ev
}

func TestWire_Random(t *testing.T) {
	r := rand.New(rand.NewPCG(3, 4))
	for i := 0; i < 5000; i++ {
		checkWire(t, randomEvent(r))
	}
}

func TestWire_EdgeCases(t *testing.T) {
	yes, no := true, false
	bigMD := map[string]string{}
	for i := 0; i < 500; i++ {
		bigMD[strings.Repeat("k", i%7)+string(rune('a'+i%26))+strings.Repeat("v", i)] = strings.Repeat("é", i)
	}
	for name, ev := range map[string]*syseventspb.SystemEvent{
		"empty":            {},
		"realistic edge":   realisticEdgeEvent(),
		"realistic inner":  realisticInnerEvent(),
		"empty map entry":  {Metadata: map[string]string{"": ""}},
		"large metadata":   {Metadata: bigMD},
		"empty chain item": {Chain: []string{"", "rest", ""}},
		"consent false":    {Edge: &syseventspb.Edge{MarketingConsent: &no}},
		"consent true":     {Edge: &syseventspb.Edge{MarketingConsent: &yes, Refused: true}},
		"empty sub-msgs":   {Edge: &syseventspb.Edge{Client: &syseventspb.Client{}}, Metrics: &syseventspb.MetricsSnapshot{}, Outbound: &syseventspb.Outbound{}},
		"oneof zero int": {Metrics: &syseventspb.MetricsSnapshot{Series: []*syseventspb.MetricSeries{
			{Value: &syseventspb.MetricSeries_IntValue{}},
			{Value: &syseventspb.MetricSeries_DoubleValue{}},
			{Value: &syseventspb.MetricSeries_DoubleValue{DoubleValue: math.Copysign(0, -1)}},
			{Value: &syseventspb.MetricSeries_Histogram{Histogram: &syseventspb.HistogramData{}}},
			{Value: &syseventspb.MetricSeries_Histogram{Histogram: &syseventspb.HistogramData{Sum: math.Copysign(0, -1), Bounds: []float64{0}, BucketCounts: []uint64{0, 0}}}},
		}}},
		"negative enum":   {Kind: -5, Edge: &syseventspb.Edge{Purposes: []syseventspb.Purpose{0, -1, 2, 1 << 20}}},
		"max ints":        {TypeId: math.MaxUint64, StartUnixNano: math.MinInt64, DurationNanos: -1, Code: math.MaxUint32, Weight: math.MaxUint32},
		"metrics + notes": metricsAndNotesEvent(),
	} {
		t.Run(name, func(t *testing.T) { checkWire(t, ev) })
	}
}

// A string that is not UTF-8 is refused like proto.Marshal refuses it,
// wherever it is.
func TestWire_InvalidUTF8(t *testing.T) {
	bad := "\xff\xfe"
	for name, ev := range map[string]*syseventspb.SystemEvent{
		"error":        {Error: bad},
		"metadata key": {Metadata: map[string]string{bad: "v"}},
		"metadata val": {Metadata: map[string]string{"k": bad}},
		"chain":        {Chain: []string{bad}},
		"utm":          {Edge: &syseventspb.Edge{Client: &syseventspb.Client{Utm: map[string]string{"utm_source": bad}}}},
		"note attr":    {Outbound: &syseventspb.Outbound{Notes: []*syseventspb.Note{{Attrs: map[string]string{"a": bad}}}}},
		"series name":  {Metrics: &syseventspb.MetricsSnapshot{Series: []*syseventspb.MetricSeries{{Name: bad}}}},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := proto.Marshal(ev); err == nil {
				t.Fatal("proto.Marshal took it")
			}
			if _, err := marshalEvent(ev); err == nil {
				t.Fatal("the hand encoder took it")
			}
		})
	}
	// The encoder is reused: one refused event does not taint the next.
	var e eventEncoder
	if _, err := e.appendEvent(nil, &syseventspb.SystemEvent{Error: bad}); err == nil {
		t.Fatal("took a bad event")
	}
	if _, err := e.appendEvent(nil, &syseventspb.SystemEvent{Error: "ok"}); err != nil {
		t.Fatalf("a good event after a bad one: %v", err)
	}
}

// One encoder appending many events into one buffer gives each event's
// own encoding.
func TestWire_AppendReuse(t *testing.T) {
	r := rand.New(rand.NewPCG(5, 6))
	var e eventEncoder
	var arena []byte
	for i := 0; i < 200; i++ {
		ev := randomEvent(r)
		start := len(arena)
		var err error
		if arena, err = e.appendEvent(arena, ev); err != nil {
			t.Fatal(err)
		}
		want, _ := deterministic.Marshal(ev)
		if !bytes.Equal(arena[start:], want) {
			t.Fatalf("event %d differs", i)
		}
		if i%17 == 0 {
			arena = arena[:0]
		}
	}
}

func FuzzWire(f *testing.F) {
	for _, ev := range []*syseventspb.SystemEvent{{}, realisticEdgeEvent(), realisticInnerEvent(), metricsAndNotesEvent()} {
		b, _ := deterministic.Marshal(ev)
		f.Add(b)
	}
	f.Add([]byte{0xff, 0x01, 0x02})
	f.Fuzz(func(t *testing.T, data []byte) {
		// The bytes as an encoded event (any unknown fields included) …
		var ev syseventspb.SystemEvent
		if proto.Unmarshal(data, &ev) == nil {
			checkWire(t, &ev)
		}
		// … and as the seed of a random one.
		var seed [16]byte
		copy(seed[:], data)
		r := rand.New(rand.NewPCG(binary.LittleEndian.Uint64(seed[:8]), binary.LittleEndian.Uint64(seed[8:])))
		checkWire(t, randomEvent(r))
	})
}

// realisticEdgeEvent is a REST GET as the gateway records it: the shape
// the allocation profile measured (a dozen metadata keys, an edge with its
// client, a few hundred bytes of response).
func realisticEdgeEvent() *syseventspb.SystemEvent {
	return &syseventspb.SystemEvent{
		TypeId:        0x9f3c2a4b5d6e7f80,
		Request:       []byte("\n$0b8e5c1e-6a5e-4b7e-9d0a-3f1c2b4a5d6e"),
		Response:      bytes.Repeat([]byte("note-body "), 40),
		StartUnixNano: 1765584000123456789,
		DurationNanos: 1834567,
		TraceId:       bytes.Repeat([]byte{0xab}, 16),
		SpanId:        bytes.Repeat([]byte{0xcd}, 8),
		ParentSpanId:  bytes.Repeat([]byte{0xef}, 8),
		Metadata: map[string]string{
			"x-w17-user":         "6f1e2d3c-4b5a-4968-8776-655443322110",
			"x-w17-org":          "1a2b3c4d-5e6f-4071-8293-a4b5c6d7e8f9",
			"x-w17-scope-org_id": "1a2b3c4d-5e6f-4071-8293-a4b5c6d7e8f9",
			"x-w17-roles":        "member,editor",
			"x-w17-audience":     "app",
			"x-w17-session":      "s_7Hq2kLmN9pR4tV6x",
			"x-w17-locale":       "cs-CZ",
			"x-request-id":       "01JF3W7K9Q2M4N6P8R0S2T4V6X",
			"traceparent":        "00-abababababababababababababababab-cdcdcdcdcdcdcdcd-01",
			"user-agent":         "grpc-go/1.78.0",
			"x-w17-label-tier":   "pro",
			"x-forwarded-for":    "203.0.113.7",
		},
		Kind:   syseventspb.Kind_KIND_UNARY,
		Origin: "rest",
		Edge: &syseventspb.Edge{
			Route:      "/api/v1/notes/{id}",
			HttpStatus: 200,
			Client: &syseventspb.Client{
				Ip:        "203.0.113.7",
				UserAgent: "Mozilla/5.0 (Macintosh; Intel Mac OS X 14_5) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.5 Safari/605.1.15",
				Referrer:  "https://app.example.com/notes",
			},
			Purposes:   []syseventspb.Purpose{syseventspb.Purpose_PURPOSE_AUDIT},
			RequestId:  "01JF3W7K9Q2M4N6P8R0S2T4V6X",
			HttpMethod: "GET",
		},
	}
}

// realisticInnerEvent is the storage call that GET made.
func realisticInnerEvent() *syseventspb.SystemEvent {
	ev := realisticEdgeEvent()
	ev.TypeId = 0x1234
	ev.Origin = "storage"
	ev.Edge = nil
	ev.Chain = []string{"rest"}
	ev.Metadata["w17-origins"] = "rest"
	return ev
}

func metricsAndNotesEvent() *syseventspb.SystemEvent {
	return &syseventspb.SystemEvent{
		Kind: syseventspb.Kind_KIND_METRICS,
		Metrics: &syseventspb.MetricsSnapshot{StartUnixNano: 1, TimeUnixNano: 2, Series: []*syseventspb.MetricSeries{
			{Name: "w17.sysevents.enqueued", Unit: "{event}", Kind: syseventspb.MetricKind_METRIC_KIND_COUNTER, Attributes: map[string]string{"service": "gw", "origin": "rest"}, Value: &syseventspb.MetricSeries_IntValue{IntValue: 42}},
			{Name: "lat", Kind: syseventspb.MetricKind_METRIC_KIND_HISTOGRAM, Value: &syseventspb.MetricSeries_Histogram{Histogram: &syseventspb.HistogramData{
				Bounds: []float64{0.005, 0.01, 0.1, 1}, BucketCounts: []uint64{1, 200, 3, 0, 1 << 40}, Sum: 12.5, Count: 1 << 40,
			}}},
			{Name: "g", Kind: syseventspb.MetricKind_METRIC_KIND_GAUGE, Description: "a gauge", Value: &syseventspb.MetricSeries_DoubleValue{DoubleValue: -3.5}},
		}},
		Outbound: &syseventspb.Outbound{
			Peer: "stripe", Method: "POST", UrlTemplate: "/v1/charges", ServerAddress: "api.stripe.com", HttpStatus: 201, Attempts: 2,
			Notes:      []*syseventspb.Note{{Name: "egress.retry", TimeUnixNano: 5, Attrs: map[string]string{"attempt": "1", "status": "503"}}, {}},
			Name:       "stripe POST /v1/charges",
			Attributes: map[string]string{"provider": "x", "recipients": "3"},
		},
	}
}

// BenchmarkEncodeEvent_ProtoMarshal is the encoding before: the reflective
// marshal the writer ran per event.
func BenchmarkEncodeEvent_ProtoMarshal(b *testing.B) {
	for _, c := range benchEvents() {
		b.Run(c.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if _, err := proto.Marshal(c.ev); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkEncodeEvent_Hand is the encoding now: into the writer's reused
// arena.
func BenchmarkEncodeEvent_Hand(b *testing.B) {
	for _, c := range benchEvents() {
		b.Run(c.name, func(b *testing.B) {
			b.ReportAllocs()
			var e eventEncoder
			var arena []byte
			for b.Loop() {
				var err error
				if arena, err = e.appendEvent(arena[:0], c.ev); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkEncodeEvent_HandFresh is the hand encoder into a buffer of its
// own each time (no arena).
func BenchmarkEncodeEvent_HandFresh(b *testing.B) {
	for _, c := range benchEvents() {
		b.Run(c.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if _, err := marshalEvent(c.ev); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func benchEvents() []struct {
	name string
	ev   *syseventspb.SystemEvent
} {
	return []struct {
		name string
		ev   *syseventspb.SystemEvent
	}{{"gateway", realisticEdgeEvent()}, {"storage", realisticInnerEvent()}}
}
