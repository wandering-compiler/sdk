package sysevents

import (
	"errors"
	"math"
	"slices"
	"strings"
	"unicode/utf8"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	"github.com/wandering-compiler/sdk/go/internal/callmeta"
	"github.com/wandering-compiler/sdk/go/lib/eventbus"
	syseventspb "github.com/wandering-compiler/sdk/go/pb/w17/sysevents"
)

// The hand encoder of SystemEvent: the bytes
// proto.MarshalOptions{Deterministic: true}.Marshal gives — fields in
// number order, unknown fields last, map entries in key order — written
// without protobuf's reflection. The reflective marshal walks every
// map<string,string> through reflect.MapIter, a copy of each key and value,
// and that was most of what recording a call allocated. Here an event is
// sized once and appended into a buffer the writer reuses.
//
// It must cover every field of every message an event reaches;
// TestWire_EveryField fails for a field it misses.

// errInvalidUTF8 is what proto.Marshal refuses too: a proto3 string that
// is not UTF-8 would not decode at the subscriber.
var errInvalidUTF8 = errors.New("sysevents: string field contains invalid UTF-8")

// eventEncoder appends events. keys is the scratch its maps are sorted in,
// pairs the metadata entries appendEventMD writes; one encoder serves one
// goroutine.
type eventEncoder struct {
	keys    []string
	pairs   []mdPair
	badUTF8 bool
}

// mdPair is one entry of an event's metadata, written from the call's md.
type mdPair struct{ k, v string }

// errMetadataTwice: appendEventMD was handed an event that has metadata of
// its own — the two would be written side by side.
var errMetadataTwice = errors.New("sysevents: an event's metadata given both as a map and as metadata")

// marshalEvent is ev encoded, in a buffer of its own.
func marshalEvent(ev *syseventspb.SystemEvent) ([]byte, error) {
	var e eventEncoder
	return e.appendEvent(nil, ev)
}

// appendEvent appends ev's encoding to b. On an error b holds a partial
// encoding past its old length.
func (e *eventEncoder) appendEvent(b []byte, ev *syseventspb.SystemEvent) ([]byte, error) {
	e.pairs = e.pairs[:0]
	return e.append(b, ev)
}

// appendEventMD is appendEvent for an event whose metadata (field 10) is
// md as an event envelope carries it, written from md itself: the bytes
// appendEvent gives for ev with Metadata = eventbus.MetadataFromMD(md),
// without building that map. Every key is filtered by the envelope's own
// rule (eventbus.MetadataEntry): a reserved key is never written. md's
// keys must be lower case (eventbus.MetadataIsLower) and ev must carry no
// metadata of its own.
func (e *eventEncoder) appendEventMD(b []byte, ev *syseventspb.SystemEvent, md *callmeta.Meta) ([]byte, error) {
	if len(ev.GetMetadata()) > 0 {
		return b, errMetadataTwice
	}
	e.pairs = e.pairs[:0]
	md.RangeWire(func(k string, vs []string) bool {
		if v, ok := eventbus.MetadataEntry(k, vs); ok {
			e.pairs = append(e.pairs, mdPair{k, v})
		}
		return true
	})
	// In key order, as a deterministic marshal writes a map's entries.
	slices.SortFunc(e.pairs, func(a, b mdPair) int { return strings.Compare(a.k, b.k) })
	b, err := e.append(b, ev)
	clear(e.pairs) // md's strings: hold no reference past this call
	e.pairs = e.pairs[:0]
	return b, err
}

func (e *eventEncoder) append(b []byte, ev *syseventspb.SystemEvent) ([]byte, error) {
	e.badUTF8 = false
	n := sizeEvent(ev)
	for _, p := range e.pairs {
		n += szLen(10, szEntry(p.k, p.v))
	}
	b = slices.Grow(b, n)
	b = e.event(b, ev)
	if e.badUTF8 {
		return b, errInvalidUTF8
	}
	return b, nil
}

// ---- sizes ----

func szVarint(num protowire.Number, v uint64) int {
	if v == 0 {
		return 0
	}
	return protowire.SizeTag(num) + protowire.SizeVarint(v)
}

func szLen(num protowire.Number, n int) int {
	return protowire.SizeTag(num) + protowire.SizeBytes(n)
}

func szBytes(num protowire.Number, n int) int {
	if n == 0 {
		return 0
	}
	return szLen(num, n)
}

func szDouble(num protowire.Number, v float64) int {
	if v == 0 && !math.Signbit(v) {
		return 0
	}
	return protowire.SizeTag(num) + protowire.SizeFixed64()
}

func szMsg(num protowire.Number, present bool, n int) int {
	if !present {
		return 0
	}
	return szLen(num, n)
}

func szEntry(k, v string) int {
	return szLen(1, len(k)) + szLen(2, len(v))
}

func szMap(num protowire.Number, m map[string]string) int {
	n := 0
	for k, v := range m {
		n += szLen(num, szEntry(k, v))
	}
	return n
}

func szUnknown(m proto.Message) int { return len(m.ProtoReflect().GetUnknown()) }

func sizeEvent(ev *syseventspb.SystemEvent) int {
	n := 0
	if ev.GetTypeId() != 0 {
		n += protowire.SizeTag(1) + protowire.SizeFixed64()
	}
	n += szBytes(2, len(ev.GetRequest()))
	n += szBytes(3, len(ev.GetResponse()))
	n += szVarint(4, uint64(ev.GetStartUnixNano()))
	n += szVarint(5, uint64(ev.GetDurationNanos()))
	n += szVarint(6, uint64(ev.GetCode()))
	n += szBytes(7, len(ev.GetTraceId()))
	n += szBytes(8, len(ev.GetSpanId()))
	n += szBytes(9, len(ev.GetParentSpanId()))
	n += szMap(10, ev.GetMetadata())
	n += szVarint(11, uint64(int64(ev.GetKind())))
	n += szVarint(12, uint64(ev.GetMessagesIn()))
	n += szVarint(13, uint64(ev.GetMessagesOut()))
	n += szBytes(14, len(ev.GetError()))
	n += szBytes(15, len(ev.GetOrigin()))
	n += szMsg(16, ev.GetEdge() != nil, sizeEdge(ev.GetEdge()))
	n += szMsg(17, ev.GetMetrics() != nil, sizeMetrics(ev.GetMetrics()))
	n += szMsg(18, ev.GetOutbound() != nil, sizeOutbound(ev.GetOutbound()))
	for _, s := range ev.GetChain() {
		n += szLen(19, len(s))
	}
	n += szVarint(20, uint64(ev.GetWeight()))
	n += szVarint(21, uint64(ev.GetOmitted()))
	for _, s := range ev.GetTruncated() {
		n += szLen(22, len(s))
	}
	return n + szUnknown(ev)
}

func sizeEdge(m *syseventspb.Edge) int {
	if m == nil {
		return 0
	}
	n := szBytes(1, len(m.GetRoute()))
	n += szVarint(2, uint64(m.GetHttpStatus()))
	n += szMsg(3, m.GetClient() != nil, sizeClient(m.GetClient()))
	if m.MarketingConsent != nil {
		n += protowire.SizeTag(4) + 1
	}
	n += szBytes(5, sizePurposes(m.GetPurposes()))
	if m.GetRefused() {
		n += protowire.SizeTag(6) + 1
	}
	n += szBytes(7, len(m.GetRequestId()))
	n += szBytes(8, len(m.GetHttpMethod()))
	return n + szUnknown(m)
}

func sizePurposes(ps []syseventspb.Purpose) int {
	n := 0
	for _, p := range ps {
		n += protowire.SizeVarint(uint64(int64(p)))
	}
	return n
}

func sizeClient(m *syseventspb.Client) int {
	if m == nil {
		return 0
	}
	n := szBytes(1, len(m.GetIp()))
	n += szBytes(2, len(m.GetUserAgent()))
	n += szBytes(3, len(m.GetReferrer()))
	n += szMap(4, m.GetUtm())
	return n + szUnknown(m)
}

func sizeMetrics(m *syseventspb.MetricsSnapshot) int {
	if m == nil {
		return 0
	}
	n := szVarint(1, uint64(m.GetStartUnixNano()))
	n += szVarint(2, uint64(m.GetTimeUnixNano()))
	for _, s := range m.GetSeries() {
		n += szLen(3, sizeSeries(s))
	}
	return n + szUnknown(m)
}

func sizeSeries(m *syseventspb.MetricSeries) int {
	if m == nil {
		return 0
	}
	n := szBytes(1, len(m.GetName()))
	n += szBytes(2, len(m.GetUnit()))
	n += szVarint(3, uint64(int64(m.GetKind())))
	n += szMap(4, m.GetAttributes())
	n += szBytes(5, len(m.GetDescription()))
	switch m.GetValue().(type) {
	case *syseventspb.MetricSeries_IntValue:
		n += protowire.SizeTag(6) + protowire.SizeVarint(uint64(m.GetIntValue()))
	case *syseventspb.MetricSeries_DoubleValue:
		n += protowire.SizeTag(7) + protowire.SizeFixed64()
	case *syseventspb.MetricSeries_Histogram:
		n += szLen(8, sizeHistogram(m.GetHistogram()))
	}
	return n + szUnknown(m)
}

func sizeHistogram(m *syseventspb.HistogramData) int {
	if m == nil {
		return 0
	}
	n := szBytes(1, len(m.GetBounds())*8)
	n += szBytes(2, sizeUvarints(m.GetBucketCounts()))
	n += szDouble(3, m.GetSum())
	n += szVarint(4, m.GetCount())
	return n + szUnknown(m)
}

func sizeUvarints(vs []uint64) int {
	n := 0
	for _, v := range vs {
		n += protowire.SizeVarint(v)
	}
	return n
}

func sizeOutbound(m *syseventspb.Outbound) int {
	if m == nil {
		return 0
	}
	n := szBytes(1, len(m.GetPeer()))
	n += szBytes(2, len(m.GetMethod()))
	n += szBytes(3, len(m.GetUrlTemplate()))
	n += szBytes(4, len(m.GetServerAddress()))
	n += szVarint(5, uint64(m.GetHttpStatus()))
	n += szVarint(6, uint64(m.GetAttempts()))
	for _, note := range m.GetNotes() {
		n += szLen(7, sizeNote(note))
	}
	n += szBytes(8, len(m.GetName()))
	n += szMap(9, m.GetAttributes())
	return n + szUnknown(m)
}

func sizeNote(m *syseventspb.Note) int {
	if m == nil {
		return 0
	}
	n := szBytes(1, len(m.GetName()))
	n += szVarint(2, uint64(m.GetTimeUnixNano()))
	n += szMap(3, m.GetAttrs())
	return n + szUnknown(m)
}

// ---- appends ----

func apVarint(b []byte, num protowire.Number, v uint64) []byte {
	if v == 0 {
		return b
	}
	b = protowire.AppendTag(b, num, protowire.VarintType)
	return protowire.AppendVarint(b, v)
}

func apBool(b []byte, num protowire.Number, v bool) []byte {
	b = protowire.AppendTag(b, num, protowire.VarintType)
	return protowire.AppendVarint(b, protowire.EncodeBool(v))
}

func apBytes(b []byte, num protowire.Number, v []byte) []byte {
	if len(v) == 0 {
		return b
	}
	b = protowire.AppendTag(b, num, protowire.BytesType)
	return protowire.AppendBytes(b, v)
}

func apLen(b []byte, num protowire.Number, n int) []byte {
	b = protowire.AppendTag(b, num, protowire.BytesType)
	return protowire.AppendVarint(b, uint64(n))
}

// str appends a string that is always written (a repeated element, a map
// entry's key or value); a proto3 string is UTF-8 or the event is refused.
func (e *eventEncoder) str(b []byte, num protowire.Number, s string) []byte {
	if !utf8.ValidString(s) {
		e.badUTF8 = true
	}
	b = protowire.AppendTag(b, num, protowire.BytesType)
	return protowire.AppendString(b, s)
}

// optStr appends a singular string: nothing when it is empty.
func (e *eventEncoder) optStr(b []byte, num protowire.Number, s string) []byte {
	if s == "" {
		return b
	}
	return e.str(b, num, s)
}

// originStr appends an origin (SystemEvent.origin, 15, or a chain
// element, 19): one of the deployment's own (the Origin* constants) as its
// field bytes encoded once at init — tag, length and the checked text — any
// other as str writes it. The bytes are the same either way.
func (e *eventEncoder) originStr(b []byte, num protowire.Number, s string) []byte {
	if f := originFields(num, s); f != nil {
		return append(b, f...)
	}
	return e.str(b, num, s)
}

// knownOrigins are the origins whose field bytes are encoded once.
var knownOrigins = [...]string{OriginREST, OriginAdmin, OriginMCP, OriginRPC, OriginCLI, OriginStorage, OriginBusiness, OriginEventbus}

// originField15 and originField19 are knownOrigins[i] encoded as field 15
// and as field 19.
var originField15, originField19 = encodeOrigins(15), encodeOrigins(19)

func encodeOrigins(num protowire.Number) [len(knownOrigins)][]byte {
	var out [len(knownOrigins)][]byte
	for i, o := range knownOrigins {
		b := protowire.AppendTag(nil, num, protowire.BytesType)
		out[i] = protowire.AppendString(b, o)
	}
	return out
}

// originFields is the encoded field num of a known origin; nil for any
// other origin or field.
func originFields(num protowire.Number, s string) []byte {
	var i int
	switch s {
	case OriginREST:
		i = 0
	case OriginAdmin:
		i = 1
	case OriginMCP:
		i = 2
	case OriginRPC:
		i = 3
	case OriginCLI:
		i = 4
	case OriginStorage:
		i = 5
	case OriginBusiness:
		i = 6
	case OriginEventbus:
		i = 7
	default:
		return nil
	}
	switch num {
	case 15:
		return originField15[i]
	case 19:
		return originField19[i]
	}
	return nil
}

func apDouble(b []byte, num protowire.Number, v float64) []byte {
	b = protowire.AppendTag(b, num, protowire.Fixed64Type)
	return protowire.AppendFixed64(b, math.Float64bits(v))
}

// smap appends a map<string,string>, its entries in key order.
func (e *eventEncoder) smap(b []byte, num protowire.Number, m map[string]string) []byte {
	if len(m) == 0 {
		return b
	}
	e.keys = e.keys[:0]
	for k := range m {
		e.keys = append(e.keys, k)
	}
	slices.Sort(e.keys)
	for _, k := range e.keys {
		v := m[k]
		b = apLen(b, num, szEntry(k, v))
		b = e.str(b, 1, k)
		b = e.str(b, 2, v)
	}
	clear(e.keys) // the keys are the map's: hold no reference past this call
	return b
}

func apUnknown(b []byte, m proto.Message) []byte {
	return append(b, m.ProtoReflect().GetUnknown()...)
}

func (e *eventEncoder) event(b []byte, ev *syseventspb.SystemEvent) []byte {
	if ev.GetTypeId() != 0 {
		b = protowire.AppendTag(b, 1, protowire.Fixed64Type)
		b = protowire.AppendFixed64(b, ev.GetTypeId())
	}
	b = apBytes(b, 2, ev.GetRequest())
	b = apBytes(b, 3, ev.GetResponse())
	b = apVarint(b, 4, uint64(ev.GetStartUnixNano()))
	b = apVarint(b, 5, uint64(ev.GetDurationNanos()))
	b = apVarint(b, 6, uint64(ev.GetCode()))
	b = apBytes(b, 7, ev.GetTraceId())
	b = apBytes(b, 8, ev.GetSpanId())
	b = apBytes(b, 9, ev.GetParentSpanId())
	b = e.smap(b, 10, ev.GetMetadata())
	for _, p := range e.pairs {
		b = apLen(b, 10, szEntry(p.k, p.v))
		b = e.str(b, 1, p.k)
		b = e.str(b, 2, p.v)
	}
	b = apVarint(b, 11, uint64(int64(ev.GetKind())))
	b = apVarint(b, 12, uint64(ev.GetMessagesIn()))
	b = apVarint(b, 13, uint64(ev.GetMessagesOut()))
	b = e.optStr(b, 14, ev.GetError())
	if o := ev.GetOrigin(); o != "" {
		b = e.originStr(b, 15, o)
	}
	if ev.GetEdge() != nil {
		b = apLen(b, 16, sizeEdge(ev.GetEdge()))
		b = e.edge(b, ev.GetEdge())
	}
	if ev.GetMetrics() != nil {
		b = apLen(b, 17, sizeMetrics(ev.GetMetrics()))
		b = e.metrics(b, ev.GetMetrics())
	}
	if ev.GetOutbound() != nil {
		b = apLen(b, 18, sizeOutbound(ev.GetOutbound()))
		b = e.outbound(b, ev.GetOutbound())
	}
	for _, s := range ev.GetChain() {
		b = e.originStr(b, 19, s)
	}
	b = apVarint(b, 20, uint64(ev.GetWeight()))
	b = apVarint(b, 21, uint64(ev.GetOmitted()))
	for _, s := range ev.GetTruncated() {
		b = e.str(b, 22, s)
	}
	return apUnknown(b, ev)
}

func (e *eventEncoder) edge(b []byte, m *syseventspb.Edge) []byte {
	b = e.optStr(b, 1, m.GetRoute())
	b = apVarint(b, 2, uint64(m.GetHttpStatus()))
	if m.GetClient() != nil {
		b = apLen(b, 3, sizeClient(m.GetClient()))
		b = e.client(b, m.GetClient())
	}
	if m.MarketingConsent != nil {
		b = apBool(b, 4, m.GetMarketingConsent())
	}
	if len(m.GetPurposes()) > 0 {
		b = apLen(b, 5, sizePurposes(m.GetPurposes()))
		for _, p := range m.GetPurposes() {
			b = protowire.AppendVarint(b, uint64(int64(p)))
		}
	}
	if m.GetRefused() {
		b = apBool(b, 6, true)
	}
	b = e.optStr(b, 7, m.GetRequestId())
	b = e.optStr(b, 8, m.GetHttpMethod())
	return apUnknown(b, m)
}

func (e *eventEncoder) client(b []byte, m *syseventspb.Client) []byte {
	b = e.optStr(b, 1, m.GetIp())
	b = e.optStr(b, 2, m.GetUserAgent())
	b = e.optStr(b, 3, m.GetReferrer())
	b = e.smap(b, 4, m.GetUtm())
	return apUnknown(b, m)
}

func (e *eventEncoder) metrics(b []byte, m *syseventspb.MetricsSnapshot) []byte {
	b = apVarint(b, 1, uint64(m.GetStartUnixNano()))
	b = apVarint(b, 2, uint64(m.GetTimeUnixNano()))
	for _, s := range m.GetSeries() {
		b = apLen(b, 3, sizeSeries(s))
		if s != nil {
			b = e.series(b, s)
		}
	}
	return apUnknown(b, m)
}

func (e *eventEncoder) series(b []byte, m *syseventspb.MetricSeries) []byte {
	b = e.optStr(b, 1, m.GetName())
	b = e.optStr(b, 2, m.GetUnit())
	b = apVarint(b, 3, uint64(int64(m.GetKind())))
	b = e.smap(b, 4, m.GetAttributes())
	b = e.optStr(b, 5, m.GetDescription())
	switch m.GetValue().(type) {
	case *syseventspb.MetricSeries_IntValue:
		b = protowire.AppendTag(b, 6, protowire.VarintType)
		b = protowire.AppendVarint(b, uint64(m.GetIntValue()))
	case *syseventspb.MetricSeries_DoubleValue:
		b = apDouble(b, 7, m.GetDoubleValue())
	case *syseventspb.MetricSeries_Histogram:
		b = apLen(b, 8, sizeHistogram(m.GetHistogram()))
		if m.GetHistogram() != nil {
			b = e.histogram(b, m.GetHistogram())
		}
	}
	return apUnknown(b, m)
}

func (e *eventEncoder) histogram(b []byte, m *syseventspb.HistogramData) []byte {
	if len(m.GetBounds()) > 0 {
		b = apLen(b, 1, len(m.GetBounds())*8)
		for _, v := range m.GetBounds() {
			b = protowire.AppendFixed64(b, math.Float64bits(v))
		}
	}
	if len(m.GetBucketCounts()) > 0 {
		b = apLen(b, 2, sizeUvarints(m.GetBucketCounts()))
		for _, v := range m.GetBucketCounts() {
			b = protowire.AppendVarint(b, v)
		}
	}
	if m.GetSum() != 0 || math.Signbit(m.GetSum()) {
		b = apDouble(b, 3, m.GetSum())
	}
	b = apVarint(b, 4, m.GetCount())
	return apUnknown(b, m)
}

func (e *eventEncoder) outbound(b []byte, m *syseventspb.Outbound) []byte {
	b = e.optStr(b, 1, m.GetPeer())
	b = e.optStr(b, 2, m.GetMethod())
	b = e.optStr(b, 3, m.GetUrlTemplate())
	b = e.optStr(b, 4, m.GetServerAddress())
	b = apVarint(b, 5, uint64(m.GetHttpStatus()))
	b = apVarint(b, 6, uint64(m.GetAttempts()))
	for _, note := range m.GetNotes() {
		b = apLen(b, 7, sizeNote(note))
		if note != nil {
			b = e.note(b, note)
		}
	}
	b = e.optStr(b, 8, m.GetName())
	b = e.smap(b, 9, m.GetAttributes())
	return apUnknown(b, m)
}

func (e *eventEncoder) note(b []byte, m *syseventspb.Note) []byte {
	b = e.optStr(b, 1, m.GetName())
	b = apVarint(b, 2, uint64(m.GetTimeUnixNano()))
	b = e.smap(b, 3, m.GetAttrs())
	return apUnknown(b, m)
}

// sizeBatchFrame, appendBatchHead and appendBatchTail are a SystemEvents
// envelope's own fields around its events (3): 1 and 2 before, 4–6 after,
// as proto.Marshal writes them.
func sizeBatchFrame(batch *syseventspb.SystemEvents) int {
	return szBytes(1, len(batch.GetService())) + szBytes(2, len(batch.GetInstance())) +
		szVarint(4, uint64(batch.GetDropped())) + szBytes(5, len(batch.GetEnvironment())) +
		szBytes(6, len(batch.GetServiceVersion()))
}

func appendBatchHead(b []byte, batch *syseventspb.SystemEvents) []byte {
	b = apString(b, 1, batch.GetService())
	return apString(b, 2, batch.GetInstance())
}

func appendBatchTail(b []byte, batch *syseventspb.SystemEvents) []byte {
	b = apVarint(b, 4, uint64(batch.GetDropped()))
	b = apString(b, 5, batch.GetEnvironment())
	return apString(b, 6, batch.GetServiceVersion())
}

func apString(b []byte, num protowire.Number, s string) []byte {
	if s == "" {
		return b
	}
	b = protowire.AppendTag(b, num, protowire.BytesType)
	return protowire.AppendString(b, s)
}
