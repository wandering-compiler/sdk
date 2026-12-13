// Package metrics is the w17 runtime's in-process metrics: counters,
// histograms and gauges aggregated in the process, with no telemetry SDK
// linked. A binary's libraries (system events, batched and queued writes,
// the adaptive limiter) record into the process registry [Default]; the
// system-event recorder turns a [Registry.Snapshot] into one KIND_METRICS
// event every metrics interval, and the domain's telemetry subscriber
// exports what the snapshots say (OTLP, Prometheus). [Handler] serves the
// registry itself in the Prometheus text format.
//
// Values are cumulative since the registry started: a lost or repeated
// snapshot does not corrupt a total.
//
// The hot path is lock-free: an instrument bound to its attributes
// ([Counter.With], [Histogram.With], [Gauge.With]) adds with atomics; the
// unbound forms look the series up in a sync.Map first.
//
// A binary that still exports through OpenTelemetry (code generated for
// w17 0.2 and older) mirrors every measurement onto the OTel meter through
// [Registry.SetMirror]; the bridge lives with the OTel setup, never here.
//
// # Compatibility
//
// This package is runtime support for generated code and carries no
// compatibility promise: its API may change in any release, as
// core/grpcerr/gen's does. Hand-written code does not import it; see
// "What carries a compatibility promise" in the SDK's go/README.md.
package metrics

import (
	"math"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	syseventspb "github.com/wandering-compiler/sdk/go/pb/w17/sysevents"
)

// Attr is one attribute of a series: a string key and value.
type Attr struct {
	Key, Value string
}

// A is an Attr.
func A(key, value string) Attr { return Attr{Key: key, Value: value} }

// Bounds a histogram is created with when none are given: OpenTelemetry's
// default explicit bucket boundaries.
var DefaultBounds = []float64{0, 5, 10, 25, 50, 75, 100, 250, 500, 750, 1000, 2500, 5000, 7500, 10000}

// DurationBounds are bucket boundaries for durations in seconds: the ones
// the OpenTelemetry gRPC instrumentation uses (5 ms … 10 s).
var DurationBounds = []float64{0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.25, 0.5, 0.75, 1, 2.5, 5, 7.5, 10}

// Kind is an instrument's kind.
type Kind = syseventspb.MetricKind

// The instrument kinds.
const (
	KindCounter   = syseventspb.MetricKind_METRIC_KIND_COUNTER
	KindHistogram = syseventspb.MetricKind_METRIC_KIND_HISTOGRAM
	KindGauge     = syseventspb.MetricKind_METRIC_KIND_GAUGE
)

// Desc describes an instrument.
type Desc struct {
	Name, Unit, Description string
	Kind                    Kind
	// Scope is the instrumentation scope a mirror records it under (the
	// package that owns it).
	Scope string
	// Bounds are a histogram's bucket boundaries.
	Bounds []float64
	// Integer: a histogram whose values are whole numbers (a mirror records
	// them as integers).
	Integer bool
}

// Option configures an instrument.
type Option func(*Desc)

// Integer marks a histogram's values as whole numbers.
func Integer() Option { return func(d *Desc) { d.Integer = true } }

// Scope names the instrumentation scope (the owning package) an
// instrument is mirrored under.
func Scope(name string) Option { return func(d *Desc) { d.Scope = name } }

// Mirror takes every measurement as it is made, besides the registry: an
// OpenTelemetry bridge for binaries that still export through the OTel SDK.
// Each method is called once per instrument and returns the function that
// records its measurements; nil records nothing.
type Mirror interface {
	Counter(d Desc) func(n int64, attrs []Attr)
	Histogram(d Desc) func(v float64, attrs []Attr)
	Gauge(d Desc) func(v int64, attrs []Attr)
}

// Registry is a set of instruments.
type Registry struct {
	start time.Time

	mu     sync.Mutex
	insts  []instrument
	byName map[string]instrument
	mirror Mirror
}

// instrument is what the registry keeps of each kind.
type instrument interface {
	desc() *Desc
	appendSeries(out []*syseventspb.MetricSeries) []*syseventspb.MetricSeries
	setMirror(m Mirror)
}

// NewRegistry is an empty registry started now.
func NewRegistry() *Registry {
	return &Registry{start: time.Now(), byName: map[string]instrument{}}
}

// Default is the process registry.
var Default = NewRegistry()

// Start is when the registry started: the start of every cumulative value.
func (r *Registry) Start() time.Time { return r.start }

// SetMirror makes m take every measurement from now on, of every
// instrument, existing or created later; nil stops mirroring.
func (r *Registry) SetMirror(m Mirror) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.mirror = m
	for _, in := range r.insts {
		in.setMirror(m)
	}
}

// register returns the instrument named d.Name, made by mk when there is
// none. An existing instrument of another kind is not returned: the caller
// gets a fresh, unregistered one (its measurements are kept but never
// reported), so a clash never panics a binary.
func register[T instrument](r *Registry, d Desc, mk func(*Desc) T) T {
	r.mu.Lock()
	defer r.mu.Unlock()
	if in, ok := r.byName[d.Name]; ok {
		if t, ok := in.(T); ok {
			return t
		}
		return mk(&d)
	}
	t := mk(&d)
	r.byName[d.Name] = t
	r.insts = append(r.insts, t)
	if r.mirror != nil {
		t.setMirror(r.mirror)
	}
	return t
}

// Counter is the monotonic counter named name, created on first use.
func (r *Registry) Counter(name, unit, desc string, opts ...Option) *Counter {
	d := newDesc(name, unit, desc, KindCounter, nil, opts)
	return register(r, d, func(d *Desc) *Counter { return &Counter{d: d} })
}

// Histogram is the histogram named name, created on first use with bounds
// (nil → DefaultBounds; they must be ascending).
func (r *Registry) Histogram(name, unit, desc string, bounds []float64, opts ...Option) *Histogram {
	if len(bounds) == 0 {
		bounds = DefaultBounds
	}
	d := newDesc(name, unit, desc, KindHistogram, slices.Clone(bounds), opts)
	return register(r, d, func(d *Desc) *Histogram { return &Histogram{d: d} })
}

// Gauge is the gauge named name, created on first use: the last value set
// per series.
func (r *Registry) Gauge(name, unit, desc string, opts ...Option) *Gauge {
	d := newDesc(name, unit, desc, KindGauge, nil, opts)
	return register(r, d, func(d *Desc) *Gauge { return &Gauge{d: d} })
}

func newDesc(name, unit, desc string, k Kind, bounds []float64, opts []Option) Desc {
	d := Desc{Name: name, Unit: unit, Description: desc, Kind: k, Bounds: bounds}
	for _, o := range opts {
		o(&d)
	}
	return d
}

// Snapshot is every series' cumulative value now.
func (r *Registry) Snapshot() *syseventspb.MetricsSnapshot {
	r.mu.Lock()
	insts := slices.Clone(r.insts)
	r.mu.Unlock()
	s := &syseventspb.MetricsSnapshot{StartUnixNano: r.start.UnixNano(), TimeUnixNano: time.Now().UnixNano()}
	for _, in := range insts {
		s.Series = in.appendSeries(s.Series)
	}
	return s
}

// series bookkeeping shared by the kinds: a series per attribute set.
type seriesSet[S any] struct {
	m     sync.Map // key → *S
	mu    sync.Mutex
	order []*S // creation order, for a stable snapshot
}

func (ss *seriesSet[S]) get(attrs []Attr, mk func([]Attr) *S) *S {
	k := key(attrs)
	if s, ok := ss.m.Load(k); ok {
		return s.(*S)
	}
	ss.mu.Lock()
	defer ss.mu.Unlock()
	if s, ok := ss.m.Load(k); ok {
		return s.(*S)
	}
	s := mk(canonical(attrs))
	ss.m.Store(k, s)
	ss.order = append(ss.order, s)
	return s
}

func (ss *seriesSet[S]) all() []*S {
	ss.mu.Lock()
	defer ss.mu.Unlock()
	return slices.Clone(ss.order)
}

// canonical is attrs sorted by key, the last value of a repeated key
// winning; a copy.
func canonical(attrs []Attr) []Attr {
	out := slices.Clone(attrs)
	sort.SliceStable(out, func(i, j int) bool { return out[i].Key < out[j].Key })
	w := 0
	for i := range out {
		if w > 0 && out[w-1].Key == out[i].Key {
			out[w-1] = out[i]
			continue
		}
		out[w] = out[i]
		w++
	}
	return out[:w]
}

// key identifies an attribute set whatever its order.
func key(attrs []Attr) string {
	switch len(attrs) {
	case 0:
		return ""
	case 1:
		return attrs[0].Key + "\x00" + attrs[0].Value
	}
	c := canonical(attrs)
	var b strings.Builder
	for _, a := range c {
		b.WriteString(a.Key)
		b.WriteByte(0)
		b.WriteString(a.Value)
		b.WriteByte(1)
	}
	return b.String()
}

func attrMap(attrs []Attr) map[string]string {
	if len(attrs) == 0 {
		return nil
	}
	m := make(map[string]string, len(attrs))
	for _, a := range attrs {
		m[a.Key] = a.Value
	}
	return m
}

// mirrorFn holds an instrument's mirror function.
type mirrorFn[F any] struct{ p atomic.Pointer[F] }

func (m *mirrorFn[F]) set(f F, ok bool) {
	if !ok {
		m.p.Store(nil)
		return
	}
	m.p.Store(&f)
}

// ---- Counter ----

// Counter is a monotonic sum.
type Counter struct {
	d      *Desc
	series seriesSet[BoundCounter]
	mirror mirrorFn[func(int64, []Attr)]
}

// BoundCounter is a Counter at one attribute set.
type BoundCounter struct {
	c     *Counter
	attrs []Attr
	v     atomic.Int64
}

func (c *Counter) desc() *Desc { return c.d }

func (c *Counter) setMirror(m Mirror) {
	if m == nil {
		c.mirror.set(nil, false)
		return
	}
	f := m.Counter(*c.d)
	c.mirror.set(f, f != nil)
}

// With is the counter bound to attrs.
func (c *Counter) With(attrs ...Attr) *BoundCounter {
	if c == nil {
		return nil
	}
	return c.series.get(attrs, func(a []Attr) *BoundCounter { return &BoundCounter{c: c, attrs: a} })
}

// Add adds n (≥ 0; a negative n is ignored) to the series at attrs.
func (c *Counter) Add(n int64, attrs ...Attr) { c.With(attrs...).Add(n) }

// Add adds n (≥ 0; a negative n is ignored).
func (b *BoundCounter) Add(n int64) {
	if b == nil || n < 0 {
		return
	}
	b.v.Add(n)
	if f := b.c.mirror.p.Load(); f != nil {
		(*f)(n, b.attrs)
	}
}

// Value is the series' total.
func (b *BoundCounter) Value() int64 {
	if b == nil {
		return 0
	}
	return b.v.Load()
}

func (c *Counter) appendSeries(out []*syseventspb.MetricSeries) []*syseventspb.MetricSeries {
	for _, s := range c.series.all() {
		out = append(out, &syseventspb.MetricSeries{
			Name: c.d.Name, Unit: c.d.Unit, Description: c.d.Description, Kind: KindCounter,
			Attributes: attrMap(s.attrs), Value: &syseventspb.MetricSeries_IntValue{IntValue: s.v.Load()},
		})
	}
	return out
}

// ---- Histogram ----

// Histogram is a distribution over explicit buckets.
type Histogram struct {
	d      *Desc
	series seriesSet[BoundHistogram]
	mirror mirrorFn[func(float64, []Attr)]
}

// BoundHistogram is a Histogram at one attribute set.
type BoundHistogram struct {
	h       *Histogram
	attrs   []Attr
	buckets []atomic.Uint64 // len(bounds)+1
	count   atomic.Uint64
	sumBits atomic.Uint64
}

func (h *Histogram) desc() *Desc { return h.d }

func (h *Histogram) setMirror(m Mirror) {
	if m == nil {
		h.mirror.set(nil, false)
		return
	}
	f := m.Histogram(*h.d)
	h.mirror.set(f, f != nil)
}

// With is the histogram bound to attrs.
func (h *Histogram) With(attrs ...Attr) *BoundHistogram {
	if h == nil {
		return nil
	}
	return h.series.get(attrs, func(a []Attr) *BoundHistogram {
		return &BoundHistogram{h: h, attrs: a, buckets: make([]atomic.Uint64, len(h.d.Bounds)+1)}
	})
}

// Record records v in the series at attrs.
func (h *Histogram) Record(v float64, attrs ...Attr) { h.With(attrs...).Record(v) }

// Record records v. NaN is ignored.
func (b *BoundHistogram) Record(v float64) { b.RecordN(v, 1) }

// MaxMirrorRepeat caps how many times [BoundHistogram.RecordN] hands one
// weighted value to a [Mirror]. A mirror's histogram takes one observation
// per call (as OpenTelemetry's does — it has no count, and a value
// multiplied by the weight would land in another bucket), so RecordN
// repeats the call; a weight comes from the wire (SystemEvent.weight, a
// uint32), and an uncapped repeat would let one event cost billions of
// calls. Past the cap the mirror undercounts that value; the registry's own
// series always record the full weight.
const MaxMirrorRepeat = 128

// RecordN records v as n observations of the same value: n lands in v's
// bucket and in the count, n·v in the sum. A reader of sampled events
// records each event with its weight. NaN and n == 0 are ignored. A mirror
// sees v min(n, [MaxMirrorRepeat]) times.
func (b *BoundHistogram) RecordN(v float64, n uint64) {
	if b == nil || n == 0 || math.IsNaN(v) {
		return
	}
	// The first bucket whose upper bound is ≥ v (Prometheus' and OTel's
	// "le" buckets).
	i := sort.SearchFloat64s(b.h.d.Bounds, v)
	b.buckets[i].Add(n)
	add := v * float64(n)
	for {
		old := b.sumBits.Load()
		if b.sumBits.CompareAndSwap(old, math.Float64bits(math.Float64frombits(old)+add)) {
			break
		}
	}
	b.count.Add(n)
	if f := b.h.mirror.p.Load(); f != nil {
		for range min(n, MaxMirrorRepeat) {
			(*f)(v, b.attrs)
		}
	}
}

// Count is how many values the series recorded.
func (b *BoundHistogram) Count() uint64 {
	if b == nil {
		return 0
	}
	return b.count.Load()
}

func (h *Histogram) appendSeries(out []*syseventspb.MetricSeries) []*syseventspb.MetricSeries {
	for _, s := range h.series.all() {
		hd := &syseventspb.HistogramData{Bounds: slices.Clone(h.d.Bounds), BucketCounts: make([]uint64, len(s.buckets))}
		// The count is the buckets' sum, so the two always agree even while
		// values are being recorded.
		var n uint64
		for i := range s.buckets {
			hd.BucketCounts[i] = s.buckets[i].Load()
			n += hd.BucketCounts[i]
		}
		hd.Count = n
		hd.Sum = math.Float64frombits(s.sumBits.Load())
		out = append(out, &syseventspb.MetricSeries{
			Name: h.d.Name, Unit: h.d.Unit, Description: h.d.Description, Kind: KindHistogram,
			Attributes: attrMap(s.attrs), Value: &syseventspb.MetricSeries_Histogram{Histogram: hd},
		})
	}
	return out
}

// ---- Gauge ----

// Gauge is the last value set.
type Gauge struct {
	d      *Desc
	series seriesSet[BoundGauge]
	mirror mirrorFn[func(int64, []Attr)]
}

// BoundGauge is a Gauge at one attribute set.
type BoundGauge struct {
	g     *Gauge
	attrs []Attr
	v     atomic.Int64
}

func (g *Gauge) desc() *Desc { return g.d }

func (g *Gauge) setMirror(m Mirror) {
	if m == nil {
		g.mirror.set(nil, false)
		return
	}
	f := m.Gauge(*g.d)
	g.mirror.set(f, f != nil)
}

// With is the gauge bound to attrs.
func (g *Gauge) With(attrs ...Attr) *BoundGauge {
	if g == nil {
		return nil
	}
	return g.series.get(attrs, func(a []Attr) *BoundGauge { return &BoundGauge{g: g, attrs: a} })
}

// Set sets the series at attrs to v.
func (g *Gauge) Set(v int64, attrs ...Attr) { g.With(attrs...).Set(v) }

// Set sets the value.
func (b *BoundGauge) Set(v int64) {
	if b == nil {
		return
	}
	b.v.Store(v)
	if f := b.g.mirror.p.Load(); f != nil {
		(*f)(v, b.attrs)
	}
}

// Value is the last value set.
func (b *BoundGauge) Value() int64 {
	if b == nil {
		return 0
	}
	return b.v.Load()
}

func (g *Gauge) appendSeries(out []*syseventspb.MetricSeries) []*syseventspb.MetricSeries {
	for _, s := range g.series.all() {
		out = append(out, &syseventspb.MetricSeries{
			Name: g.d.Name, Unit: g.d.Unit, Description: g.d.Description, Kind: KindGauge,
			Attributes: attrMap(s.attrs), Value: &syseventspb.MetricSeries_IntValue{IntValue: s.v.Load()},
		})
	}
	return out
}
