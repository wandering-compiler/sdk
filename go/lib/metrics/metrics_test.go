package metrics

import (
	"bytes"
	"math"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	syseventspb "github.com/wandering-compiler/sdk/go/pb/w17/sysevents"
)

func series(t *testing.T, r *Registry, name string, attrs map[string]string) *syseventspb.MetricSeries {
	t.Helper()
	for _, s := range r.Snapshot().GetSeries() {
		if s.GetName() != name || len(s.GetAttributes()) != len(attrs) {
			continue
		}
		match := true
		for k, v := range attrs {
			if s.GetAttributes()[k] != v {
				match = false
			}
		}
		if match {
			return s
		}
	}
	t.Fatalf("no series %s%v", name, attrs)
	return nil
}

// Concurrent adds from many goroutines, bound and unbound, on one series
// and on several, sum exactly (run with -race).
func TestCounter_Concurrent(t *testing.T) {
	r := NewRegistry()
	c := r.Counter("w17.test.calls", "{call}", "Calls.")
	bound := c.With(A("route", "a"))
	var wg sync.WaitGroup
	for i := range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 1000 {
				bound.Add(1)
				c.Add(2, A("route", "b"), A("method", "GET"))
				// The same attributes in another order are the same series.
				c.Add(1, A("method", "GET"), A("route", "b"))
			}
			_ = i
		}()
	}
	wg.Wait()
	if got := series(t, r, "w17.test.calls", map[string]string{"route": "a"}).GetIntValue(); got != 16000 {
		t.Fatalf("route a = %d, want 16000", got)
	}
	if got := series(t, r, "w17.test.calls", map[string]string{"route": "b", "method": "GET"}).GetIntValue(); got != 48000 {
		t.Fatalf("route b = %d, want 48000", got)
	}
	c.Add(-5, A("route", "a"))
	if got := bound.Value(); got != 16000 {
		t.Fatalf("a negative add changed a counter: %d", got)
	}
}

func TestHistogram_BucketsSumCount(t *testing.T) {
	r := NewRegistry()
	h := r.Histogram("w17.test.wait", "s", "Wait.", []float64{0.1, 1, 10})
	for _, v := range []float64{0.05, 0.1, 0.5, 1, 5, 10, 11, math.NaN()} {
		h.Record(v, A("k", "v"))
	}
	s := series(t, r, "w17.test.wait", map[string]string{"k": "v"})
	if s.GetKind() != KindHistogram || s.GetUnit() != "s" || s.GetDescription() != "Wait." {
		t.Fatalf("series: %v", s)
	}
	hd := s.GetHistogram()
	// le 0.1: 0.05, 0.1; le 1: 0.5, 1; le 10: 5, 10; +Inf: 11; NaN ignored.
	if got, want := hd.GetBucketCounts(), []uint64{2, 2, 2, 1}; !equalU(got, want) {
		t.Fatalf("buckets %v, want %v", got, want)
	}
	if hd.GetCount() != 7 || math.Abs(hd.GetSum()-27.65) > 1e-9 {
		t.Fatalf("count %d sum %v", hd.GetCount(), hd.GetSum())
	}
	if got := r.Histogram("w17.test.default", "", "", nil).With().h.d.Bounds; len(got) != len(DefaultBounds) {
		t.Fatalf("default bounds %v", got)
	}
}

func TestHistogram_Concurrent(t *testing.T) {
	r := NewRegistry()
	b := r.Histogram("w17.test.d", "s", "", DurationBounds).With()
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 1000 {
				b.Record(0.25)
			}
		}()
	}
	wg.Wait()
	hd := series(t, r, "w17.test.d", nil).GetHistogram()
	if hd.GetCount() != 8000 || math.Abs(hd.GetSum()-2000) > 1e-6 {
		t.Fatalf("count %d sum %v", hd.GetCount(), hd.GetSum())
	}
}

func TestGauge_LastValueWins(t *testing.T) {
	r := NewRegistry()
	g := r.Gauge("w17.test.limit", "{call}", "")
	g.Set(10, A("name", "x"))
	g.Set(7, A("name", "x"))
	if got := series(t, r, "w17.test.limit", map[string]string{"name": "x"}); got.GetIntValue() != 7 || got.GetKind() != KindGauge {
		t.Fatalf("gauge: %v", got)
	}
}

// The registry hands out one instrument per name; a clash of kinds gets a
// detached instrument instead of a panic.
func TestRegistry_SameNameSameInstrument(t *testing.T) {
	r := NewRegistry()
	first, second := r.Counter("x", "", ""), r.Counter("x", "", "")
	if first != second {
		t.Fatal("two instruments for one name")
	}
	h := r.Histogram("x", "", "", nil)
	h.Record(1)
	snap := r.Snapshot()
	if len(snap.GetSeries()) != 0 {
		t.Fatalf("the clashing instrument was reported: %v", snap.GetSeries())
	}
	if snap.GetStartUnixNano() != r.Start().UnixNano() || snap.GetTimeUnixNano() < snap.GetStartUnixNano() {
		t.Fatalf("snapshot times: %v", snap)
	}
}

// The snapshot is cumulative: a later one carries everything an earlier
// one did, plus what came after.
func TestSnapshot_Cumulative(t *testing.T) {
	r := NewRegistry()
	c := r.Counter("w17.test.n", "", "").With()
	c.Add(3)
	first := series(t, r, "w17.test.n", nil).GetIntValue()
	c.Add(4)
	second := series(t, r, "w17.test.n", nil).GetIntValue()
	if first != 3 || second != 7 {
		t.Fatalf("snapshots %d then %d", first, second)
	}
}

type recMirror struct {
	mu   sync.Mutex
	seen []string
}

func (m *recMirror) note(s string) {
	m.mu.Lock()
	m.seen = append(m.seen, s)
	m.mu.Unlock()
}

func (m *recMirror) Counter(d Desc) func(int64, []Attr) {
	return func(n int64, a []Attr) { m.note(d.Name + "/" + d.Scope + "/" + a[0].Value) }
}

func (m *recMirror) Histogram(d Desc) func(float64, []Attr) {
	return func(float64, []Attr) { m.note(d.Name) }
}

func (m *recMirror) Gauge(d Desc) func(int64, []Attr) {
	return func(int64, []Attr) { m.note(d.Name) }
}

// A mirror sees the measurements of instruments created before and after
// it was set, with the instrument's scope; unset, it sees none.
func TestMirror(t *testing.T) {
	r := NewRegistry()
	before := r.Counter("before", "", "", Scope("pkg/a"))
	m := &recMirror{}
	r.SetMirror(m)
	after := r.Counter("after", "", "", Scope("pkg/b"))
	before.Add(1, A("k", "1"))
	after.Add(1, A("k", "2"))
	r.Histogram("h", "", "", nil).Record(1)
	r.Gauge("g", "", "").Set(1)
	r.SetMirror(nil)
	before.Add(1, A("k", "3"))
	want := []string{"before/pkg/a/1", "after/pkg/b/2", "h", "g"}
	if strings.Join(m.seen, ",") != strings.Join(want, ",") {
		t.Fatalf("mirrored %v, want %v", m.seen, want)
	}
}

// RecordN hands a weighted value to the mirror once per observation, up to
// MaxMirrorRepeat: a wire weight of 2^32-1 costs the mirror 128 calls, not
// four billion, while the registry's series keep the full weight.
func TestHistogram_RecordNMirrorCapped(t *testing.T) {
	r := NewRegistry()
	m := &recMirror{}
	r.SetMirror(m)
	b := r.Histogram("w17.test.mirror", "s", "", []float64{1}).With()
	b.RecordN(0.5, 3)
	if len(m.seen) != 3 {
		t.Fatalf("mirror saw %d observations of weight 3, want 3", len(m.seen))
	}
	m.seen = nil
	const weight = 1<<32 - 1
	b.RecordN(0.5, weight)
	if len(m.seen) != MaxMirrorRepeat {
		t.Fatalf("mirror saw %d observations of weight %d, want %d", len(m.seen), weight, MaxMirrorRepeat)
	}
	if got := series(t, r, "w17.test.mirror", nil).GetHistogram().GetCount(); got != 3+weight {
		t.Fatalf("registry count %d, want %d", got, 3+weight)
	}
}

func TestPromName(t *testing.T) {
	for _, tc := range []struct {
		name, unit string
		kind       Kind
		want       string
	}{
		{"w17.sysevents.enqueued", "{event}", KindCounter, "w17_sysevents_enqueued_total"},
		{"w17.batchwrite.wait", "s", KindHistogram, "w17_batchwrite_wait_seconds"},
		{"w17.adaptive.limit", "{call}", KindGauge, "w17_adaptive_limit"},
		{"http.server.request.duration", "s", KindHistogram, "http_server_request_duration_seconds"},
		{"x.bytes", "By", KindCounter, "x_bytes_total"}, // the unit is already the last word
		{"x.size", "By", KindCounter, "x_size_bytes_total"},
		{"1weird-name", "", KindGauge, "_1weird_name"},
	} {
		if got := PromName(tc.name, tc.unit, tc.kind); got != tc.want {
			t.Errorf("PromName(%q, %q) = %q, want %q", tc.name, tc.unit, got, tc.want)
		}
	}
}

// The exposition is the Prometheus text format, byte for byte.
func TestWriteText_Golden(t *testing.T) {
	r := NewRegistry()
	r.Counter("w17.sysevents.enqueued", "{event}", "System events queued.").Add(5, A("service", "orders"))
	r.Counter("w17.sysevents.enqueued", "{event}", "").Add(2, A("service", "billing"))
	h := r.Histogram("w17.batchwrite.wait", "s", "A caller's wait\nfrom hand-in.", []float64{0.5, 1})
	h.Record(0.25, A("method", `a"b\c`))
	h.Record(2, A("method", `a"b\c`))
	r.Gauge("w17.adaptive.limit", "{call}", "").Set(8, A("name", "pool"))
	var buf bytes.Buffer
	if err := WriteText(&buf, r.Snapshot().GetSeries()); err != nil {
		t.Fatal(err)
	}
	want := `# TYPE w17_adaptive_limit gauge
w17_adaptive_limit{name="pool"} 8
# HELP w17_batchwrite_wait_seconds A caller's wait\nfrom hand-in.
# TYPE w17_batchwrite_wait_seconds histogram
w17_batchwrite_wait_seconds_bucket{method="a\"b\\c",le="0.5"} 1
w17_batchwrite_wait_seconds_bucket{method="a\"b\\c",le="1"} 1
w17_batchwrite_wait_seconds_bucket{method="a\"b\\c",le="+Inf"} 2
w17_batchwrite_wait_seconds_sum{method="a\"b\\c"} 2.25
w17_batchwrite_wait_seconds_count{method="a\"b\\c"} 2
# HELP w17_sysevents_enqueued_total System events queued.
# TYPE w17_sysevents_enqueued_total counter
w17_sysevents_enqueued_total{service="billing"} 2
w17_sysevents_enqueued_total{service="orders"} 5
`
	if got := buf.String(); got != want {
		t.Fatalf("exposition:\n%s\nwant:\n%s", got, want)
	}
}

func TestHandler(t *testing.T) {
	Default.Counter("w17.test.handler", "", "").Add(1)
	rec := httptest.NewRecorder()
	Handler().ServeHTTP(rec, httptest.NewRequest("GET", "/metrics", nil))
	if rec.Header().Get("Content-Type") != ContentType || !strings.Contains(rec.Body.String(), "w17_test_handler_total 1\n") {
		t.Fatalf("%s\n%s", rec.Header(), rec.Body)
	}
}

func equalU(a, b []uint64) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func BenchmarkBoundCounter(b *testing.B) {
	c := NewRegistry().Counter("x", "", "").With(A("k", "v"))
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			c.Add(1)
		}
	})
}

func BenchmarkBoundHistogram(b *testing.B) {
	h := NewRegistry().Histogram("x", "s", "", DurationBounds).With(A("k", "v"))
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			h.Record(0.3)
		}
	})
}

// RecordN is n observations of one value: n in its bucket and the count,
// n·v in the sum; n == 0 and NaN record nothing.
func TestHistogram_RecordN(t *testing.T) {
	r := NewRegistry()
	b := r.Histogram("w17.test.n", "s", "", []float64{0.1, 1}).With()
	b.RecordN(0.5, 10)
	b.RecordN(5, 0)
	b.RecordN(math.NaN(), 3)
	b.Record(0.05)
	hd := series(t, r, "w17.test.n", nil).GetHistogram()
	if got, want := hd.GetBucketCounts(), []uint64{1, 10, 0}; !equalU(got, want) {
		t.Fatalf("buckets %v, want %v", got, want)
	}
	if hd.GetCount() != 11 || math.Abs(hd.GetSum()-5.05) > 1e-9 {
		t.Fatalf("count %d sum %v", hd.GetCount(), hd.GetSum())
	}
}
