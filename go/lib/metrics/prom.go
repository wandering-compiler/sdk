package metrics

import (
	"bufio"
	"io"
	"math"
	"net/http"
	"sort"
	"strconv"
	"strings"

	"github.com/wandering-compiler/sdk/go/lib/httpheader"
	syseventspb "github.com/wandering-compiler/sdk/go/pb/w17/sysevents"
)

// ContentType is the Prometheus text exposition format's content type.
const ContentType = "text/plain; version=0.0.4; charset=utf-8"

// Handler serves the Default registry in the Prometheus text format: a
// binary's own /metrics, with no telemetry SDK.
func Handler() http.Handler { return Default.Handler() }

// Handler serves r in the Prometheus text format.
func (r *Registry) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header()[httpheader.ContentType] = []string{ContentType}
		_ = WriteText(w, r.Snapshot().GetSeries())
	})
}

// PromName is the Prometheus name of an instrument, as the OpenTelemetry
// Prometheus exporter names it: dots and other characters a Prometheus
// name cannot hold become `_`, the unit is appended as a word (s →
// _seconds, By → _bytes; an annotation like {event} adds nothing), and a
// counter ends in _total.
func PromName(name, unit string, kind Kind) string {
	n := sanitize(name, true)
	if u := unitWord(unit); u != "" && !strings.HasSuffix(n, "_"+u) {
		n += "_" + u
	}
	if kind == KindCounter && !strings.HasSuffix(n, "_total") {
		n += "_total"
	}
	return n
}

func unitWord(unit string) string {
	switch unit {
	case "":
		return ""
	case "1":
		return "ratio"
	case "s":
		return "seconds"
	case "ms":
		return "milliseconds"
	case "us":
		return "microseconds"
	case "ns":
		return "nanoseconds"
	case "By":
		return "bytes"
	}
	if strings.HasPrefix(unit, "{") {
		return ""
	}
	return sanitize(unit, false)
}

// sanitize maps a name onto [a-zA-Z_:][a-zA-Z0-9_:]* (metric) or
// [a-zA-Z_][a-zA-Z0-9_]* (label).
func sanitize(s string, metric bool) string {
	var b strings.Builder
	b.Grow(len(s))
	for i, c := range s {
		ok := c == '_' || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (metric && c == ':') || (i > 0 && c >= '0' && c <= '9')
		if ok {
			b.WriteRune(c)
		} else {
			if i == 0 && c >= '0' && c <= '9' {
				b.WriteByte('_')
				b.WriteRune(c)
				continue
			}
			b.WriteByte('_')
		}
	}
	return b.String()
}

// WriteText writes series in the Prometheus text exposition format, one
// family per Prometheus name (HELP and TYPE once), families sorted by name
// and each family's series by their labels: the same input always renders
// the same bytes.
func WriteText(w io.Writer, series []*syseventspb.MetricSeries) error {
	type family struct {
		name, help, typ string
		series          []*syseventspb.MetricSeries
	}
	fams := map[string]*family{}
	for _, s := range series {
		n := PromName(s.GetName(), s.GetUnit(), s.GetKind())
		f := fams[n]
		if f == nil {
			f = &family{name: n, help: s.GetDescription(), typ: promType(s.GetKind())}
			fams[n] = f
		}
		f.series = append(f.series, s)
	}
	names := make([]string, 0, len(fams))
	for n := range fams {
		names = append(names, n)
	}
	sort.Strings(names)
	bw := bufio.NewWriter(w)
	for _, n := range names {
		f := fams[n]
		sort.SliceStable(f.series, func(i, j int) bool {
			return labelString(f.series[i].GetAttributes(), "", "") < labelString(f.series[j].GetAttributes(), "", "")
		})
		if f.help != "" {
			_, _ = bw.WriteString("# HELP " + n + " " + escapeHelp(f.help) + "\n")
		}
		_, _ = bw.WriteString("# TYPE " + n + " " + f.typ + "\n")
		for _, s := range f.series {
			writeSeries(bw, n, s)
		}
	}
	return bw.Flush()
}

func promType(k Kind) string {
	switch k {
	case KindCounter:
		return "counter"
	case KindHistogram:
		return "histogram"
	}
	return "gauge"
}

func writeSeries(w *bufio.Writer, name string, s *syseventspb.MetricSeries) {
	attrs := s.GetAttributes()
	switch v := s.GetValue().(type) {
	case *syseventspb.MetricSeries_IntValue:
		_, _ = w.WriteString(name + labelString(attrs, "", "") + " " + strconv.FormatInt(v.IntValue, 10) + "\n")
	case *syseventspb.MetricSeries_DoubleValue:
		_, _ = w.WriteString(name + labelString(attrs, "", "") + " " + formatFloat(v.DoubleValue) + "\n")
	case *syseventspb.MetricSeries_Histogram:
		h := v.Histogram
		var cum uint64
		for i, c := range h.GetBucketCounts() {
			cum += c
			le := "+Inf"
			if i < len(h.GetBounds()) {
				le = formatFloat(h.GetBounds()[i])
			}
			_, _ = w.WriteString(name + "_bucket" + labelString(attrs, "le", le) + " " + strconv.FormatUint(cum, 10) + "\n")
		}
		_, _ = w.WriteString(name + "_sum" + labelString(attrs, "", "") + " " + formatFloat(h.GetSum()) + "\n")
		_, _ = w.WriteString(name + "_count" + labelString(attrs, "", "") + " " + strconv.FormatUint(h.GetCount(), 10) + "\n")
	}
}

// labelString renders attrs (plus extraKey=extraVal when extraKey is set)
// as `{k="v",…}`, keys sorted; "" when there are none.
func labelString(attrs map[string]string, extraKey, extraVal string) string {
	if len(attrs) == 0 && extraKey == "" {
		return ""
	}
	keys := make([]string, 0, len(attrs))
	for k := range attrs {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var b strings.Builder
	b.WriteByte('{')
	for i, k := range keys {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(sanitize(k, false) + `="` + escapeLabel(attrs[k]) + `"`)
	}
	if extraKey != "" {
		if len(keys) > 0 {
			b.WriteByte(',')
		}
		b.WriteString(extraKey + `="` + escapeLabel(extraVal) + `"`)
	}
	b.WriteByte('}')
	return b.String()
}

var (
	labelEscaper = strings.NewReplacer(`\`, `\\`, "\n", `\n`, `"`, `\"`)
	helpEscaper  = strings.NewReplacer(`\`, `\\`, "\n", `\n`)
)

func escapeLabel(s string) string { return labelEscaper.Replace(s) }
func escapeHelp(s string) string  { return helpEscaper.Replace(s) }

func formatFloat(f float64) string {
	switch {
	case math.IsInf(f, 1):
		return "+Inf"
	case math.IsInf(f, -1):
		return "-Inf"
	case math.IsNaN(f):
		return "NaN"
	}
	return strconv.FormatFloat(f, 'g', -1, 64)
}
