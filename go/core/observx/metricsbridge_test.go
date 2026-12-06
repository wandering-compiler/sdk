package observx

import (
	"context"
	"testing"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/wandering-compiler/sdk/go/lib/metrics"
)

// The 0.2 path: the runtime's in-process instruments reach the OTel meter
// provider observx installs — same name, unit, description, scope and
// attributes as when the packages recorded on the meter directly — also
// for an instrument created before the mirror was installed.
func TestMetricsBridge_MirrorsOntoTheOTelMeter(t *testing.T) {
	early := metrics.Default.Counter("w17.bridgetest.early", "{event}", "Created before the provider.", metrics.Scope("example/early"))
	reader := sdkmetric.NewManualReader()
	prev := otel.GetMeterProvider()
	otel.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))
	t.Cleanup(func() { otel.SetMeterProvider(prev) })
	// The global provider delegates its instruments once, to the first
	// provider set; other tests in this binary set one already, so the
	// mirror is installed again (what observx's init does in a binary,
	// before MustInit sets the only provider).
	metrics.Default.SetMirror(otelMirror{})

	early.Add(2, metrics.A("service", "orders"))
	h := metrics.Default.Histogram("w17.bridgetest.wait", "s", "A wait.", metrics.DurationBounds, metrics.Scope("example/late"))
	h.Record(0.3, metrics.A("method", "M"))
	ih := metrics.Default.Histogram("w17.bridgetest.size", "", "A size.", nil, metrics.Integer(), metrics.Scope("example/late"))
	ih.Record(4)
	metrics.Default.Gauge("w17.bridgetest.limit", "{call}", "A limit.", metrics.Scope("example/late")).Set(9, metrics.A("name", "pool"))

	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatal(err)
	}
	got := map[string]metricdata.Metrics{}
	scopes := map[string]string{}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			got[m.Name] = m
			scopes[m.Name] = sm.Scope.Name
		}
	}
	c, ok := got["w17.bridgetest.early"]
	if !ok || c.Unit != "{event}" || c.Description != "Created before the provider." || scopes[c.Name] != "example/early" {
		t.Fatalf("counter: %+v (scope %q)", c, scopes[c.Name])
	}
	dp := c.Data.(metricdata.Sum[int64]).DataPoints[0]
	if v, _ := dp.Attributes.Value(attribute.Key("service")); dp.Value != 2 || v.AsString() != "orders" {
		t.Fatalf("counter point: %+v", dp)
	}
	if hm := got["w17.bridgetest.wait"]; hm.Unit != "s" || hm.Data.(metricdata.Histogram[float64]).DataPoints[0].Count != 1 {
		t.Fatalf("histogram: %+v", hm)
	}
	if im := got["w17.bridgetest.size"]; im.Data.(metricdata.Histogram[int64]).DataPoints[0].Sum != 4 {
		t.Fatalf("integer histogram: %+v", im)
	}
	if g := got["w17.bridgetest.limit"]; g.Data.(metricdata.Gauge[int64]).DataPoints[0].Value != 9 {
		t.Fatalf("gauge: %+v", g)
	}
}
