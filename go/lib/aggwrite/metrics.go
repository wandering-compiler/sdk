package aggwrite

import (
	"context"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// instruments are the OpenTelemetry metrics of one buffer, on the global
// meter provider (observx installs it; without one they cost nothing):
//
//	w17.aggwrite.rows        rows answered, by outcome (written / failed)
//	w17.aggwrite.batch.size  rows per batch written
//	w17.aggwrite.wait        a caller's wait, hand-in to answer (seconds)
//	w17.aggwrite.splits      failed statements written again in halves
//
// every one carrying `method` = `<Service>.<Method>`.
type instruments struct {
	method  metric.MeasurementOption
	ok, bad metric.MeasurementOption
	rows    metric.Int64Counter
	size    metric.Int64Histogram
	waitH   metric.Float64Histogram
	splits  metric.Int64Counter
}

func newInstruments(method string) *instruments {
	m := otel.Meter("github.com/wandering-compiler/sdk/go/lib/aggwrite")
	in := &instruments{
		method: metric.WithAttributes(attribute.String("method", method)),
		ok:     metric.WithAttributes(attribute.String("method", method), attribute.String("outcome", "written")),
		bad:    metric.WithAttributes(attribute.String("method", method), attribute.String("outcome", "failed")),
	}
	// An instrument the provider refuses is a no-op one: metrics never stop
	// a write.
	in.rows, _ = m.Int64Counter("w17.aggwrite.rows", metric.WithDescription("Rows of aggregated writes answered, by outcome."))
	in.size, _ = m.Int64Histogram("w17.aggwrite.batch.size", metric.WithDescription("Rows per aggregated batch written."))
	in.waitH, _ = m.Float64Histogram("w17.aggwrite.wait", metric.WithUnit("s"), metric.WithDescription("A caller's wait from hand-in to answer."))
	in.splits, _ = m.Int64Counter("w17.aggwrite.splits", metric.WithDescription("Failed batch statements written again in halves."))
	return in
}

func (in *instruments) row(ok bool) {
	if in == nil || in.rows == nil {
		return
	}
	if ok {
		in.rows.Add(context.Background(), 1, in.ok)
	} else {
		in.rows.Add(context.Background(), 1, in.bad)
	}
}

func (in *instruments) batch(n int) {
	if in == nil || in.size == nil {
		return
	}
	in.size.Record(context.Background(), int64(n), in.method)
}

func (in *instruments) wait(d time.Duration, ok bool) {
	if in == nil || in.waitH == nil {
		return
	}
	if ok {
		in.waitH.Record(context.Background(), d.Seconds(), in.ok)
	} else {
		in.waitH.Record(context.Background(), d.Seconds(), in.bad)
	}
}

func (in *instruments) split() {
	if in == nil || in.splits == nil {
		return
	}
	in.splits.Add(context.Background(), 1, in.method)
}
