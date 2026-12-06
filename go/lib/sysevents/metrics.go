package sysevents

import (
	"context"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// instruments are the Recorder's own metrics, on the global meter provider
// (observx installs it; without one they cost nothing):
//
//	w17.sysevents.enqueued        events queued
//	w17.sysevents.dropped         events dropped (overload, or lost at Close)
//	w17.sysevents.batches         batches written
//	w17.sysevents.write_failures  failed batch writes (each one retried)
//
// every one carrying `service`. Kept to this file: the in-process
// aggregator that replaces the OTel meter swaps only it.
type instruments struct {
	attrs                                    metric.MeasurementOption
	enqueued, dropped, batches, writeFailure metric.Int64Counter
}

func newInstruments(service string) *instruments {
	m := otel.Meter("github.com/wandering-compiler/sdk/go/lib/sysevents")
	in := &instruments{attrs: metric.WithAttributes(attribute.String("service", service))}
	// An instrument the provider refuses is a no-op one: metrics never stop
	// a call.
	in.enqueued, _ = m.Int64Counter("w17.sysevents.enqueued", metric.WithDescription("System events queued."), metric.WithUnit("{event}"))
	in.dropped, _ = m.Int64Counter("w17.sysevents.dropped", metric.WithDescription("System events dropped under overload or lost at shutdown."), metric.WithUnit("{event}"))
	in.batches, _ = m.Int64Counter("w17.sysevents.batches", metric.WithDescription("System event batches written to the sink."), metric.WithUnit("{batch}"))
	in.writeFailure, _ = m.Int64Counter("w17.sysevents.write_failures", metric.WithDescription("Failed batch writes; each one is retried with backoff."), metric.WithUnit("{write}"))
	return in
}

func (in *instruments) add(c metric.Int64Counter, n int64) {
	if c != nil && n != 0 {
		c.Add(context.Background(), n, in.attrs)
	}
}
