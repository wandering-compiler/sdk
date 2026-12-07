package sysevents

import (
	"github.com/wandering-compiler/sdk/go/lib/metrics"
)

// The Recorder's own metrics, on the process registry (metrics.Default),
// every one carrying `service`:
//
//	w17.sysevents.enqueued        events queued
//	w17.sysevents.dropped         events dropped (overload, or lost at Close)
//	w17.sysevents.batches         batches written
//	w17.sysevents.write_failures  failed batch writes (each one retried)
const metricsScope = "github.com/wandering-compiler/sdk/go/lib/sysevents"

var (
	enqueuedC      = metrics.Default.Counter("w17.sysevents.enqueued", "{event}", "System events queued.", metrics.Scope(metricsScope))
	droppedC       = metrics.Default.Counter("w17.sysevents.dropped", "{event}", "System events dropped under overload or lost at shutdown.", metrics.Scope(metricsScope))
	batchesC       = metrics.Default.Counter("w17.sysevents.batches", "{batch}", "System event batches written to the sink.", metrics.Scope(metricsScope))
	writeFailuresC = metrics.Default.Counter("w17.sysevents.write_failures", "{write}", "Failed batch writes; each one is retried with backoff.", metrics.Scope(metricsScope))
)

// instruments are one Recorder's series, bound to its service.
type instruments struct {
	enqueued, dropped, batches, writeFailure *metrics.BoundCounter
}

func newInstruments(service string) *instruments {
	s := metrics.A("service", service)
	return &instruments{
		enqueued:     enqueuedC.With(s),
		dropped:      droppedC.With(s),
		batches:      batchesC.With(s),
		writeFailure: writeFailuresC.With(s),
	}
}

func (in *instruments) add(c *metrics.BoundCounter, n int64) {
	if n != 0 {
		c.Add(n)
	}
}
