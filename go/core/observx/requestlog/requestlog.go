// Package requestlog holds the request event stream's telemetry sink: the
// OpenTelemetry logger provider each sampled request record of the
// request stream (lib/eventlog, w17 0.2's request events) is emitted
// through. Package observx installs it when it exports to OTel; a binary
// may bring its own ([Use]).
//
// It is its own package so lib/eventlog reaches the sink through the OTel
// log API alone: code generated for w17 0.3 links eventlog (its
// system-event adapter) but never the OTel SDK.
package requestlog

import (
	"sync"

	otellog "go.opentelemetry.io/otel/log"
	lognoop "go.opentelemetry.io/otel/log/noop"

	"github.com/wandering-compiler/sdk/go/core/observx/obscore"
)

var (
	mu       sync.Mutex
	provider otellog.LoggerProvider
)

// Use makes p the request event stream's telemetry sink. nil removes it.
func Use(p otellog.LoggerProvider) {
	mu.Lock()
	defer mu.Unlock()
	provider = p
}

// Provider is the installed sink; nil when there is none.
func Provider() otellog.LoggerProvider {
	mu.Lock()
	defer mu.Unlock()
	return provider
}

// Logger is the logger the sink emits through; a no-op logger without a
// sink.
func Logger() otellog.Logger {
	if p := Provider(); p != nil {
		return p.Logger("w17.requests")
	}
	return lognoop.NewLoggerProvider().Logger("w17.requests")
}

// Sample decides, for one request, whether its record also goes to the
// telemetry backend: a sink is installed and obscore.SampleRequestData
// says yes. Without a sink it is false, so nothing is rendered for nobody.
func Sample() bool {
	return Provider() != nil && obscore.SampleRequestData()
}
