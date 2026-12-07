package obscore

import (
	"time"

	"github.com/getsentry/sentry-go"

	"github.com/wandering-compiler/sdk/go/core/observx/internal/coretest"
)

// The seams package observx's tests use (internal/coretest).
func init() {
	coretest.Reset = func() {
		mu.Lock()
		sentryEnabled = false
		sentryClient = nil
		debugEvents = false
		telemetryOn = false
		requestMode, requestSample = RequestDataAll, 1
		cfg = Config{}
		mu.Unlock()
		for _, l := range limiters {
			l.mu.Lock()
			l.tokens, l.last, l.suppressed, l.now = l.burst, time.Time{}, 0, time.Now
			l.mu.Unlock()
		}
	}
	coretest.SetServiceName = func(name string) {
		mu.Lock()
		cfg.ServiceName = name
		mu.Unlock()
	}
	coretest.SetDebugEvents = func(on bool) {
		mu.Lock()
		debugEvents = on
		mu.Unlock()
	}
	coretest.SetSentryBeforeSend = func(f func(*sentry.Event, *sentry.EventHint) *sentry.Event) {
		mu.Lock()
		sentryBeforeSend = f
		mu.Unlock()
	}
	coretest.SetRefusalClock = func(now func() time.Time) {
		refusalLog.mu.Lock()
		refusalLog.now = now
		refusalLog.mu.Unlock()
	}
	coretest.RequestState = func() (bool, int, float64) {
		mu.Lock()
		defer mu.Unlock()
		return debugEvents, int(requestMode), requestSample
	}
}
