// Package coretest reaches into obscore's state for the tests of observx,
// which is built on it: obscore sets these from its init. Not for
// production code.
package coretest

import (
	"time"

	"github.com/getsentry/sentry-go"
)

// The seams; obscore sets every one.
var (
	// Reset puts obscore's state back to before any init (Sentry unbound,
	// the request-data mode all, the log limiters full).
	Reset func()
	// SetServiceName sets the applied Config's service name without an
	// init.
	SetServiceName func(string)
	// SetDebugEvents switches the ReportEvent channel without an init.
	SetDebugEvents func(bool)
	// SetSentryBeforeSend installs f as Sentry's BeforeSend at the next
	// init; nil removes it.
	SetSentryBeforeSend func(f func(*sentry.Event, *sentry.EventHint) *sentry.Event)
	// SetRefusalClock sets the refusal log limiter's clock.
	SetRefusalClock func(func() time.Time)
	// RequestState is the debug switch and the request-data mode and
	// sample in force.
	RequestState func() (debug bool, mode int, sample float64)
)
