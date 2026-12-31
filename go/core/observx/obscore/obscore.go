// Package obscore is the core of w17's observability:
// the error reports (Sentry, else a rate-limited stderr line), the
// request data a report carries, and the one Config a binary's supervisor
// initialises it from.
//
// It is what generated code reports through. The calls themselves, their
// traces and the metrics are system events (lib/sysevents); nothing here
// links an OpenTelemetry SDK.
//
// A report's trace and span ids are the system-event trace of the call
// ([tracectx.FromContext]).
//
// Breadcrumbs belong to one request: an entry point (the gRPC recovery
// interceptor, the REST recovery middleware, an MCP tool call) gives the
// request its own Sentry hub with [WithRequestScope], and [ReportEvent] /
// [ReportRefusal] add breadcrumbs only to the hub carried by their context.
// Nothing is added to the process-wide hub, so one request's breadcrumbs
// are never attached to another request's event.
//
// The log lines the package writes (the stderr fallback of [ReportError]
// and [ReportEvent], and every [ReportRefusal]) are rate-limited per
// channel; lines over the budget are counted and the count is logged with
// the next line that is written (and on [Shutdown]), so a flood of
// client-driven refusals cannot become an equal flood of log writes.
package obscore

import (
	"context"
	"errors"
	"fmt"
	"log"
	"math"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/getsentry/sentry-go"

	"github.com/wandering-compiler/sdk/go/core/tracectx"
)

// Config carries the bootstrap input for [MustInit]. Only
// ServiceName is required; everything else is opt-in.
//
// Env conventions across the project:
//
//   - W17_* envs are project-branded, cross-binary (every
//     storage + gateway binary reads the same key).
//   - <PREFIX>_* envs are per-binary (CORS / TLS / pool
//     tuning vary per deploy).
//   - OTEL_SERVICE_NAME overrides ServiceName when set, so an
//     operator re-tags a deployed binary without rebuilding it.
//   - Empty env value = unset = default behavior. Explicit
//     "0" / "false" / etc override defaults (e.g.
//     W17_SENTRY_DSN= → stderr fallback; explicit
//     CORS_MAX_AGE=0 → no Max-Age header even though the
//     default is 600s).
//   - Boolean opt-in/opt-out shape follows the feature's
//     posture, not a global polarity rule. Off-by-default
//     features use presence-of-value to enable (set CORS
//     origins → CORS active); on-by-default features use a
//     `_DISABLED=true` knob to turn off (RequestID).
//     Boolean naming within a family stays consistent
//     (CORS uses `_ALLOW_CREDENTIALS` — positive); across
//     families the shape varies for semantic readability
//     ("allow credentials" reads naturally as a positive,
//     while a disable-style knob reads naturally as a
//     negative). New env families pick whichever polarity
//     reads cleanest in isolation, then stay consistent
//     within themselves.
type Config struct {
	// ServiceName identifies the binary in Sentry as the
	// originating service. Required — MustInit returns an error
	// when empty so misconfig fails loudly at boot rather than
	// silently producing untagged reports. Convention: lowercase
	// kebab-case (`app-storage`, `billing-storage`,
	// `app-gateway-rest`).
	ServiceName string

	// ServiceVersion identifies the binary's build —
	// typically a git sha or semver. Empty leaves
	// Sentry's Release tag empty.
	ServiceVersion string

	// Environment identifies the deployment stage
	// ("prod" / "staging" / "dev"). Empty stays empty in
	// Sentry.
	Environment string

	// SentryDSN enables Sentry reporting when non-empty.
	// Format follows Sentry's standard DSN URL. Empty =
	// no Sentry; ReportError falls through to log.Printf.
	SentryDSN string
}

var (
	mu            sync.Mutex
	sentryEnabled bool
	sentryClient  *sentry.Client // the client MustInit bound; nil when off
	debugEvents   bool
	cfg           Config
)

// Test seams.
var (
	// sentryBeforeSend, when set, is installed as Sentry's BeforeSend.
	sentryBeforeSend func(*sentry.Event, *sentry.EventHint) *sentry.Event
)

// MustInit initialises observability and returns an error on bootstrap
// failure (it does not panic, despite the name) — the generated binary's
// supervisor calls it inside log.Fatal-style boot; the only valid recovery
// from a bad telemetry config is "fix the config and restart". On failure
// nothing it installed is left behind. A second call replaces the previous
// setup (useful for tests; not expected in prod) — unless a supervisor
// holds the state through [Acquire]: then it is refused with [ErrHeld],
// because replacing it would swap telemetry under components that are
// running.
func MustInit(c Config) error {
	mu.Lock()
	defer mu.Unlock()
	if holders > 0 {
		return heldError("MustInit")
	}
	return initLocked(c)
}

// initLocked is the body of [MustInit]; the caller MUST hold mu.
func initLocked(c Config) error {
	// Idempotent re-init: tear down what a previous MustInit installed
	// before replacing it, so a second call does not leak its exporters.
	sdctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	_ = shutdownLocked(sdctx)
	cancel()

	// All-or-nothing: tear down whatever was installed on any error
	// return. Runs before the deferred mu.Unlock (defers are LIFO),
	// so mu is still held for shutdownLocked.
	success := false
	defer func() {
		if !success {
			cctx, ccancel := context.WithTimeout(context.Background(), 5*time.Second)
			_ = shutdownLocked(cctx)
			ccancel()
		}
	}()

	// OTEL_SERVICE_NAME (the semconv-canonical knob) overrides the
	// codegen-baked Config value, so ops can re-tag a deployed binary
	// without rebuilding. Empty env keeps the Config value.
	if v := os.Getenv("OTEL_SERVICE_NAME"); v != "" {
		c.ServiceName = v
	}
	if c.ServiceName == "" {
		return errors.New("observx: ServiceName required")
	}

	// cfg, debugEvents and the request-data mode are staged here and
	// assigned only once every step below succeeded: a failed (re-)init
	// must not leave settings in force that it never finished applying.

	// W17_OBSERVX_DEBUG turns on the non-exception [ReportEvent] channel
	// (off by default). Off-by-default feature, so presence of a truthy
	// value enables it.
	debug := false
	switch strings.ToLower(os.Getenv("W17_OBSERVX_DEBUG")) {
	case "1", "true", "yes", "on":
		debug = true
	}

	// W17_OBSERVX_REQUEST_DATA — how far request data travels
	// (requestdata.go). A value that does not parse refuses the boot, like
	// any other bad telemetry setting.
	mode, err := readRequestDataEnv(os.Getenv)
	if err != nil {
		return err
	}

	if c.SentryDSN != "" {
		opts := sentry.ClientOptions{
			Dsn:              c.SentryDSN,
			ServerName:       c.ServiceName,
			Release:          c.ServiceVersion,
			Environment:      c.Environment,
			EnableTracing:    true,
			TracesSampleRate: 0.2,
			BeforeSend: func(e *sentry.Event, h *sentry.EventHint) *sentry.Event {
				e = readableTypes(e)
				if sentryBeforeSend != nil {
					return sentryBeforeSend(e, h)
				}
				return e
			},
		}
		if err := sentry.Init(opts); err != nil {
			return fmt.Errorf("observx: sentry init: %w", err)
		}
		sentryEnabled = true
		sentryClient = sentry.CurrentHub().Client()
	}

	cfg = c
	debugEvents = debug
	requestMode = mode
	success = true
	return nil
}

// Shutdown flushes any buffered telemetry and closes the exporters. The
// supervisor calls it on the way down so SIGTERM-graceful shutdown gives
// Sentry time to push the final batch. Returns the first error
// encountered; callers typically log + ignore (we're shutting down
// anyway).
//
// While a supervisor holds the state through [Acquire], Shutdown is
// refused with [ErrHeld] and tears nothing down; the last holder's release
// shuts down instead.
func Shutdown(ctx context.Context) error {
	mu.Lock()
	defer mu.Unlock()
	if holders > 0 {
		return heldError("Shutdown")
	}
	return shutdownLocked(ctx)
}

// sentryCloseTimeout bounds [closeSentry].
const sentryCloseTimeout = 2 * time.Second

// closeSentry closes the client, giving up on it after [sentryCloseTimeout] or
// at ctx's end. Close waits for the requests still on their way, each bounded
// only by the transport's 30 s client timeout: a Sentry server that accepts
// and never answers would hold the process that long after the flush already
// gave up. What is left behind ends with those requests.
func closeSentry(ctx context.Context, c *sentry.Client) {
	done := make(chan struct{})
	go func() {
		defer close(done)
		c.Close()
	}()
	t := time.NewTimer(sentryCloseTimeout)
	defer t.Stop()
	select {
	case <-done:
	case <-t.C:
	case <-ctx.Done():
	}
}

// shutdownLocked is the body of [Shutdown]; the caller MUST hold mu.
func shutdownLocked(ctx context.Context) error {
	var firstErr error
	if sentryEnabled {
		if !sentry.Flush(2 * time.Second) {
			firstErr = errors.New("observx: sentry flush timed out")
		}
	}
	// A client left bound on the global hub kept sending for anyone calling
	// sentry directly after Shutdown — and after a MustInit that failed
	// part-way, which is meant to install nothing.
	if sentryClient != nil {
		if sentry.CurrentHub().Client() == sentryClient {
			sentry.CurrentHub().BindClient(nil)
		}
		closeSentry(ctx, sentryClient)
		sentryClient = nil
	}
	for _, l := range limiters {
		l.flush()
	}
	sentryEnabled = false
	return firstErr
}

// Current is the Config the last successful init applied (zero before
// one, and after a failed one replaced it).
func Current() Config {
	mu.Lock()
	defer mu.Unlock()
	return cfg
}

// SentryEnabled reports whether the last init bound a Sentry client.
func SentryEnabled() bool {
	mu.Lock()
	defer mu.Unlock()
	return sentryEnabled
}

// DebugEvents reports whether W17_OBSERVX_DEBUG turned [ReportEvent] on.
func DebugEvents() bool {
	mu.Lock()
	defer mu.Unlock()
	return debugEvents
}

// scrubLog escapes CR/LF in a string before it reaches a line-oriented
// log sink, so an error value carrying attacker-influenced text cannot
// forge additional log lines (codeql go/log-injection). Used only on the
// log.Printf fallback paths; Sentry structures the value itself and
// needs no scrubbing.
func scrubLog(s string) string {
	return strings.NewReplacer("\n", `\n`, "\r", `\r`).Replace(s)
}

// traceIDs are the trace and span ids a report is tagged with: the call's
// system-event trace.
func traceIDs(ctx context.Context) (traceID, spanID string, ok bool) {
	if t, ok := tracectx.FromContext(ctx); ok && t.Valid() {
		return t.TraceIDString(), t.SpanIDString(), true
	}
	return "", "", false
}

// ReportError is the unified error-reporting entry point.
// Always:
//
//  1. Forwards to Sentry (when configured) with trace_id +
//     span_id + service tags. The ids are the call's system-event
//     trace, so devs can pivot between Sentry and the traces the
//     telemetry plugin exports.
//  2. Falls back to log.Printf when Sentry is off — dev / test
//     envs don't need anything external.
//
// nil err is a no-op; safe to defer-call.
func ReportError(ctx context.Context, err error) {
	if err == nil {
		return
	}

	// The request being served, redacted — built only now, on the error.
	req := requestReportOf(ctx)

	mu.Lock()
	enabled := sentryEnabled
	svc := cfg.ServiceName
	mu.Unlock()

	if !enabled {
		// No Sentry → log.Printf fallback. Matches
		// gox/errorx's behavior so the migration is
		// observability-equivalent without Sentry.
		suffix := ""
		if req != nil {
			suffix = req.logSuffix()
		}
		errorLog.printf("error: %s%s", scrubLog(err.Error()), scrubLog(suffix))
		return
	}

	// The request's own hub carries its breadcrumbs. Without one, a clone
	// of the process hub is used with its breadcrumbs dropped: whatever
	// sits there was not recorded for this request.
	hub := sentry.GetHubFromContext(ctx)
	ownHub := hub != nil
	if !ownHub {
		hub = sentry.CurrentHub()
	}
	hub = hub.Clone()
	hub.WithScope(func(scope *sentry.Scope) {
		if !ownHub {
			scope.ClearBreadcrumbs()
		}
		if svc != "" {
			scope.SetTag("service", svc)
		}
		if traceID, spanID, ok := traceIDs(ctx); ok {
			scope.SetTag("trace_id", traceID)
			scope.SetTag("span_id", spanID)
		}
		if req != nil {
			scope.SetTag("method", req.method)
			scope.SetContext("request", req.sentryContext())
		}
		callerTags(ctx, scope)
		hub.CaptureException(err)
	})
}

// ReportEvent records a NON-exception, debug-grade observability
// event for an expected, already-handled condition that is useful
// when triaging but is NOT a fault — e.g. a DB constraint
// violation that the gRPC layer successfully mapped to a
// user-facing InvalidArgument. Routine, user-correctable failures
// must not raise Sentry issues; that is exactly what separates them from [ReportError].
//
// Gated behind the W17_OBSERVX_DEBUG knob (off by default): these
// events are pure noise in normal operation and only wanted while
// chasing a specific issue. When off, ReportEvent is a no-op, so
// it stays cheap to leave on hot validation paths. When on it:
//
//  1. Adds a Sentry breadcrumb (never CaptureException) so the
//     context rides along with any LATER real exception on the
//     same hub, without itself raising a Sentry issue.
//  2. Falls back to a `debug:`-prefixed log.Printf when Sentry
//     is off.
//
// nil err is a no-op; safe to defer-call.
func ReportEvent(ctx context.Context, err error) {
	if err == nil {
		return
	}

	mu.Lock()
	enabled := debugEvents
	sentryOn := sentryEnabled
	mu.Unlock()

	if !enabled {
		return
	}

	if !sentryOn {
		eventLog.printf("debug: %s", scrubLog(err.Error()))
		return
	}

	addBreadcrumb(ctx, &sentry.Breadcrumb{
		Category:  "observx",
		Message:   err.Error(),
		Level:     sentry.LevelDebug,
		Timestamp: time.Now(),
	})
}

// ReportRefusal records a request the surface REFUSED — a caller without the
// permission, an input that would not parse, a scope that did not match.
//
// It sits between the other two on purpose. [ReportError] is for faults
// somebody has to look at: it raises a Sentry issue,
// which a caller sending a malformed id should never do. [ReportEvent] is for
// context worth carrying if something later goes wrong, and it is SILENT unless
// W17_OBSERVX_DEBUG is on.
//
// A refusal fits neither. It is the expected outcome of a request, so it is not
// an exception — and it is the only record of WHY the caller was turned away,
// so it must not be silent. The reason a gateway used to put "missing
// permission tasks.TaskQuery.ListTasksPaged" in the response body is that the
// body was the only place it went; routing it to a channel that is off by
// default would move that leak rather than close it, and would leave an
// operator with a 403 and no reason on either side.
//
// So: a Sentry breadcrumb (never CaptureException) and a log line — always, with no knob in front of it.
//
// nil err is a no-op; safe to defer-call.
func ReportRefusal(ctx context.Context, err error) {
	if err == nil {
		return
	}

	mu.Lock()
	sentryOn := sentryEnabled
	mu.Unlock()

	if sentryOn {
		addBreadcrumb(ctx, &sentry.Breadcrumb{
			Category:  "observx.refusal",
			Message:   err.Error(),
			Level:     sentry.LevelInfo,
			Timestamp: time.Now(),
		})
	}

	// Logged whether or not an exporter is configured: with Sentry on, a
	// breadcrumb alone is retrievable only if a LATER exception happens on
	// the same hub, and a refusal usually has no later exception. Refusals
	// are client-driven, so the line is rate-limited: over the budget it
	// is counted, and the count is logged with the next line written.
	refusalLog.printf("refused: %s", scrubLog(err.Error()))
}

// WithRequestScope gives the request carried by ctx its own Sentry hub,
// so the breadcrumbs [ReportEvent] and [ReportRefusal] record for it are
// attached to this request's events only. Entry points call it once per
// request; a ctx that already carries a hub is returned unchanged, so a
// nested entry point (an in-process call inside a gateway request) stays
// in its caller's request. Without Sentry it returns ctx unchanged.
func WithRequestScope(ctx context.Context) context.Context {
	mu.Lock()
	on := sentryEnabled
	mu.Unlock()
	if !on || sentry.HasHubOnContext(ctx) {
		return ctx
	}
	hub := sentry.CurrentHub().Clone()
	hub.Scope().ClearBreadcrumbs()
	return sentry.SetHubOnContext(ctx, hub)
}

// addBreadcrumb records b on the request's own hub. A context without one
// gets no breadcrumb: the process-wide hub is shared by every concurrent
// request, so a breadcrumb there would be attached to whichever request
// next reports an error.
func addBreadcrumb(ctx context.Context, b *sentry.Breadcrumb) {
	if hub := sentry.GetHubFromContext(ctx); hub != nil {
		hub.AddBreadcrumb(b, nil)
	}
}

// Log budgets per channel: a burst, then a steady rate. Beyond it lines
// are counted, not written.
const (
	logBurst = 50
	logRate  = 10 // lines per second
)

var (
	refusalLog = newLogLimiter("refused", logBurst, logRate)
	errorLog   = newLogLimiter("error", logBurst, logRate)
	eventLog   = newLogLimiter("debug", logBurst, logRate)
	limiters   = []*logLimiter{refusalLog, errorLog, eventLog}
)

// logLimiter is a token bucket in front of log.Printf for one channel.
type logLimiter struct {
	name  string
	burst float64
	rate  float64
	now   func() time.Time

	mu         sync.Mutex
	tokens     float64
	last       time.Time
	suppressed int
	since      time.Time
}

func newLogLimiter(name string, burst, rate float64) *logLimiter {
	return &logLimiter{name: name, burst: burst, rate: rate, tokens: burst, now: time.Now}
}

// printf writes the line when the budget allows. A line that follows
// suppressed ones is preceded by their count.
func (l *logLimiter) printf(format string, args ...any) {
	l.mu.Lock()
	now := l.now()
	if !l.last.IsZero() {
		l.tokens = math.Min(l.burst, l.tokens+now.Sub(l.last).Seconds()*l.rate)
	}
	l.last = now
	if l.tokens < 1 {
		if l.suppressed == 0 {
			l.since = now
		}
		l.suppressed++
		l.mu.Unlock()
		return
	}
	l.tokens--
	n, since := l.suppressed, l.since
	l.suppressed = 0
	l.mu.Unlock()
	if n > 0 {
		log.Printf("observx: %d %q line(s) suppressed by the log rate limit since %s", n, l.name, since.Format(time.RFC3339))
	}
	log.Printf(format, args...)
}

// flush logs the count of lines suppressed since the last written one.
func (l *logLimiter) flush() {
	l.mu.Lock()
	n, since := l.suppressed, l.since
	l.suppressed = 0
	l.mu.Unlock()
	if n > 0 {
		log.Printf("observx: %d %q line(s) suppressed by the log rate limit since %s", n, l.name, since.Format(time.RFC3339))
	}
}
