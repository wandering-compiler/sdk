// Package obscore is the OpenTelemetry-free core of w17's observability:
// the error reports (Sentry, else a rate-limited stderr line), the
// request data a report carries, and the one Config a binary's supervisor
// initialises it from.
//
// It is what code generated for w17 0.3 and later reports through: those
// binaries record their calls as system events (lib/sysevents) and link
// no OpenTelemetry SDK. Package observx (core/observx) is this package
// plus the OpenTelemetry setup that code generated for w17 0.2 and older
// relies on — its traces, metrics and request logs: importing observx
// installs that setup here ([SetTelemetry]), and every name of this
// package is also observx's.
//
// A report's trace and span ids are the system-event trace of the call
// ([tracectx.FromContext]); with the OpenTelemetry setup installed and no
// such trace, the active OTel span's.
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
	"github.com/wandering-compiler/sdk/go/internal/otelhook"
)

// Config carries the bootstrap input for [MustInit]. Only
// ServiceName is required; everything else is opt-in. The OTel fields
// (OTelEndpoint, OTelTLS, SampleRate, EnableMetrics, ConfigAttrs) take
// effect only with package observx linked (code generated for w17 0.2 and
// older); otherwise they are carried and ignored.
//
// Env conventions across the project:
//
//   - W17_* envs are project-branded, cross-binary (every
//     storage + gateway binary reads the same key).
//   - <PREFIX>_* envs are per-binary (CORS / TLS / pool
//     tuning vary per deploy).
//   - SDK-canonical envs (OTEL_SERVICE_NAME,
//     OTEL_EXPORTER_OTLP_ENDPOINT) override the
//     corresponding Config fields when set, so k8s OTel-
//     operator-injected envs Just Work without the operator
//     having to set both forms.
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
	// ServiceName identifies the binary in Sentry +
	// OTel as the originating service. Required —
	// MustInit returns an error when empty so misconfig
	// fails loudly at boot rather than silently producing
	// untagged telemetry. Convention: lowercase
	// kebab-case (`app-storage`, `billing-storage`,
	// `app-gateway-rest`).
	ServiceName string

	// ServiceVersion identifies the binary's build —
	// typically a git sha or semver. Empty leaves OTel
	// resource attribute unset; Sentry's Release tag also
	// stays empty (you can configure it via the env after).
	ServiceVersion string

	// Environment identifies the deployment stage
	// ("prod" / "staging" / "dev"). Empty stays empty in
	// both Sentry + OTel resource.
	Environment string

	// SentryDSN enables Sentry reporting when non-empty.
	// Format follows Sentry's standard DSN URL. Empty =
	// no Sentry; ReportError falls through to log.Printf.
	SentryDSN string

	// OTelEndpoint enables OTLP/gRPC trace export when
	// non-empty. Standard OTel collector endpoint shape
	// (`localhost:4317`, `otel-collector:4317`). Empty =
	// no OTel export; ctx-attached spans still work via
	// the global TracerProvider's noop default — handlers
	// can still call `tracer.Start(ctx, ...)` without
	// erroring; spans simply aren't exported anywhere.
	OTelEndpoint string

	// OTelTLS is the transport security of the OTLP export.
	// Empty falls back to the W17_OTEL_TLS env var; both empty
	// means "follow the internal mesh": the exporter dials TLS
	// exactly when a w17 client would (W17_INTERNAL_TLS on or
	// terminated), with the same CA and client pair, and
	// plaintext only when the mesh switch is off.
	//
	//   - "on" / "true" / "1" / "yes": TLS whatever the mesh
	//     switch says (W17_INTERNAL_TLS_CA and the client pair
	//     are used when set, else the system roots).
	//   - "off" / "false" / "0" / "no": plaintext, the explicit
	//     operator opt-out. With the mesh switch on this is
	//     logged as a warning at init.
	//
	// Any other value fails [MustInit]. Span status descriptions
	// carry error text, so telemetry travels with the same
	// protection as the traffic it describes.
	OTelTLS string

	// SampleRate is the OTel trace sample rate for traces
	// this service starts (0..1). 0 (default) → 1.0 (100%
	// sampling) when OTel is enabled; explicitly set to a
	// fraction for prod where full sampling is too noisy. A
	// request that arrives with a sampling decision from its
	// caller keeps that decision (parent-based), so a trace
	// is not cut into pieces by services with different
	// rates. A value outside 0..1 (or NaN) fails [MustInit].
	// Sentry's TracesSampleRate stays at gox/sentryx's
	// default 0.2 (Sentry has its own pricing-driven
	// sampling story).
	SampleRate float64

	// EnableMetrics turns on a Prometheus MeterProvider
	// alongside the trace TracerProvider. Gateways set this
	// true so otelhttp's auto-instrumentation pipes
	// `http.server.request.duration` etc into a Prom
	// registry that restgw.MountMetricsListener exposes on
	// /metrics. Storage binaries leave it false — they
	// don't run an HTTP listener for /metrics today.
	//
	// Independent of OTelEndpoint — metrics can be on
	// without an OTLP trace exporter (Prom-only deploys),
	// or both, or neither.
	EnableMetrics bool

	// ConfigAttrs is the binary's declared env-var surface,
	// published as OTel resource attributes so a deployed
	// binary's configuration is inspectable from the trace
	// backend. Generated `main.go` builds this from the same
	// lock env declaration the typed EnvConfig comes from.
	//
	// Each non-secret attr with a non-empty value becomes a
	// resource attribute keyed `w17.config.<lower(key)>`. Attrs
	// flagged Secret are dropped ENTIRELY — the value never
	// enters the attribute slice — so a secret cannot leak into
	// telemetry by construction. See [ConfigAttr].
	ConfigAttrs []ConfigAttr
}

// ConfigAttr is one declared env var the binary may publish as an
// OTel resource attribute. The Secret flag is authoritative: a
// secret attr is excluded from export regardless of its Value.
type ConfigAttr struct {
	// Key is the env var name (e.g. "APP_FEATURE_FLAG"). Exported
	// lowercased under the `w17.config.` namespace.
	Key string
	// Value is the resolved env value. Empty values are skipped.
	Value string
	// Secret, when true, drops this attr from the exported set —
	// the value is never added as a resource attribute.
	Secret bool
}

var (
	mu            sync.Mutex
	sentryEnabled bool
	sentryClient  *sentry.Client // the client MustInit bound; nil when off
	debugEvents   bool
	cfg           Config
	// telemetryOn: the installed Telemetry's Init succeeded and its
	// Shutdown is owed.
	telemetryOn bool
)

// EnvOTelTLS is the env fallback for [Config.OTelTLS].
const EnvOTelTLS = "W17_OTEL_TLS"

// Test seams.
var (
	// sentryBeforeSend, when set, is installed as Sentry's BeforeSend.
	sentryBeforeSend func(*sentry.Event, *sentry.EventHint) *sentry.Event
)

// Telemetry is the OpenTelemetry setup package observx installs
// ([SetTelemetry]): the trace, metric and log providers [MustInit] starts
// and [Shutdown] flushes, and the span a report annotates. Its methods
// are called with this package's lock held, except the span ones.
type Telemetry interface {
	// Init starts the providers c asks for; requestLogs: request records
	// go to the telemetry backend too (request data mode all, sampled
	// above 0). It returns c as it applied it (the endpoint and transport
	// it resolved). On error it leaves nothing running.
	Init(c Config, requestLogs bool) (Config, error)
	// Shutdown flushes and stops what Init started.
	Shutdown(ctx context.Context) error
	// SpanError marks the active span failed with err and adds the
	// request data event (request; nil when there is none).
	SpanError(ctx context.Context, err error, request []otelhook.KV)
	// SpanEvent adds an event to the active span; never marks it failed.
	SpanEvent(ctx context.Context, name, message string)
	// SpanIDs are the active span's trace and span ids in hex.
	SpanIDs(ctx context.Context) (traceID, spanID string, ok bool)
}

var telemetry Telemetry

// SetTelemetry installs the OpenTelemetry setup; package observx calls it
// from its init. nil removes it. Not for a running process: call it before
// MustInit.
func SetTelemetry(t Telemetry) {
	mu.Lock()
	defer mu.Unlock()
	telemetry = t
}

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

	// All-or-nothing: a step below can fail after Sentry or the OTel
	// providers are installed; tear down whatever was installed on any
	// error return. Runs before the deferred mu.Unlock (defers are LIFO),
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
	if math.IsNaN(c.SampleRate) || c.SampleRate < 0 || c.SampleRate > 1 {
		return fmt.Errorf("observx: SampleRate %v is outside 0..1 (0 means sample every trace)", c.SampleRate)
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

	// W17_OBSERVX_REQUEST_DATA / _SAMPLE — how far request data travels
	// (requestdata.go). A value that does not parse refuses the boot, like
	// any other bad telemetry setting.
	mode, sample, err := readRequestDataEnv(os.Getenv)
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

	// The OpenTelemetry providers, when package observx is linked (code
	// generated for w17 0.2 and older). Without it the OTel fields of c
	// are not used: telemetry is system events.
	if telemetry != nil {
		applied, err := telemetry.Init(c, mode == RequestDataAll && sample > 0)
		if err != nil {
			return err
		}
		telemetryOn = true
		c = applied
	}
	cfg = c
	debugEvents = debug
	requestMode, requestSample = mode, sample
	success = true
	return nil
}

// Shutdown flushes any buffered telemetry and closes the exporters. The
// supervisor calls it on the way down so SIGTERM-graceful shutdown gives
// Sentry (and OTel) time to push the final batch. Returns the first error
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

// shutdownLocked is the body of [Shutdown]; the caller MUST hold mu.
func shutdownLocked(ctx context.Context) error {
	var firstErr error
	if telemetryOn && telemetry != nil {
		firstErr = telemetry.Shutdown(ctx)
	}
	telemetryOn = false
	if sentryEnabled {
		if !sentry.Flush(2*time.Second) && firstErr == nil {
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
		sentryClient.Close()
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
// log.Printf fallback paths; the Sentry and OTel sinks structure the value
// themselves and need no scrubbing.
func scrubLog(s string) string {
	return strings.NewReplacer("\n", `\n`, "\r", `\r`).Replace(s)
}

// traceIDs are the trace and span ids a report is tagged with: the call's
// system-event trace, else the active OTel span's (with the OTel setup
// installed).
func traceIDs(ctx context.Context) (traceID, spanID string, ok bool) {
	if t, ok := tracectx.FromContext(ctx); ok && t.Valid() {
		return t.TraceIDString(), t.SpanIDString(), true
	}
	if t := currentTelemetry(); t != nil {
		return t.SpanIDs(ctx)
	}
	return "", "", false
}

func currentTelemetry() Telemetry {
	mu.Lock()
	defer mu.Unlock()
	return telemetry
}

// ReportError is the unified error-reporting entry point.
// Always:
//
//  1. Attaches the err to the OTel active span (if any) via
//     RecordError + SetStatus(Error) so the trace shows the
//     failed call with the error attached.
//  2. Forwards to Sentry (when configured) with trace_id +
//     span_id + service tags as breadcrumb context. The
//     Sentry event references the OTel trace so devs can
//     pivot between the two tools.
//  3. Falls back to log.Printf when neither Sentry nor OTel
//     is configured — dev / test envs don't need anything
//     external.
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
	tel := telemetry
	mu.Unlock()

	if tel != nil {
		var attrs []otelhook.KV
		if req != nil {
			attrs = req.spanAttrs()
		}
		tel.SpanError(ctx, err, attrs)
	}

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
// must not raise Sentry issues nor mark the OTel span failed; that
// is exactly what separates them from [ReportError].
//
// Gated behind the W17_OBSERVX_DEBUG knob (off by default): these
// events are pure noise in normal operation and only wanted while
// chasing a specific issue. When off, ReportEvent is a no-op, so
// it stays cheap to leave on hot validation paths. When on it:
//
//  1. Adds an OTel span EVENT (never SetStatus(Error)) so the
//     trace records the condition without marking the span failed.
//  2. Adds a Sentry breadcrumb (never CaptureException) so the
//     context rides along with any LATER real exception on the
//     same hub, without itself raising a Sentry issue.
//  3. Falls back to a `debug:`-prefixed log.Printf when neither
//     exporter is configured.
//
// nil err is a no-op; safe to defer-call.
func ReportEvent(ctx context.Context, err error) {
	if err == nil {
		return
	}

	mu.Lock()
	enabled := debugEvents
	sentryOn := sentryEnabled
	tel := telemetry
	mu.Unlock()

	if !enabled {
		return
	}

	if tel != nil {
		// Span EVENT only — deliberately NOT SetStatus(Error), the span
		// stays successful; we just annotate it with the handled
		// condition.
		tel.SpanEvent(ctx, "observx.event", err.Error())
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
// somebody has to look at: it marks the span failed and raises a Sentry issue,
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
// So: span EVENT (never SetStatus(Error)), Sentry breadcrumb (never
// CaptureException), and a log line — always, with no knob in front of it.
//
// nil err is a no-op; safe to defer-call.
func ReportRefusal(ctx context.Context, err error) {
	if err == nil {
		return
	}

	mu.Lock()
	sentryOn := sentryEnabled
	tel := telemetry
	mu.Unlock()

	if tel != nil {
		tel.SpanEvent(ctx, "observx.refusal", err.Error())
	}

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
