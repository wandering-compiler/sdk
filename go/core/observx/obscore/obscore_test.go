package obscore

import (
	"bytes"
	"context"
	"errors"
	"log"
	"strings"
	"testing"
	"time"

	"github.com/getsentry/sentry-go"
)

// resetForTest puts the package's state back to before any init (Sentry
// unbound, the request-data mode all, the log limiters full), so tests
// don't pollute each other.
func resetForTest(t *testing.T) {
	t.Helper()
	mu.Lock()
	sentryEnabled = false
	sentryClient = nil
	debugEvents = false
	requestMode = RequestDataAll
	cfg = Config{}
	mu.Unlock()
	for _, l := range limiters {
		l.mu.Lock()
		l.tokens, l.last, l.suppressed, l.now = l.burst, time.Time{}, 0, time.Now
		l.mu.Unlock()
	}
}

func setSentryBeforeSend(f func(*sentry.Event, *sentry.EventHint) *sentry.Event) {
	mu.Lock()
	sentryBeforeSend = f
	mu.Unlock()
}

func setRefusalClock(now func() time.Time) {
	refusalLog.mu.Lock()
	refusalLog.now = now
	refusalLog.mu.Unlock()
}

func TestMustInit_ServiceNameRequired(t *testing.T) {
	resetForTest(t)
	if err := MustInit(Config{}); err == nil {
		t.Error("empty ServiceName should fail")
	}
}

func TestMustInit_NoExporters_OK(t *testing.T) {
	resetForTest(t)
	if err := MustInit(Config{ServiceName: "test-service"}); err != nil {
		t.Fatalf("init: %v", err)
	}
	defer func() { _ = Shutdown(context.Background()) }()
}

func TestReportError_NilNoOp(t *testing.T) {
	resetForTest(t)
	_ = MustInit(Config{ServiceName: "test"})
	defer func() { _ = Shutdown(context.Background()) }()
	// Capture log to confirm no output for nil err.
	var buf bytes.Buffer
	original := log.Writer()
	log.SetOutput(&buf)
	defer log.SetOutput(original)
	ReportError(context.Background(), nil)
	if buf.Len() != 0 {
		t.Errorf("nil err should be no-op; got log: %q", buf.String())
	}
}

func TestReportError_StderrFallback(t *testing.T) {
	resetForTest(t)
	_ = MustInit(Config{ServiceName: "test"})
	defer func() { _ = Shutdown(context.Background()) }()

	var buf bytes.Buffer
	original := log.Writer()
	log.SetOutput(&buf)
	defer log.SetOutput(original)

	ReportError(context.Background(), errors.New("boom"))
	if !strings.Contains(buf.String(), "boom") {
		t.Errorf("stderr fallback should log err: %q", buf.String())
	}
}

// ReportEvent is the non-exception channel for
// handled, user-correctable conditions. It is gated behind
// W17_OBSERVX_DEBUG and is a no-op when the knob is off.
func TestReportEvent_OffByDefault_NoOp(t *testing.T) {
	resetForTest(t)
	_ = MustInit(Config{ServiceName: "test"}) // W17_OBSERVX_DEBUG unset → off
	defer func() { _ = Shutdown(context.Background()) }()

	var buf bytes.Buffer
	original := log.Writer()
	log.SetOutput(&buf)
	defer log.SetOutput(original)

	ReportEvent(context.Background(), errors.New("mapped constraint"))
	if buf.Len() != 0 {
		t.Errorf("debug events off by default should be a no-op; got log: %q", buf.String())
	}
}

// With the debug knob on, ReportEvent surfaces via the log
// fallback (no Sentry configured) — and crucially uses a
// `debug:` prefix, NOT the exception-level `error:` prefix.
func TestReportEvent_DebugKnob_StderrFallback(t *testing.T) {
	resetForTest(t)
	t.Setenv("W17_OBSERVX_DEBUG", "1")
	_ = MustInit(Config{ServiceName: "test"})
	defer func() { _ = Shutdown(context.Background()) }()

	var buf bytes.Buffer
	original := log.Writer()
	log.SetOutput(&buf)
	defer log.SetOutput(original)

	ReportEvent(context.Background(), errors.New("dup email"))
	out := buf.String()
	if !strings.Contains(out, "dup email") {
		t.Errorf("debug fallback should log the event: %q", out)
	}
	if strings.Contains(out, "error:") {
		t.Errorf("debug event must not use the exception-level prefix: %q", out)
	}
}

// OTEL_SERVICE_NAME overrides
// Config.ServiceName.
func TestMustInit_OTelServiceNameOverride(t *testing.T) {
	resetForTest(t)
	t.Setenv("OTEL_SERVICE_NAME", "tagged-canary")
	if err := MustInit(Config{ServiceName: "default-name"}); err != nil {
		t.Fatalf("init: %v", err)
	}
	defer func() { _ = Shutdown(context.Background()) }()
	if Current().ServiceName != "tagged-canary" {
		t.Errorf("ServiceName = %q, want OTEL_SERVICE_NAME override", Current().ServiceName)
	}
}

// An empty OTEL_SERVICE_NAME keeps
// the Config value (no spurious blanks).
func TestMustInit_OTelServiceNameEmptyKeepsConfig(t *testing.T) {
	resetForTest(t)
	t.Setenv("OTEL_SERVICE_NAME", "")
	if err := MustInit(Config{ServiceName: "kept-name"}); err != nil {
		t.Fatalf("init: %v", err)
	}
	defer func() { _ = Shutdown(context.Background()) }()
	if Current().ServiceName != "kept-name" {
		t.Errorf("ServiceName = %q, want kept-name", Current().ServiceName)
	}
}

func TestShutdown_NilSafe(t *testing.T) {
	resetForTest(t)
	// Shutdown without prior Init should not panic.
	if err := Shutdown(context.Background()); err != nil {
		t.Errorf("nil-state shutdown should be no-op; got %v", err)
	}
}

// The stderr fallback writes one line per error: CR and LF inside the error
// text are escaped, so a caller-influenced message cannot forge a second
// log line.
func TestReportError_StderrFallbackEscapesLineBreaks(t *testing.T) {
	resetForTest(t)
	_ = MustInit(Config{ServiceName: "test"})
	defer func() { _ = Shutdown(context.Background()) }()
	var buf bytes.Buffer
	original := log.Writer()
	log.SetOutput(&buf)
	defer log.SetOutput(original)

	ReportError(context.Background(), errors.New("first\nforged: admin logged in\r\nthird"))
	out := strings.TrimSuffix(buf.String(), "\n")
	if strings.ContainsAny(out, "\r\n") {
		t.Fatalf("the error text broke the log line: %q", buf.String())
	}
	if !strings.Contains(out, `first\nforged: admin logged in\r\nthird`) {
		t.Errorf("line breaks not escaped visibly: %q", out)
	}
}
