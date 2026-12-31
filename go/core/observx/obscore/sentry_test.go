package obscore

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/getsentry/sentry-go"

	"github.com/wandering-compiler/sdk/go/core/tracectx"
)

// fakeDSN is a syntactically valid Sentry DSN. sentry.Init accepts it and
// buffers events on an async transport, so no network traffic occurs in tests.
const fakeDSN = "https://abc123@127.0.0.1/1"

// TestMustInit_SentryInitError — a malformed DSN makes sentry.Init fail, which
// MustInit surfaces as an error.
func TestMustInit_SentryInitError(t *testing.T) {
	resetForTest(t)
	if err := MustInit(Config{ServiceName: "svc", SentryDSN: "://not-a-valid-dsn"}); err == nil {
		t.Fatal("want error for a malformed Sentry DSN")
	}
}

// A failed (re-)init leaves the settings it read unapplied: the process
// configuration, the debug-event switch and the request-data mode stay what
// the last successful init set. They used to be assigned before the steps
// that can fail, so a failed re-init left the new mode and service name in
// force.
func TestMustInit_AFailedReinitLeavesTheSettingsUnapplied(t *testing.T) {
	resetForTest(t)
	if err := MustInit(Config{ServiceName: "first"}); err != nil {
		t.Fatal(err)
	}

	t.Setenv("W17_OBSERVX_DEBUG", "1")
	t.Setenv("W17_OBSERVX_REQUEST_DATA", "off")
	if err := MustInit(Config{ServiceName: "second", SentryDSN: "://not-a-valid-dsn"}); err == nil {
		t.Fatal("want an error for a malformed Sentry DSN")
	}
	if got := Current().ServiceName; got != "first" {
		t.Errorf("cfg.ServiceName = %q after a failed init, want the last successful one's", got)
	}
	if DebugEvents() {
		t.Error("a failed init switched the debug events on")
	}
	if m := RequestData(); m != RequestDataAll {
		t.Errorf("request data = %v after a failed init, want all", m)
	}
}

// Shutdown takes the Sentry client it installed off the global hub: nothing keeps reporting after it.
func TestShutdown_UnbindsTheSentryClient(t *testing.T) {
	resetForTest(t)
	if err := MustInit(Config{ServiceName: "svc", SentryDSN: fakeDSN}); err != nil {
		t.Fatal(err)
	}
	if sentry.CurrentHub().Client() == nil {
		t.Fatal("MustInit installed no Sentry client")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_ = Shutdown(ctx)
	if sentry.CurrentHub().Client() != nil {
		t.Error("the Sentry client is still bound after Shutdown")
	}
}

// A Sentry event of a call is tagged with the call's system-event trace.
func TestReportError_TagsTheCallsTrace(t *testing.T) {
	events := captureSentry(t)
	silenceLog(t)
	tr := tracectx.New("")
	ReportError(tracectx.NewContext(context.Background(), tr), errors.New("kaboom"))
	ReportError(context.Background(), errors.New("no call"))
	got := events()
	if len(got) != 2 {
		t.Fatalf("want 2 events, got %d", len(got))
	}
	if got[0].Tags["trace_id"] != tr.TraceIDString() || got[0].Tags["span_id"] != tr.SpanIDString() {
		t.Errorf("tags = %v, want the call's trace %s/%s", got[0].Tags, tr.TraceIDString(), tr.SpanIDString())
	}
	if _, ok := got[1].Tags["trace_id"]; ok {
		t.Errorf("an event outside a call is tagged with a trace: %v", got[1].Tags)
	}
}

// With the debug knob on, a handled condition is a breadcrumb of the
// request's later fault, never an issue of its own.
func TestReportEvent_SentryBreadcrumb(t *testing.T) {
	t.Setenv("W17_OBSERVX_DEBUG", "true")
	events := captureSentry(t)
	silenceLog(t)
	ctx := WithRequestScope(context.Background())
	ReportEvent(ctx, errors.New("handled-condition"))
	if n := len(events()); n != 0 {
		t.Fatalf("ReportEvent raised %d event(s)", n)
	}
	ReportError(ctx, errors.New("fault"))
	if got := events(); len(got) != 1 || breadcrumbText(got[0]) != "handled-condition\n" {
		t.Errorf("the fault's event lacks the breadcrumb: %+v", got)
	}
}
