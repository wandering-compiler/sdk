package obscore

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/wandering-compiler/sdk/go/internal/callmeta/callmetatest"
	"github.com/wandering-compiler/sdk/go/lib/redact"
)

// The request of these tests: a generated message whose field 7
// (default_value) the plan marks sensitive and carries the decoy.
func init() {
	redact.Register(map[string]redact.Plan{
		"google.protobuf.FieldDescriptorProto": {Skip: []protowire.Number{7}},
	})
}

func sampleRequest() *descriptorpb.FieldDescriptorProto {
	return &descriptorpb.FieldDescriptorProto{
		Name:         proto.String("Jana Nováková"),
		Number:       proto.Int32(7),
		DefaultValue: proto.String("DECOY-secret"),
	}
}

func callerCtx() context.Context {
	return callmetatest.NewIncomingContext(context.Background(), metadata.Pairs(
		"x-w17-scope-org_id", "org-42", "x-w17-scope-user_id", "u-7"))
}

func TestReportError_CarriesTheRedactedRequest(t *testing.T) {
	events := captureSentry(t)
	silenceLog(t)
	ctx := WithRequest(callerCtx(), "/acme.v1.Users/SignUp", sampleRequest())
	ReportError(ctx, errors.New("db down"))

	got := events()
	if len(got) != 1 {
		t.Fatalf("want 1 event, got %d", len(got))
	}
	e := got[0]
	for k, want := range map[string]string{"method": "/acme.v1.Users/SignUp", "org_id": "org-42", "user_id": "u-7"} {
		if e.Tags[k] != want {
			t.Errorf("tag %s = %q, want %q", k, e.Tags[k], want)
		}
	}
	rc := e.Contexts["request"]
	raw, _ := json.Marshal(rc)
	if strings.Contains(string(raw), "DECOY") {
		t.Fatalf("a sensitive value reached Sentry: %s", raw)
	}
	data, _ := rc["data"].(map[string]any)
	if data["name"] != "Jana Nováková" || data["number"] != float64(7) {
		t.Fatalf("request context lacks the plain fields: %s", raw)
	}
	if rc["type"] != "google.protobuf.FieldDescriptorProto" || rc["method"] != "/acme.v1.Users/SignUp" {
		t.Fatalf("request context: %s", raw)
	}
}

func TestReportError_ModeErrorsStillCarriesIt_ModeOffDoesNot(t *testing.T) {
	for _, c := range []struct {
		mode string
		want bool
	}{{"errors", true}, {"off", false}, {"", true}} {
		t.Run(c.mode, func(t *testing.T) {
			t.Setenv(EnvRequestData, c.mode)
			events := captureSentry(t)
			silenceLog(t)
			ReportError(WithRequest(context.Background(), "/m", sampleRequest()), errors.New("x"))
			_, has := events()[0].Contexts["request"]
			if has != c.want {
				t.Fatalf("mode %q: request context present = %v", c.mode, has)
			}
		})
	}
}

func TestReportError_WithoutSentryLogsTheRequest(t *testing.T) {
	resetForTest(t)
	buf := silenceLog(t)
	ReportError(WithRequest(context.Background(), "/acme.v1.Users/SignUp", sampleRequest()), errors.New("db down"))
	line := buf.String()
	if !strings.Contains(line, `method=/acme.v1.Users/SignUp`) || !strings.Contains(line, `"name":"Jana Nováková"`) {
		t.Fatalf("log line lacks the request: %q", line)
	}
	if strings.Contains(line, "DECOY") {
		t.Fatalf("a sensitive value reached the log: %q", line)
	}
}

func TestReportError_TypeWithoutPlanIsOmitted(t *testing.T) {
	events := captureSentry(t)
	silenceLog(t)
	ReportError(WithRequest(context.Background(), "/m", wrapperspb.String("DECOY")), errors.New("x"))
	rc := events()[0].Contexts["request"]
	raw, _ := json.Marshal(rc)
	if strings.Contains(string(raw), "DECOY") || rc["omitted"] == nil {
		t.Fatalf("a type without a plan: %s", raw)
	}
}

func TestReportError_LargeRequestIsCut(t *testing.T) {
	events := captureSentry(t)
	silenceLog(t)
	req := sampleRequest()
	req.Name = proto.String(strings.Repeat("n", 100_000))
	ReportError(WithRequest(context.Background(), "/m", req), errors.New("x"))
	rc := events()[0].Contexts["request"]
	if cut, _ := rc["truncated"].([]string); len(cut) != 1 || cut[0] != "name" {
		t.Fatalf("truncated = %v", rc["truncated"])
	}
	if n := len(rc["data"].(map[string]any)["name"].(string)); n > requestDataCeiling {
		t.Fatalf("name kept %d bytes", n)
	}
}

// The ceiling bounds the request's wire form; its JSON rendering is what
// travels (the Sentry context, the log line), and a
// string of control characters renders six bytes for each one. The rendered
// form is bounded too: past it the data is omitted, saying why.
func TestReportError_TheRenderedRequestIsBoundedToo(t *testing.T) {
	events := captureSentry(t)
	silenceLog(t)
	req := sampleRequest()
	req.Name = proto.String(strings.Repeat("\x01", 100_000))
	ReportError(WithRequest(context.Background(), "/m", req), errors.New("x"))
	rc := events()[0].Contexts["request"]
	if data, ok := rc["data"]; ok {
		b, _ := json.Marshal(data)
		if len(b) > requestDataRenderedCeiling {
			t.Fatalf("the rendered request carries %d bytes, past the %d-byte bound", len(b), requestDataRenderedCeiling)
		}
		return
	}
	if o, _ := rc["omitted"].(string); !strings.Contains(o, "larger than") {
		t.Fatalf("request context = %v, want the data within the bound or omitted saying why", rc)
	}
}

func TestRequestDataEnv(t *testing.T) {
	for _, c := range []struct {
		mode string
		ok   bool
	}{{"all", true}, {"ERRORS", true}, {"off", true}, {"", true}, {"some", false}} {
		t.Run(c.mode, func(t *testing.T) {
			resetForTest(t)
			t.Setenv(EnvRequestData, c.mode)
			err := MustInit(Config{ServiceName: "svc"})
			if (err == nil) != c.ok {
				t.Fatalf("MustInit err = %v, want ok=%v", err, c.ok)
			}
			if err != nil && !strings.Contains(err.Error(), "W17_OBSERVX_REQUEST_DATA") {
				t.Fatalf("error does not name the knob: %v", err)
			}
		})
	}
}

func TestWithRequest_OffStoresNothing(t *testing.T) {
	resetForTest(t)
	t.Setenv(EnvRequestData, "off")
	if err := MustInit(Config{ServiceName: "svc"}); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if WithRequest(ctx, "/m", sampleRequest()) != ctx {
		t.Fatal("mode off stored the request")
	}
}
