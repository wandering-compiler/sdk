package mdcontract_test

// The system events: the call-scoped keys a recording edge writes
// (traceparent, w17-origins) and the metadata a recorded backend call keeps
// in its event.

import (
	"context"
	"reflect"
	"testing"
	"time"

	"google.golang.org/grpc/metadata"

	"github.com/wandering-compiler/sdk/go/lib/sysevents"
)

// fullEventMetadata is the event metadata a recording backend keeps for
// fullRequest through fullGateway: the filtered set (credentials such as
// stripe-signature and x-brevo-webhook-token dropped), one value per key —
// the first of a gateway-owned key, the last non-blank of any other.
var fullEventMetadata = map[string]string{
	"baggage":                 "a=1",
	"traceparent":             "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01",
	"tracestate":              "k=v",
	"w17-format-locale":       "fr-FR",
	"w17-label-org":           "o1",
	"w17-language":            "cs",
	"w17-org":                 "o9",
	"x-forwarded-for":         "198.51.100.7",
	"x-forwarded-host":        "tenant.example.com",
	"x-forwarded-user-agent":  "probe/1",
	"x-request-id":            "req-abc-123",
	"x-w17-audience":          "client",
	"x-w17-client-addr":       "198.51.100.7",
	"x-w17-data-scope":        "owner",
	"x-w17-device":            "dev-1",
	"x-w17-host":              "tenant.example.com",
	"x-w17-membership-kinds":  "client,staff",
	"x-w17-org-from":          "host,header",
	"x-w17-paging-boundaries": "EgIIBw",
	"x-w17-paging-limit":      "20",
	"x-w17-paging-total":      "99",
	"x-w17-principal-kind":    "web",
	"x-w17-rest-prefix":       "/client/v1",
	"x-w17-scope-long":        "a,b,c,d,e,f,g,h,i,j,k,l,m,n,o,p",
	"x-w17-scope-org_id":      "o1",
	"x-w17-scope-user_id":     "u-1",
	"x-w17-user":              "EgN1LTE=",
}

// closeRecorder flushes rec.
func closeRecorder(t *testing.T, rec *sysevents.Recorder) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := rec.Close(ctx); err != nil {
		t.Fatal(err)
	}
}

// A backend's recorded call keeps the filtered metadata it received, the
// same whatever the topology. Deliberate change (report 01a280aa-0c94,
// item 2): over the wire the event used to ALSO carry grpc-go's transport
// keys (:authority, content-type, user-agent), so the event of one call
// differed by deployment; the transport's keys are never event metadata.
func TestSysevents_RecordedCallKeepsFilteredMetadata(t *testing.T) {
	for _, mk := range []func(*testing.T, echoHandler, ...grpcUnary) transport{inproc, wire} {
		rec, sink := newSysevents(t, sysevents.OriginStorage)
		rc := &recorder{}
		tr := mk(t, rc.handle, rec.UnaryServerInterceptor())
		t.Run(tr.name, func(t *testing.T) {
			fullGateway().serve(t, tr.cc, fullRequest())
			closeRecorder(t, rec)
			evs := sink.events()
			if len(evs) != 1 {
				t.Fatalf("%d events, want 1", len(evs))
			}
			want := map[string]string{}
			for k, v := range fullEventMetadata {
				want[k] = v
			}
			if got := evs[0].GetMetadata(); !reflect.DeepEqual(got, want) {
				t.Errorf("event metadata:\n got %v\nwant %v", got, want)
			}
		})
	}
}

// A recording REST edge names its own span in the backend call's
// traceparent (the client's trace id, a new parent span id, the client's
// flags) instead of forwarding the client's header, and starts the call
// chain: w17-origins "rest" (a client's own w17-origins never survives).
// Every other key is what the edge-less gateway sends.
func TestSysevents_EdgeWritesTraceparentAndOrigins(t *testing.T) {
	for _, b := range both(t) {
		t.Run(b.tr.name, func(t *testing.T) {
			rec, _ := newSysevents(t, sysevents.OriginREST)
			g := fullGateway()
			g.sysevents = rec
			g.serve(t, b.tr.cc, fullRequest())
			in := withoutWireKeys(t, b.tr.name, b.rec.last(t).in)
			tp := in["traceparent"]
			if len(tp) != 1 {
				t.Fatalf("traceparent = %q, want one value", tp)
			}
			trace, span := splitTraceparent(t, tp[0])
			if trace != "0af7651916cd43dd8448eb211c80319c" {
				t.Errorf("trace id = %s, want the client's", trace)
			}
			if span == "b7ad6b7169203331" {
				t.Errorf("parent span is the client's; want the edge's own")
			}
			if tp[0][len(tp[0])-2:] != "01" {
				t.Errorf("flags of %q, want the client's 01", tp[0])
			}
			want := metadata.MD{}
			for k, v := range fullWant {
				want[k] = v
			}
			want["traceparent"] = tp
			want["w17-origins"] = []string{"rest"}
			assertMD(t, "backend incoming", in, want)
		})
	}
}

// Without a client traceparent the edge starts a trace of its own.
func TestSysevents_EdgeStartsATraceWhenTheClientSentNone(t *testing.T) {
	for _, b := range both(t) {
		t.Run(b.tr.name, func(t *testing.T) {
			rec, _ := newSysevents(t, sysevents.OriginREST)
			g := &gateway{propagate: defaultPropagation, sysevents: rec}
			r := fullRequest()
			r.Header.Del("Traceparent")
			g.serve(t, b.tr.cc, r)
			in := withoutWireKeys(t, b.tr.name, b.rec.last(t).in)
			if tp := in["traceparent"]; len(tp) != 1 {
				t.Fatalf("traceparent = %q", tp)
			} else {
				splitTraceparent(t, tp[0])
			}
			delete(in, "traceparent")
			assertMD(t, "backend incoming", in, metadata.MD{
				"baggage":           {"a=1"},
				"tracestate":        {"k=v"},
				"x-w17-client-addr": {"10.1.2.3"},
				"w17-origins":       {"rest"},
				"x-request-id":      {"req-abc-123"},
			})
		})
	}
}
