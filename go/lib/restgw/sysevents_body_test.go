package restgw_test

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/descriptorpb"

	"github.com/wandering-compiler/sdk/go/lib/redact"
	"github.com/wandering-compiler/sdk/go/lib/restgw"
	"github.com/wandering-compiler/sdk/go/lib/sysevents"
	syseventspb "github.com/wandering-compiler/sdk/go/pb/w17/sysevents"
)

type keptBatches struct {
	mu sync.Mutex
	bs []*syseventspb.SystemEvents
}

func (k *keptBatches) Write(_ context.Context, b *syseventspb.SystemEvents) error {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.bs = append(k.bs, proto.Clone(b).(*syseventspb.SystemEvents))
	return nil
}

// recordedResponse serves one REST call that records its response through
// the system-events middleware; the handler writes resp with write. It
// returns the body the client got and the response the event recorded.
func recordedResponse(t *testing.T, resp proto.Message, accept string, write func(http.ResponseWriter, *http.Request)) (body, recorded []byte) {
	t.Helper()
	var k keptBatches
	r := sysevents.New(sysevents.Config{Service: "gw", Sink: &k})
	// An edge call keeps its bodies only for a purpose that reads them.
	m := &sysevents.Method{FullMethod: "/pkg.Svc/Get", Response: true, Purposes: []sysevents.Purpose{sysevents.PurposeAudit}}
	h := r.HTTPMiddleware(sysevents.HTTPOptions{Origin: sysevents.OriginREST})(http.HandlerFunc(func(w http.ResponseWriter, hr *http.Request) {
		c := sysevents.CallFrom(hr.Context())
		c.Describe(m)
		c.SetResult(resp, nil)
		write(w, hr)
	}))
	req := httptest.NewRequest(http.MethodGet, "/x", nil)
	req.Header.Set("Accept", accept)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if err := r.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(k.bs) != 1 || len(k.bs[0].GetEvents()) != 1 {
		t.Fatalf("batches %v", k.bs)
	}
	return w.Body.Bytes(), k.bs[0].GetEvents()[0].GetResponse()
}

// A protobuf body is handed to the request's system event: recorded as sent
// when nothing in it is sensitive, encoded through the plan when something
// is; a filtered body records the copy the client got. A JSON body is never
// taken for the encoding.
func TestWriteResponse_HandsTheProtobufBodyToTheSystemEvent(t *testing.T) {
	// FieldDescriptorProto: name 1, number 3, default_value 7 (sensitive here).
	redact.Register(map[string]redact.Plan{"google.protobuf.FieldDescriptorProto": {Skip: []protowire.Number{7}}})
	// extendee (2) is declared after number (3): the body (number order)
	// and the plan's encoding (declaration order) differ in bytes, so the
	// body recorded as sent is told from one encoded again.
	clean := &descriptorpb.FieldDescriptorProto{Name: proto.String("id"), Number: proto.Int32(1), Extendee: proto.String(".pkg.Base")}
	body, rec := recordedResponse(t, clean, restgw.MIMEProtobuf, func(w http.ResponseWriter, r *http.Request) {
		restgw.WriteResponse(w, http.StatusOK, clean, r)
	})
	if planned, _, _ := redact.Default.Append(nil, clean, 0); bytes.Equal(planned, body) {
		t.Fatal("the plan's encoding is the body's bytes: reuse cannot be told")
	}
	if !bytes.Equal(rec, body) {
		t.Fatalf("clean body: recorded %q, sent %q", rec, body)
	}

	withSecret := &descriptorpb.FieldDescriptorProto{Name: proto.String("id"), DefaultValue: proto.String("SECRET-default")}
	body, rec = recordedResponse(t, withSecret, restgw.MIMEProtobuf, func(w http.ResponseWriter, r *http.Request) {
		restgw.WriteResponse(w, http.StatusOK, withSecret, r)
	})
	if !bytes.Contains(body, []byte("SECRET-default")) || bytes.Contains(rec, []byte("SECRET-default")) {
		t.Fatalf("sensitive body: sent %q, recorded %q", body, rec)
	}
	want, _, _ := redact.Default.Append(nil, withSecret, 0)
	if !bytes.Equal(rec, want) {
		t.Fatalf("sensitive body: recorded %q, want the plan's %q", rec, want)
	}

	body, rec = recordedResponse(t, clean, restgw.MIMEProtobuf, func(w http.ResponseWriter, r *http.Request) {
		restgw.WriteResponseFiltered(w, http.StatusOK, clean, []string{"number"}, r)
	})
	var got descriptorpb.FieldDescriptorProto
	if err := proto.Unmarshal(rec, &got); err != nil || !bytes.Equal(rec, body) || got.Number != nil {
		t.Fatalf("filtered body: recorded %v (%q), sent %q", &got, rec, body)
	}

	body, rec = recordedResponse(t, clean, "application/json", func(w http.ResponseWriter, r *http.Request) {
		restgw.WriteResponse(w, http.StatusOK, clean, r)
	})
	if bytes.Equal(rec, body) || proto.Unmarshal(rec, &got) != nil || got.GetNumber() != 1 {
		t.Fatalf("JSON body: recorded %q, sent %q", rec, body)
	}
}
