package egress

import (
	"context"
	"net/http/httptest"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/dynamicpb"

	"github.com/wandering-compiler/sdk/go/service/inprocgrpc"
)

// A client whose operation lists redirects among its outcomes
// (accept_status) and whose response declares the Location header and the
// status (EGRESS_IN_HEADER / EGRESS_IN_STATUS) on a response field.
var redirects = compile("clients/probe/probe.proto", `syntax = "proto3";
package clients.probe;
import "w17/egress.proto";
option (w17.egress_client) = {
  name: "probe"
  server_url: "https://probe.example"
  kind: EGRESS_KIND_OPENAPI
};
service ProbeApi {
  rpc Probe(ProbeRequest) returns (ProbeResponse) {
    option (w17.egress_call) = { method: "GET" path: "/" accept_status: [301, 302, 308] };
  }
  rpc Plain(ProbeRequest) returns (ProbeResponse) {
    option (w17.egress_call) = { method: "GET" path: "/plain" };
  }
}
message ProbeRequest {}
message ProbeResponse {
  int32 status = 1 [(w17.egress_field) = { name: "status" in: EGRESS_IN_STATUS }];
  string location = 2 [(w17.egress_field) = { name: "Location" in: EGRESS_IN_HEADER }];
  repeated string vary = 3 [(w17.egress_field) = { name: "Vary" in: EGRESS_IN_HEADER }];
  string title = 4 [(w17.egress_field) = { name: "title" }];
}
`)

func TestResponseMeta(t *testing.T) {
	up := &upstream{t: t, replies: []reply{
		{status: 301, body: "<html>moved</html>", header: map[string]string{"Location": "https://www.firma.example/", "Vary": "Accept"}},
		{status: 200, body: `{"title":"Firma","status":"ignored"}`, header: map[string]string{"Location": "/ignored-by-a-2xx-too"}},
		{status: 307, body: ""},
		{status: 301, body: "", header: map[string]string{"Location": "https://elsewhere.example/"}},
	}}
	srv := httptest.NewServer(up)
	t.Cleanup(srv.Close)
	dsn, err := ParseDSN(srv.URL + "?max_attempts=1")
	if err != nil {
		t.Fatal(err)
	}
	conn := inprocgrpc.New()
	svc := redirects.Services().ByName("ProbeApi")
	if err := RegisterClient(conn, svc, "", dsn); err != nil {
		t.Fatal(err)
	}
	respType := redirects.Messages().ByName("ProbeResponse")
	in := dynamicpb.NewMessage(redirects.Messages().ByName("ProbeRequest"))
	get := func(m *dynamicpb.Message, f string) protoreflect.Value {
		return m.Get(respType.Fields().ByName(protoreflect.Name(f)))
	}

	// A listed redirect is the answer: its status and headers, not followed,
	// its HTML body not decoded.
	out := dynamicpb.NewMessage(respType)
	if err := conn.Invoke(context.Background(), "/clients.probe.ProbeApi/Probe", in, out); err != nil {
		t.Fatalf("301 listed in accept_status: %v", err)
	}
	if get(out, "status").Int() != 301 || get(out, "location").String() != "https://www.firma.example/" {
		t.Errorf("status %v location %q", get(out, "status"), get(out, "location").String())
	}
	if l := get(out, "vary").List(); l.Len() != 1 || l.Get(0).String() != "Accept" {
		t.Errorf("repeated header field: %v", l)
	}
	if len(up.reqs) != 1 {
		t.Fatalf("%d requests: a redirect must not be followed", len(up.reqs))
	}

	// A 2xx decodes its body and fills the header and status fields too; a
	// body key named like a header field does not reach it.
	out = dynamicpb.NewMessage(respType)
	if err := conn.Invoke(context.Background(), "/clients.probe.ProbeApi/Probe", in, out); err != nil {
		t.Fatal(err)
	}
	if get(out, "title").String() != "Firma" || get(out, "status").Int() != 200 {
		t.Errorf("2xx: title %q status %v", get(out, "title").String(), get(out, "status"))
	}

	// A status the operation does not list is still an error.
	err = conn.Invoke(context.Background(), "/clients.probe.ProbeApi/Probe", in, dynamicpb.NewMessage(respType))
	if status.Code(err) == codes.OK {
		t.Fatal("307, not listed, answered success")
	}

	// An operation without accept_status keeps today's behaviour: a 3xx is an
	// error whose ErrorInfo carries the location.
	err = conn.Invoke(context.Background(), "/clients.probe.ProbeApi/Plain", in, dynamicpb.NewMessage(respType))
	if status.Code(err) == codes.OK {
		t.Fatal("a 301 on an operation without accept_status answered success")
	}
}
