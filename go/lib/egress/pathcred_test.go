package egress

import (
	"context"
	"net/http/httptest"
	"strings"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/dynamicpb"
)

// bankProto is a client of an upstream that takes a customer's token only
// in the URL path: the operations' requests have no field for it.
const bankProto = `syntax = "proto3";

package clients.bank;

import "w17/egress.proto";

option (w17.egress_client) = {
  name: "bank"
  server_url: "https://bank.example/v1"
  per_call_credential: true
  credential_path_param: "token"
};

service BankApi {
  rpc Last(LastRequest) returns (Statement) {
    option (w17.egress_call) = { method: "GET" path: "/rest/last/{token}/transactions.json" success_status: 200 };
  }
  rpc ByID(ByIDRequest) returns (Statement) {
    option (w17.egress_call) = { method: "GET" path: "/rest/by-id/{token}/{year}/{id}/transactions.json" success_status: 200 };
  }
  rpc Import(ImportRequest) returns (Statement) {
    option (w17.egress_call) = { method: "GET" path: "/rest/import" success_status: 200 };
  }
  rpc Leaky(LeakyRequest) returns (Statement) {
    option (w17.egress_call) = { method: "GET" path: "/rest/last/{token}/x" success_status: 200 };
  }
}

message LastRequest {}
message ByIDRequest {
  int32 year = 1 [(w17.egress_field) = { name: "year" in: EGRESS_IN_PATH required: true }];
  string id = 2 [(w17.egress_field) = { name: "id" in: EGRESS_IN_PATH required: true }];
}
message ImportRequest {}
message LeakyRequest {
  string token = 1 [(w17.egress_field) = { name: "token" in: EGRESS_IN_PATH required: true }];
}
message Statement {
  string id = 1 [(w17.egress_field) = { name: "id" }];
}
`

const bankPath = "/clients.bank.BankApi/"

func bankService() protoreflect.ServiceDescriptor {
	return compile("clients/bank/bank.proto", bankProto).Services().ByName("BankApi")
}

func bankMsg(t *testing.T, s protoreflect.ServiceDescriptor, method, js string) (*dynamicpb.Message, *dynamicpb.Message) {
	t.Helper()
	m := s.Methods().ByName(protoreflect.Name(method))
	return msgOf(t, s, method, js), dynamicpb.NewMessage(m.Output())
}

// The key fills its path parameter, escaped as one segment; the span and the
// error carry the template, never the key.
func TestPerCallCredential_InThePath(t *testing.T) {
	up := &upstream{t: t, replies: []reply{
		{status: 200, body: `{"id":"s1"}`},
		{status: 200, body: `{"id":"s2"}`},
		{status: 500, body: `{"error":"boom"}`},
	}}
	srv := httptest.NewServer(up)
	defer srv.Close()
	s := bankService()
	conn, err := register(t, s, srv.URL+"/v1?auth=api_key&key=per_call&in=path&key_name=token")
	if err != nil {
		t.Fatal(err)
	}
	cred := APIKey("tok/secret 1")
	call := Bind(conn, nil, &cred)

	in, out := bankMsg(t, s, "Last", `{}`)
	if err := call.Invoke(context.Background(), bankPath+"Last", in, out); err != nil {
		t.Fatal(err)
	}
	if got := up.reqs[0].URL.EscapedPath(); got != "/v1/rest/last/tok%2Fsecret%201/transactions.json" {
		t.Errorf("path = %q", got)
	}
	if up.reqs[0].URL.RawQuery != "" || up.reqs[0].Header.Get("X-API-Key") != "" {
		t.Errorf("the key also went elsewhere: query %q, header %q", up.reqs[0].URL.RawQuery, up.reqs[0].Header.Get("X-API-Key"))
	}

	in, out = bankMsg(t, s, "ByID", `{"year":2026,"id":"7"}`)
	if err := call.Invoke(context.Background(), bankPath+"ByID", in, out); err != nil {
		t.Fatal(err)
	}
	if got := up.reqs[1].URL.Path; got != "/v1/rest/by-id/tok/secret 1/2026/7/transactions.json" {
		t.Errorf("path = %q", got)
	}

	// An upstream failure names the operation, not the URL with the key.
	in, out = bankMsg(t, s, "Last", `{}`)
	err = call.Invoke(context.Background(), bankPath+"Last", in, out)
	if err == nil || strings.Contains(err.Error(), "tok") {
		t.Errorf("failure: %v", err)
	}

	// An operation whose path has no {token}, or whose request sets it
	// itself, is refused before anything is sent.
	n := len(up.reqs)
	in, out = bankMsg(t, s, "Import", `{}`)
	if err := call.Invoke(context.Background(), bankPath+"Import", in, out); status.Code(err) != codes.InvalidArgument || !strings.Contains(err.Error(), "{token}") {
		t.Errorf("no {token} in the path: %v", err)
	}
	in, out = bankMsg(t, s, "Leaky", `{"token":"in-a-field"}`)
	if err := call.Invoke(context.Background(), bankPath+"Leaky", in, out); status.Code(err) != codes.InvalidArgument || !strings.Contains(err.Error(), "must not set it") {
		t.Errorf("a request field for the credential: %v", err)
	}
	// And without a credential the call is refused as for any per-call client.
	in, out = bankMsg(t, s, "Last", `{}`)
	if err := conn.Invoke(context.Background(), bankPath+"Last", in, out); status.Code(err) != codes.FailedPrecondition {
		t.Errorf("no credential: %v", err)
	}
	if len(up.reqs) != n {
		t.Errorf("%d requests sent by refused calls", len(up.reqs)-n)
	}
}

func TestPerCallCredential_InThePathMustMatchTheDSN(t *testing.T) {
	s := bankService()
	for dsn, want := range map[string]string{
		"https://x.example?auth=api_key&key=per_call&in=path&key_name=tok":    "key_name=token",
		"https://x.example?auth=api_key&key=per_call&in=query&key_name=token": "in=path",
		"https://x.example?auth=bearer&token=per_call":                        "in=path",
	} {
		if _, err := register(t, s, dsn); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%q: err = %v, want %q", dsn, err, want)
		}
	}
	// A client that does not take the key in the path refuses a DSN that
	// puts it there.
	if _, err := register(t, shopWith(t, "per_call_credential: true"), "https://x.example?auth=api_key&key=per_call&in=path&key_name=token"); err == nil || !strings.Contains(err.Error(), "--per-call-credential-in-path token") {
		t.Errorf("shop + in=path: %v", err)
	}
	for dsn, want := range map[string]string{
		"https://x.example?auth=api_key&key=per_call&in=path":         "needs key_name=",
		"https://x.example?auth=api_key&key=k&in=path&key_name=token": "key=per_call",
		"https://x.example?auth=api_key&key=k&in=body":                "header, query or path",
	} {
		if _, err := ParseDSN(dsn); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("ParseDSN(%q) = %v, want %q", dsn, err, want)
		}
	}
}

// A per-call credential is the caller's: the upstream refusing it is theirs to
// act on, not our failure. 401 answers INVALID_ARGUMENT and 403
// PERMISSION_DENIED, never UNAUTHENTICATED (to a client, its own session with
// us). The reason keeps the upstream's status, which UpstreamStatus reads. A
// client with its own credential still codes them INTERNAL
// (TestCall_ErrorMapping).
func TestPerCallCredential_RefusedIsTheCallers(t *testing.T) {
	for _, tc := range []struct {
		status int
		want   codes.Code
	}{
		{401, codes.InvalidArgument},
		{403, codes.PermissionDenied},
	} {
		up := &upstream{t: t, replies: []reply{{status: tc.status, body: `{"error":"bad token"}`}}}
		srv := httptest.NewServer(up)
		s := bankService()
		conn, err := register(t, s, srv.URL+"/v1?auth=api_key&key=per_call&in=path&key_name=token")
		if err != nil {
			t.Fatal(err)
		}
		cred := APIKey("revoked")
		in, out := bankMsg(t, s, "Last", `{}`)
		err = Bind(conn, nil, &cred).Invoke(context.Background(), bankPath+"Last", in, out)
		srv.Close()
		if status.Code(err) != tc.want {
			t.Errorf("HTTP %d: %v, want %v", tc.status, status.Code(err), tc.want)
		}
		if got, ok := UpstreamStatus(err); !ok || got != tc.status {
			t.Errorf("HTTP %d: UpstreamStatus = %d, %v", tc.status, got, ok)
		}
		if strings.Contains(err.Error(), "revoked") {
			t.Errorf("the credential leaked into the error: %v", err)
		}
	}
	if _, ok := UpstreamStatus(status.Error(codes.Internal, "not an egress error")); ok {
		t.Error("UpstreamStatus read a status from an error without one")
	}
	if _, ok := UpstreamStatus(nil); ok {
		t.Error("UpstreamStatus read a status from nil")
	}
}
