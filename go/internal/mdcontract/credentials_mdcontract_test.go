package mdcontract_test

// Security report 01a280aa-0c17: no gateway surface hands a backend the
// end client's credential or a transport key the client (or the gateway's
// own hop) wrote. Every surface is tried with every credential and
// transport key a client can send, through configuration that names them
// where it can (a propagation list, a rename, a default stamp, an MCP
// forward list), delivered in-process and over a real wire.
//
// Over the wire the backend's OWN transport adds :authority, content-type
// and user-agent; those must be the transport's values (the dialed target,
// grpc-go's agent), never the client's.

import (
	"context"
	"net/http"
	"net/http/httptest"
	"regexp"
	"testing"

	mcpgo "github.com/mark3labs/mcp-go/mcp"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/wandering-compiler/sdk/go/lib/mcp"
	"github.com/wandering-compiler/sdk/go/lib/restgw"
)

// credentialKeys are the keys that carry a caller's credential.
var credentialKeys = []string{"authorization", "proxy-authorization", "cookie", "set-cookie", "dpop", "x-w17-credential", "grpcgateway-authorization", "grpcgateway-cookie"}

// clientTransportKeys are transport keys a client (or a hop) could put in
// front of a backend; a backend's own wire transport writes the first
// three itself.
var clientTransportKeys = []string{":authority", ":path", ":method", ":scheme", "content-type", "user-agent", "te", "host", "grpc-timeout", "grpc-encoding"}

// assertNoClientCredentialOrTransport fails when the backend's incoming
// metadata carries any credential key, or a transport key with a value the
// backend's own transport did not write.
func assertNoClientCredentialOrTransport(t *testing.T, trName string, in metadata.MD) {
	t.Helper()
	for _, k := range credentialKeys {
		if v := in[k]; len(v) > 0 {
			t.Errorf("credential %s reached the backend: %q", k, v)
		}
	}
	grpcAgent := regexp.MustCompile(`^grpc-go/[0-9.]+$`)
	for _, k := range clientTransportKeys {
		v := in[k]
		if len(v) == 0 {
			continue
		}
		if trName != "wire" {
			t.Errorf("transport key %s reached an in-process backend: %q", k, v)
			continue
		}
		switch {
		case k == ":authority" && len(v) == 1 && v[0] == "mdcontract":
		case k == "content-type" && len(v) == 1 && v[0] == "application/grpc":
		case k == "user-agent" && len(v) == 1 && grpcAgent.MatchString(v[0]):
		default:
			t.Errorf("transport key %s reached the backend with a value its transport did not write: %q", k, v)
		}
	}
}

// The public rpc surface: a client sending every credential and transport
// key it can set (grpc-go lets a client prepend its user-agent).
func TestSecurity_RPCForwardsNoCredentialOrTransportKey(t *testing.T) {
	for _, auth := range []*rpcAuth{nil, {raw: authResp("u-1"), scopes: map[string]string{"org_id": "o1"}}} {
		for _, b := range both(t) {
			t.Run(b.tr.name, func(t *testing.T) {
				gw := edgeWire(t, func(ctx context.Context) error { return callEcho(ctx, b.tr.cc) }, rpcSurface(auth))
				ctx := metadata.AppendToOutgoingContext(context.Background(),
					"authorization", "Bearer t",
					"proxy-authorization", "Basic cDpx",
					"cookie", "session=s",
					"set-cookie", "a=b",
					"dpop", "eyJ.proof.sig",
					"x-w17-credential", "cap",
					"grpcgateway-authorization", "Bearer g",
					"te", "trailers",
					"host", "evil.example.com",
					"content-type", "application/grpc+evil",
					"user-agent", "evil-agent/1",
					"x-custom", "kept",
				)
				if err := callEcho(ctx, gw.cc); err != nil {
					t.Fatal(err)
				}
				o := b.rec.last(t)
				assertNoClientCredentialOrTransport(t, b.tr.name, o.in)
				if got := o.in["x-custom"]; len(got) != 1 || got[0] != "kept" {
					t.Errorf("x-custom = %q, want the client's custom value", got)
				}
			})
		}
	}
}

// The REST gateway: every credential and transport header named in the
// propagation list, as a rename's source and target and as a default
// stamp, on a request carrying all of them.
func TestSecurity_RESTForwardsNoCredentialOrTransportKey(t *testing.T) {
	for _, b := range both(t) {
		t.Run(b.tr.name, func(t *testing.T) {
			g := &gateway{
				userData:  authResp("u-1"),
				propagate: []string{"Authorization", "Proxy-Authorization", "Cookie", "Set-Cookie", "DPoP", "X-W17-Credential", "Grpcgateway-Authorization", "Content-Type", "TE", "Grpc-Timeout", "Host", "User-Agent", "X-Custom"},
				renames: []restgw.HeaderRenameRule{
					{HTTP: "Authorization", Metadata: "x-token"},
					{HTTP: "Cookie", Metadata: "x-cookie-copy"},
					{HTTP: "X-Source", Metadata: "authorization"},
					{HTTP: "X-Source", Metadata: "content-type"},
				},
				defaults: []restgw.DefaultMetadataStamp{
					{Key: "authorization", Value: "Bearer constant"},
					{Key: "te", Value: "trailers"},
				},
				bindings: []binding{{header: "X-Custom", key: "x-bound"}},
			}
			r := httptest.NewRequest("POST", "http://api.example.com/v1/x", nil)
			r.Header.Set("Authorization", "Bearer t")
			r.Header.Set("Proxy-Authorization", "Basic cDpx")
			r.Header.Set("Cookie", "session=s")
			r.Header.Set("Set-Cookie", "a=b")
			r.Header.Set("DPoP", "eyJ.proof.sig")
			r.Header.Set("X-W17-Credential", "cap")
			r.Header.Set("Grpcgateway-Authorization", "Bearer g")
			r.Header.Set("Content-Type", "application/json")
			r.Header.Set("TE", "trailers")
			r.Header.Set("Grpc-Timeout", "1S")
			r.Header.Set("User-Agent", "probe/1")
			r.Header.Set("X-Source", "s")
			r.Header.Set("X-Custom", "c")
			g.serve(t, b.tr.cc, r)
			o := b.rec.last(t)
			assertNoClientCredentialOrTransport(t, b.tr.name, o.in)
			for _, k := range []string{"x-token", "x-cookie-copy"} {
				if v := o.in[k]; len(v) != 0 {
					t.Errorf("a credential renamed to %s reached the backend: %q", k, v)
				}
			}
			// What may pass does: the client's agent and host under the
			// gateway's own keys, a custom header and its binding.
			for k, want := range map[string]string{"x-forwarded-user-agent": "probe/1", "x-forwarded-host": "api.example.com", "x-custom": "c", "x-bound": "c"} {
				if v := o.in[k]; len(v) != 1 || v[0] != want {
					t.Errorf("%s = %q, want %q", k, v, want)
				}
			}
		})
	}
}

// The MCP transport: a forward list naming every credential and transport
// key, over HTTP (headers) and stdio (environment).
func TestSecurity_MCPForwardsNoCredentialOrTransportKey(t *testing.T) {
	forward := []string{"Authorization", "Proxy-Authorization", "Cookie", "DPoP", "X-W17-Credential", "Content-Type", "TE", "User-Agent", "Host", "X-Tenant"}
	t.Setenv("MDCONTRACT_AUTHORIZATION", "Bearer env")
	t.Setenv("MDCONTRACT_COOKIE", "session=env")
	t.Setenv("MDCONTRACT_DPOP", "eyJ.env.sig")
	t.Setenv("MDCONTRACT_CONTENT_TYPE", "text/evil")
	t.Setenv("MDCONTRACT_USER_AGENT", "evil-agent/1")
	t.Setenv("MDCONTRACT_X_TENANT", "t-9")
	for _, b := range both(t) {
		t.Run(b.tr.name, func(t *testing.T) {
			s := mcpServer(forward, authResp("u-7"), map[string]string{"org_id": "o7"}, nil, "")
			req := mcpgo.CallToolRequest{}
			req.Params.Name = "echo"
			_, err := s.CallUnary(context.Background(), req, new(wrapperspb.StringValue),
				func(ctx context.Context, m proto.Message) (proto.Message, error) {
					return wrapperspb.String("ok"), callEcho(ctx, b.tr.cc)
				})
			if err != nil {
				t.Fatal(err)
			}
			o := b.rec.last(t)
			assertNoClientCredentialOrTransport(t, b.tr.name, o.in)
			if v := o.in["x-tenant"]; len(v) != 1 || v[0] != "t-9" {
				t.Errorf("x-tenant = %q", v)
			}
		})
	}
	// Over HTTP: the forward function on its own, as the transport calls it.
	h := http.Header{}
	for _, k := range forward {
		h.Set(k, "client-"+k)
	}
	md, err := mcp.DefaultAuthFunc(forward...)(context.Background(), mcp.ConnectionInfo{HTTPHeaders: h})
	if err != nil {
		t.Fatal(err)
	}
	assertNoClientCredentialOrTransport(t, "inproc", md)
	if v := md["x-tenant"]; len(v) != 1 || v[0] != "client-X-Tenant" {
		t.Errorf("x-tenant = %q", v)
	}
}

// Report 01a280aa-0c94, item 4: a single-valued header the gateway reads
// into metadata, sent more than once, refuses the request with a detail
// naming the header — through the propagation list, a rename's source and
// a header binding; the backend is never called. A list-valued header
// (Accept-Language, X-Forwarded-For, Baggage, Tracestate) on several lines
// is read as before.
func TestREST_RepeatedSingleValuedHeaderRefused(t *testing.T) {
	cases := []struct {
		name   string
		g      *gateway
		header string
	}{
		{"propagation", &gateway{propagate: []string{"W17-Org"}}, "W17-Org"},
		{"default propagation", &gateway{propagate: defaultPropagation}, "Traceparent"},
		{"rename source", &gateway{renames: []restgw.HeaderRenameRule{{HTTP: "X-Format-Locale", Metadata: "w17-format-locale"}}}, "X-Format-Locale"},
		{"header binding", &gateway{bindings: []binding{{header: "X-Org-Header", key: "w17-org"}}}, "X-Org-Header"},
	}
	for _, c := range cases {
		rec := &recorder{}
		tr := inproc(t, rec.handle)
		t.Run(c.name, func(t *testing.T) {
			r := httptest.NewRequest("GET", "http://x/", nil)
			r.Header.Add(c.header, "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01")
			r.Header.Add(c.header, "00-0af7651916cd43dd8448eb211c80319c-00f067aa0ba902b7-01")
			var callErr error
			rw := httptest.NewRecorder()
			c.g.handler(tr.cc, &callErr).ServeHTTP(rw, r)
			if rw.Code != http.StatusBadRequest {
				t.Fatalf("status %d, want 400: %s", rw.Code, rw.Body.String())
			}
			body := rw.Body.String()
			for _, want := range []string{`"code":"INVALID_ARGUMENT"`, `"field":"` + c.header + `"`, `"code":"` + restgw.CodeRepeatedHeader + `"`} {
				if !regexp.MustCompile(regexp.QuoteMeta(want)).MatchString(body) {
					t.Errorf("body %s lacks %s", body, want)
				}
			}
			rec.mu.Lock()
			n := len(rec.seen)
			rec.mu.Unlock()
			if n != 0 {
				t.Errorf("the backend was called %d times", n)
			}
		})
	}
	t.Run("list-valued headers pass", func(t *testing.T) {
		for _, b := range both(t) {
			t.Run(b.tr.name, func(t *testing.T) {
				g := &gateway{
					propagate: []string{"Baggage", "Tracestate", "X-Forwarded-For"},
					renames:   []restgw.HeaderRenameRule{{HTTP: "Accept-Language", Metadata: "w17-language"}},
				}
				r := httptest.NewRequest("GET", "http://x/", nil)
				r.Header.Add("Accept-Language", "de")
				r.Header.Add("Accept-Language", "cs;q=0.5")
				r.Header.Add("Baggage", "a=1")
				r.Header.Add("Baggage", "b=2")
				r.Header.Add("Tracestate", "k=v")
				r.Header.Add("Tracestate", "l=w")
				g.serve(t, b.tr.cc, r)
				in := withoutWireKeys(t, b.tr.name, b.rec.last(t).in)
				for k, want := range map[string]string{"w17-language": "de", "baggage": "a=1", "tracestate": "k=v"} {
					if v := in[k]; len(v) != 1 || v[0] != want {
						t.Errorf("%s = %q, want %q (the first line, as before)", k, v, want)
					}
				}
			})
		}
	})
}

// The rpc surface refuses a single-valued value a client may state (its
// organization, its traceparent, its request id) sent twice; its language
// (last wins, as everywhere) and a custom key keep their values.
func TestRPC_RepeatedSingleValuedKeyRefused(t *testing.T) {
	for _, k := range []string{"w17-org", "traceparent", "x-request-id"} {
		rec := &recorder{}
		tr := inproc(t, rec.handle)
		t.Run(k, func(t *testing.T) {
			gw := edgeWire(t, func(ctx context.Context) error { return callEcho(ctx, tr.cc) }, rpcSurface(nil))
			ctx := metadata.AppendToOutgoingContext(context.Background(), k, "a", k, "b")
			err := callEcho(ctx, gw.cc)
			if status.Code(err) != codes.InvalidArgument || !regexp.MustCompile(regexp.QuoteMeta(k)).MatchString(status.Convert(err).Message()) {
				t.Fatalf("err = %v, want INVALID_ARGUMENT naming %s", err, k)
			}
			if len(rec.seen) != 0 {
				t.Error("the backend was called")
			}
		})
	}
	rec := &recorder{}
	tr := inproc(t, rec.handle)
	gw := edgeWire(t, func(ctx context.Context) error { return callEcho(ctx, tr.cc) }, rpcSurface(nil))
	ctx := metadata.AppendToOutgoingContext(context.Background(), "w17-language", "de", "w17-language", "cs", "x-custom", "1", "x-custom", "2")
	if err := callEcho(ctx, gw.cc); err != nil {
		t.Fatal(err)
	}
	o := rec.last(t)
	if o.r.Locale != "cs" || len(o.in["x-custom"]) != 2 {
		t.Errorf("locale %q, x-custom %q", o.r.Locale, o.in["x-custom"])
	}
}
