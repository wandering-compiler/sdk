package mdcontract_test

import (
	"context"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"

	"github.com/wandering-compiler/sdk/go/internal/callmeta/callmetatest"
	"github.com/wandering-compiler/sdk/go/lib/principal"
	"github.com/wandering-compiler/sdk/go/lib/reqmd"
)

// rpcAuth is what the rpc surface's authentication answered; nil = the
// method excludes auth.
type rpcAuth struct {
	raw       []byte
	scopes    map[string]string
	labels    map[string]string
	dataScope string
}

// rpcSurface is the generated public rpc transport's unary interceptor, as
// gateway.ftmpl emits it today (auth branch, no DPoP): the call keeps its
// backend metadata in the library (reqmd.Begin), the client's metadata is
// sanitized (principal.SanitizeGatewayMD), the verified principal is SET
// over it, and the result goes on both sides (principal.WithGatewayMD).
func rpcSurface(auth *rpcAuth) grpcUnary {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		ctx = reqmd.Begin(ctx)
		if err := principal.RefuseRepeatedClientMD(ctx); err != nil {
			return nil, err
		}
		md := principal.SanitizeGatewayMD(ctx)
		if auth != nil {
			md.Set("x-w17-user", userEnc(auth.raw))
			for name, val := range auth.scopes {
				md.Set("x-w17-scope-"+name, val)
			}
			if auth.dataScope != "" {
				md.Set("x-w17-data-scope", auth.dataScope)
			}
			for name, val := range auth.labels {
				if val == "" {
					continue
				}
				md.Set("w17-label-"+name, val)
			}
		}
		return handler(principal.WithGatewayMD(ctx, md), req)
	}
}

// rpcClientMD is a public rpc client's metadata: forgeries of every
// gateway-owned key (one scope and one label the auth answer does not
// carry), the transaction keys, a grpc-gateway header, a key sent twice in
// two spellings, a credential, a language and a traceparent.
func rpcClientMD() context.Context {
	return metadata.AppendToOutgoingContext(context.Background(),
		"x-w17-user", "spoofed",
		"x-w17-scope-org_id", "evil",
		"x-w17-scope-only_client", "evil",
		"x-w17-data-scope", "all",
		"x-w17-device", "dev-evil",
		"w17-label-org", "evil",
		"w17-label-none", "evil",
		"w17-tx-id", "tx-evil",
		"w17-conn-id", "c-evil",
		"w17-origins", "evil",
		"grpcgateway-cookie", "c=1",
		"X-Custom", "a",
		"x-custom", "b",
		"authorization", "Bearer t",
		"w17-language", "de",
		"traceparent", "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01",
	)
}

// rpcClientKept is what the edge accepts of rpcClientMD, parsed as
// untrusted input (principal.SanitizeGatewayMD): the values a client may
// state (its language, its trace context) and its custom keys.
//
// Deliberate change (TODO #1): the client's credential (authorization) and
// the gateway hop's own transport keys (:authority, content-type,
// user-agent) used to be forwarded to the backend as metadata — the
// sanitized copy was the hop's whole incoming metadata minus the
// gateway-owned namespaces. They are no longer: a credential is the
// gateway's to verify, never the backend's to read, and the transport keys
// are the transport's (over the wire the backend's transport writes its
// own).
var rpcClientKept = metadata.MD{
	"traceparent":  {"00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"},
	"w17-language": {"de"},
	"x-custom":     {"a", "b"},
}

// The public rpc surface forwards what it accepts of the client's metadata
// to the backend and trusts none of the gateway-owned keys a client sent:
// each is dropped before the verified principal is set, so a scope or label
// the auth answer omits is ABSENT (not the client's), and the transaction
// keys never pass. Neither do the client's credential nor the hop's
// transport keys (see rpcClientKept).
func TestRPC_ClientMetadataSanitizedThenStamped(t *testing.T) {
	auth := &rpcAuth{
		raw:       authResp("u-1"),
		scopes:    map[string]string{"org_id": "o1", "empty": ""},
		labels:    map[string]string{"org": "o1", "none": ""},
		dataScope: "org",
	}
	for _, b := range both(t) {
		t.Run(b.tr.name, func(t *testing.T) {
			gw := edgeWire(t, func(ctx context.Context) error { return callEcho(ctx, b.tr.cc) }, rpcSurface(auth))
			if err := callEcho(rpcClientMD(), gw.cc); err != nil {
				t.Fatal(err)
			}
			o := b.rec.last(t)
			want := rpcClientKept.Copy()
			if b.tr.name == "wire" {
				// The backend's own transport writes these.
				for _, k := range []string{":authority", "content-type", "user-agent"} {
					want[k] = o.in[k]
				}
			}
			want["x-w17-user"] = []string{userEnc(authResp("u-1"))}
			want["x-w17-scope-org_id"] = []string{"o1"}
			// Deliberate change (report 01a280aa-0c94, item 3): the auth
			// answer's empty scope used to arrive as x-w17-scope-empty: "".
			want["x-w17-data-scope"] = []string{"org"}
			want["w17-label-org"] = []string{"o1"}
			assertMD(t, "backend incoming", o.in, want)
			if len(o.in["authorization"]) != 0 {
				t.Error("the client's credential reached the backend")
			}
			if o.r.CallerUserID != "u-1" || o.r.Scopes["org_id"] != "o1" || o.r.DataScope != "org" || o.r.DeviceOK || o.r.Locale != "de" {
				t.Errorf("readers = %+v", o.r)
			}
		})
	}
}

// Without auth (exclude_auth) nothing is stamped, and every forged
// gateway-owned key is still gone.
func TestRPC_ExcludeAuthForwardsNoGatewayKey(t *testing.T) {
	for _, b := range both(t) {
		t.Run(b.tr.name, func(t *testing.T) {
			gw := edgeWire(t, func(ctx context.Context) error { return callEcho(ctx, b.tr.cc) }, rpcSurface(nil))
			if err := callEcho(rpcClientMD(), gw.cc); err != nil {
				t.Fatal(err)
			}
			o := b.rec.last(t)
			want := rpcClientKept.Copy()
			if b.tr.name == "wire" {
				for _, k := range []string{":authority", "content-type", "user-agent"} {
					want[k] = o.in[k]
				}
			}
			assertMD(t, "backend incoming", o.in, want)
			if o.r.CallerUserID != "" || len(o.r.Scopes) != 0 || len(o.r.Labels) != 0 || o.r.DataScope != "" {
				t.Errorf("readers = %+v, want no principal", o.r)
			}
		})
	}
}

// SanitizeGatewayMD and WithGatewayMD on their own: the sanitized copy
// keeps only what a client may state, and WithGatewayMD puts independent
// copies on both sides. Deliberate change (TODO #1): a key in the w17-*
// namespace that names no client-statable value (w17-tx-id-hint,
// w17-labelled) and a grpc-* key (grpc-metadata-x-other) were kept; the
// system's reserved namespaces are now never filled from client input.
func TestRPC_SanitizeAndInstall(t *testing.T) {
	in := metadata.MD{
		"x-w17-user":                {"u"},
		"x-w17-anything":            {"v"},
		"w17-label-x":               {"v"},
		"w17-tx-id":                 {"t"},
		"w17-conn-id":               {"c"},
		"w17-origins":               {"o"},
		"w17-tx-id-hint":            {"kept"},
		"w17-org":                   {"kept"},
		"grpcgateway-authorization": {"g"},
		"grpc-metadata-x-w17-user":  {"g"},
		"grpc-metadata-x-other":     {"kept"},
		"x-custom":                  {"1", "2"},
		"w17-labelled":              {"kept"},
	}
	ctx := callmetatest.ClientContext(context.Background(), in)
	md := principal.SanitizeGatewayMD(ctx)
	assertMD(t, "sanitized", md, metadata.MD{
		"w17-org":  {"kept"},
		"x-custom": {"1", "2"},
	})
	md.Set("x-w17-user", "verified")
	out := principal.WithGatewayMD(ctx, md)
	md.Set("x-custom", "changed after install")
	gotIn, _ := callmetatest.FromIncomingContext(out)
	gotOut, _ := callmetatest.FromOutgoingContext(out)
	want := metadata.MD{
		"w17-org":    {"kept"},
		"x-custom":   {"1", "2"},
		"x-w17-user": {"verified"},
	}
	assertMD(t, "incoming after WithGatewayMD", gotIn, want)
	assertMD(t, "outgoing after WithGatewayMD", gotOut, want)
}
