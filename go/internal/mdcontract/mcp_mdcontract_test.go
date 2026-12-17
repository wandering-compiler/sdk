package mdcontract_test

// The MCP surface (stdio connection): the operator-chosen forward list
// (W17_MCP_FORWARD_HEADERS → mcp.DefaultAuthFunc) and the generated auth
// translator's stamps, as the backend receives them.

import (
	"context"
	"encoding/base64"
	"testing"

	mcpgo "github.com/mark3labs/mcp-go/mcp"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/wandering-compiler/sdk/go/lib/mcp"
)

// mcpServer is a server wired as the generated MCP transport wires one on a
// surface with auth: DefaultAuthFunc forwards forward, and the translator
// wrapped around it SETS the verified principal over what it forwarded.
func mcpServer(forward []string, raw []byte, scopes, labels map[string]string, dataScope string) *mcp.Server {
	forwardFn := mcp.DefaultAuthFunc(forward...)
	s := mcp.NewServer("mdcontract", "1", func(ctx context.Context, c mcp.ConnectionInfo) (metadata.MD, error) {
		md, err := forwardFn(ctx, c)
		if err != nil {
			return nil, err
		}
		if md == nil {
			md = metadata.MD{}
		}
		md.Set("x-w17-user", base64.StdEncoding.EncodeToString(raw))
		for name, val := range scopes {
			md.Set("x-w17-scope-"+name, val)
		}
		if dataScope != "" {
			md.Set("x-w17-data-scope", dataScope)
		}
		for name, val := range labels {
			if val == "" {
				continue
			}
			md.Set("w17-label-"+name, val)
		}
		return md, nil
	})
	s.SetAuthEnvPrefix("MDCONTRACT")
	s.SetToolMethod("echo", echoMethod)
	return s
}

// A stdio tool call: the forwarded keys arrive lower-cased with their
// values verbatim; a forward entry naming a reserved key (x-w17-user,
// w17-label-*, w17-tx-id) is dropped whatever the environment holds; the
// translator's principal follows.
func TestMCP_StdioForwardAndPrincipal(t *testing.T) {
	t.Setenv("MDCONTRACT_X_TENANT", "t-9")
	t.Setenv("MDCONTRACT_STRIPE_SIGNATURE", " t=1, v1=abc ")
	t.Setenv("MDCONTRACT_X_W17_USER", "spoofed")
	t.Setenv("MDCONTRACT_W17_LABEL_ORG", "evil")
	t.Setenv("MDCONTRACT_W17_TX_ID", "tx-evil")
	t.Setenv("MDCONTRACT_W17_LANGUAGE", "de")
	for _, b := range both(t) {
		t.Run(b.tr.name, func(t *testing.T) {
			s := mcpServer([]string{"X-Tenant", "Stripe-Signature", "X-W17-User", "W17-Label-Org", "W17-Tx-Id", "X-Absent"},
				authResp("u-7"), map[string]string{"org_id": "o7"}, map[string]string{"org": "o7", "none": ""}, "owner")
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
			assertMD(t, "backend incoming", withoutWireKeys(t, b.tr.name, o.in), metadata.MD{
				"x-tenant":           {"t-9"},
				"stripe-signature":   {" t=1, v1=abc "},
				"w17-language":       {"de"},
				"x-w17-user":         {userEnc(authResp("u-7"))},
				"x-w17-scope-org_id": {"o7"},
				"x-w17-data-scope":   {"owner"},
				"w17-label-org":      {"o7"},
			})
			if o.r.CallerUserID != "u-7" || o.r.Locale != "de" || o.r.Labels["org"] != "o7" {
				t.Errorf("readers = %+v", o.r)
			}
		})
	}
}
