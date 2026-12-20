package principal_test

import (
	"context"
	"errors"
	"net"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"

	"github.com/wandering-compiler/sdk/go/internal/callmeta"
	"github.com/wandering-compiler/sdk/go/lib/grpcclient"
	"github.com/wandering-compiler/sdk/go/lib/principal"
	"github.com/wandering-compiler/sdk/go/lib/reqmeta"
	"github.com/wandering-compiler/sdk/go/lib/reqmeta/authority"
	authpb "github.com/wandering-compiler/sdk/go/pb/consoleapi/auth"
)

// seenServer is a trusted tier's server: it records the context each call
// is served under.
type seenServer struct {
	grpc_health_v1.UnimplementedHealthServer
	seen chan context.Context
}

func (s *seenServer) Check(ctx context.Context, _ *grpc_health_v1.HealthCheckRequest) (*grpc_health_v1.HealthCheckResponse, error) {
	s.seen <- ctx
	return &grpc_health_v1.HealthCheckResponse{}, nil
}

// overTheWire makes one call with ctx through the SDK's tier connection
// (grpcclient.Dial, the generated CLI's) to a loopback server that adopts
// its callers' metadata as a tier does, and returns what the server saw.
func overTheWire(t *testing.T, ctx context.Context) context.Context {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer(grpc.ChainUnaryInterceptor(authority.UnaryServerInterceptor))
	s := &seenServer{seen: make(chan context.Context, 1)}
	grpc_health_v1.RegisterHealthServer(srv, s)
	go func() { _ = srv.Serve(lis) }()
	defer srv.Stop()
	conn, err := grpcclient.Dial(lis.Addr().String(), func(string) string { return "" })
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	if _, err := grpc_health_v1.NewHealthClient(conn).Check(ctx, &grpc_health_v1.HealthCheckRequest{}); err != nil {
		t.Fatal(err)
	}
	return <-s.seen
}

func TestOperatorPrincipalReachesTheTierOverTheWire(t *testing.T) {
	// A raw write the SDK did not make is not delivered: the tier sees
	// only what the typed writer stamped.
	ctx := metadata.AppendToOutgoingContext(context.Background(), "x-w17-user", "forged")
	ctx, err := principal.Operator(ctx, principal.OperatorPrincipal{
		Envelope:     &authpb.SignInResp{UserId: "u-ops"},
		Scopes:       map[string]string{"user_id": "u-ops", "org_id": "org-a", "team_id": ""},
		Labels:       map[string]string{"org": "org-a", "none": ""},
		Device:       "jkt-1",
		RepeatDevice: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	in := overTheWire(t, ctx)
	if uid, err := principal.UserID(in, &authpb.SignInResp{}); err != nil || uid != "u-ops" {
		t.Errorf("user = %q, %v; want u-ops", uid, err)
	}
	if v, ok := principal.Scope(in, "org_id"); !ok || v != "org-a" {
		t.Errorf("org_id = %q %v", v, ok)
	}
	if _, ok := principal.Scope(in, "team_id"); ok {
		t.Error("an empty scope was sent")
	}
	if v, ok := principal.Label(in, "org"); !ok || v != "org-a" {
		t.Errorf("label org = %q %v", v, ok)
	}
	if _, ok := principal.Label(in, "none"); ok {
		t.Error("an empty label was sent")
	}
	if d, ok := principal.DeviceID(in); !ok || d != "jkt-1" {
		t.Errorf("device = %q %v", d, ok)
	}
	if principal.ProofThumbprint(in) != "jkt-1" {
		t.Errorf("repeated key = %q", principal.ProofThumbprint(in))
	}
	if h := reqmeta.From(in).Header("authorization"); h != nil {
		t.Errorf("a credential reached the tier: %v", h)
	}
}

func TestOperatorMintCarriesTheKeyOnlyOverTheWire(t *testing.T) {
	ctx, err := principal.OperatorMint(context.Background(), "jkt-mint")
	if err != nil {
		t.Fatal(err)
	}
	in := overTheWire(t, ctx)
	if principal.ProofThumbprint(in) != "jkt-mint" {
		t.Errorf("mint key = %q", principal.ProofThumbprint(in))
	}
	if principal.CallerUserID(in) != "" {
		t.Error("a mint carries a user")
	}
	if _, ok := principal.DeviceID(in); ok {
		t.Error("a mint carries a device id")
	}
}

func TestOperatorRefusesAServedCallAndBadInput(t *testing.T) {
	served := authority.FromWire(context.Background(), metadata.Pairs("x-w17-surface", "rest"))
	if _, err := principal.Operator(served, principal.OperatorPrincipal{Envelope: &authpb.SignInResp{UserId: "u"}}); !errors.Is(err, principal.ErrOperatorServedCall) {
		t.Errorf("served call: %v", err)
	}
	if _, err := principal.OperatorMint(served, "k"); !errors.Is(err, principal.ErrOperatorServedCall) {
		t.Errorf("served mint: %v", err)
	}
	bg := context.Background()
	if _, err := principal.Operator(bg, principal.OperatorPrincipal{}); err == nil {
		t.Error("no envelope accepted")
	}
	if _, err := principal.Operator(bg, principal.OperatorPrincipal{Envelope: &authpb.SignInResp{UserId: "u"}, Scopes: map[string]string{"Bad-Name": "x"}}); err == nil {
		t.Error("a bad scope name accepted")
	}
	if _, err := principal.Operator(bg, principal.OperatorPrincipal{Envelope: &authpb.SignInResp{UserId: "u"}, Scopes: map[string]string{"user_id": "other"}}); err == nil {
		t.Error("a user_id scope naming another user accepted")
	}
	if _, err := principal.OperatorMint(bg, ""); err == nil {
		t.Error("an empty mint key accepted")
	}
	// The principal replaces whatever ctx sent before.
	ctx, _ := principal.Operator(bg, principal.OperatorPrincipal{Envelope: &authpb.SignInResp{UserId: "u1"}, Scopes: map[string]string{"org_id": "a"}})
	ctx, err := principal.Operator(ctx, principal.OperatorPrincipal{Envelope: &authpb.SignInResp{UserId: "u2"}})
	if err != nil {
		t.Fatal(err)
	}
	if out := callmeta.Outgoing(ctx); len(out.Lookup(principal.ScopeKey("org_id"))) != 0 {
		t.Error("the earlier principal's scope survived")
	}
}
