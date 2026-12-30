package runtime

import (
	"context"
	"encoding/base64"
	"net"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/wandering-compiler/sdk/go/lib/principal"
)

// seen is what an edge's own auth interceptor found on a call.
type seen struct {
	authorization []string // principal.GatewayAuthMD's
	forgedUser    bool     // an envelope readable BEFORE the interceptor stamped one
	stampedUser   bool     // the envelope the interceptor stamped, readable after
}

// serveEdge runs a server built from serverOptions(cfg) whose
// UnaryInterceptors hold an edge's own auth interceptor — the shape of a
// hand-written public edge — and calls it once as a client sending md.
func serveEdge(t *testing.T, cfg Config, md metadata.MD) seen {
	t.Helper()
	var got seen
	edgeAuth := func(ctx context.Context, req any, info *grpc.UnaryServerInfo, h grpc.UnaryHandler) (any, error) {
		got.authorization = principal.GatewayAuthMD(ctx).Get("authorization")
		_, got.forgedUser, _ = principal.EnvelopeBytes(ctx)
		out := principal.SanitizeGatewayMD(ctx)
		out.Set("x-w17-user", base64.StdEncoding.EncodeToString([]byte{0x0a, 0x01, 'u'}))
		ctx = principal.WithGatewayMD(ctx, out)
		_, got.stampedUser, _ = principal.EnvelopeBytes(ctx)
		return h(ctx, req)
	}
	cfg.UnaryInterceptors = append(cfg.UnaryInterceptors, edgeAuth)
	opts, err := serverOptions(cfg, func(string) string { return "" }, nil)
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer(opts...)
	srv.RegisterService(&pingDesc, struct{}{})
	lis := bufconn.Listen(1 << 20)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	// A plain grpc-go client: what a public edge's clients are.
	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	ctx = metadata.NewOutgoingContext(ctx, md)
	if err := conn.Invoke(ctx, "/test.Ping/Ping", &emptypb.Empty{}, &emptypb.Empty{}); err != nil {
		t.Fatalf("call: %v", err)
	}
	return got
}

// A public edge's own auth interceptor reads its client's credential and
// exchanges it for the principal it stamps; the client's own x-w17-user is
// never an identity — the 0.2 edge pattern, which 0.3's adoption of a
// tier's trusted metadata broke (report 01a2c680).
func TestPublicEdge_TheEdgesAuthReadsTheCredentialAndNoForgedPrincipal(t *testing.T) {
	forged := base64.StdEncoding.EncodeToString([]byte{0x0a, 0x05, 'a', 'd', 'm', 'i', 'n'})
	got := serveEdge(t, Config{PublicEdge: true}, metadata.Pairs(
		"authorization", "Bearer tok", "x-w17-user", forged))
	if len(got.authorization) != 1 || got.authorization[0] != "Bearer tok" {
		t.Errorf("the edge's auth read authorization %q, want the client's bearer", got.authorization)
	}
	if got.forgedUser {
		t.Error("the client's own x-w17-user read as a principal before the edge verified anyone")
	}
	if !got.stampedUser {
		t.Error("the principal the edge stamped (principal.WithGatewayMD) is not readable")
	}
}

// A tier (the default) takes its caller's metadata as trusted — its
// callers are w17 processes — and leaves no raw client metadata: the
// behaviour PublicEdge is the way out of.
func TestPublicEdge_ATierTakesItsCallersMetadataAsTrusted(t *testing.T) {
	env := base64.StdEncoding.EncodeToString([]byte{0x0a, 0x01, 'u'})
	got := serveEdge(t, Config{}, metadata.Pairs("authorization", "Bearer tok", "x-w17-user", env))
	if len(got.authorization) != 0 {
		t.Errorf("a tier left raw client metadata: authorization %q", got.authorization)
	}
	if !got.forgedUser {
		t.Error("a tier did not take its caller's x-w17-user")
	}
}
