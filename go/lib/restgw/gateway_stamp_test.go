package restgw

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"

	"github.com/wandering-compiler/sdk/go/internal/callmeta/callmetatest"
	"github.com/wandering-compiler/sdk/go/lib/principal"
	"github.com/wandering-compiler/sdk/go/service/inprocgrpc"
)

// The REST prefix reaches the backend's metadata: a default stamp on the
// same key was dropped at start (x-w17-* is gateway-reserved), so the auth
// plugin built its OAuth callback without the prefix. A gateway stamp is the
// key's only value, whatever the request carried, and writes only the keys
// it may.
func TestGatewayStampMiddleware(t *testing.T) {
	var got metadata.MD
	h := GatewayStampMiddleware([]GatewayStamp{
		{Key: principal.RestPrefixKey, Value: "/api/v1"},
		{Key: "x-w17-user-id", Value: "forged"},
	}, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got, _ = callmetatest.FromOutgoingContext(r.Context())
	}))
	req := httptest.NewRequest(http.MethodGet, "/api/v1/auth/oauth/start", nil)
	req = req.WithContext(callmetatest.AppendToOutgoingContext(req.Context(), principal.RestPrefixKey, "/evil", "w17-language", "cs"))
	h.ServeHTTP(httptest.NewRecorder(), req)
	if v := got.Get(principal.RestPrefixKey); len(v) != 1 || v[0] != "/api/v1" {
		t.Errorf("rest prefix = %v, want only the gateway's /api/v1", v)
	}
	if v := got.Get("x-w17-user-id"); len(v) != 0 {
		t.Errorf("a stamp on a key the gateway may not stamp went through: %v", v)
	}
	if v := got.Get("w17-language"); len(v) != 1 || v[0] != "cs" {
		t.Errorf("other metadata lost: %v", v)
	}
	// The default stamp on that key is still dropped: the reason this
	// middleware exists.
	var viaDefault metadata.MD
	MetadataDefaultStampMiddleware([]DefaultMetadataStamp{{Key: principal.RestPrefixKey, Value: "/api/v1"}},
		http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			viaDefault, _ = callmetatest.FromOutgoingContext(r.Context())
		})).
		ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/", nil))
	if len(viaDefault.Get(principal.RestPrefixKey)) != 0 {
		t.Error("a default stamp now writes a reserved key")
	}
}

// probeHealth answers Check with nothing and records the metadata the
// backend received.
type probeHealth struct {
	healthpb.UnimplementedHealthServer
	got metadata.MD
}

func (p *probeHealth) Check(ctx context.Context, _ *healthpb.HealthCheckRequest) (*healthpb.HealthCheckResponse, error) {
	p.got, _ = callmetatest.FromIncomingContext(ctx)
	return &healthpb.HealthCheckResponse{}, nil
}

// The stamp reaches the BACKEND's incoming metadata through a real call:
// the route's handler calls the backend on the request's context, the way a
// generated handler does, and nothing between strips the gateway-owned key.
func TestGatewayStamp_ReachesTheBackend(t *testing.T) {
	conn := inprocgrpc.New()
	probe := &probeHealth{}
	conn.RegisterService(&healthpb.Health_ServiceDesc, probe)
	h := GatewayStampMiddleware([]GatewayStamp{{Key: principal.RestPrefixKey, Value: "/api/v1"}},
		http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if _, err := healthpb.NewHealthClient(conn).Check(r.Context(), &healthpb.HealthCheckRequest{}); err != nil {
				t.Errorf("backend call: %v", err)
			}
		}))
	h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/api/v1/auth/oauth/start", nil))
	if v := probe.got.Get(principal.RestPrefixKey); len(v) != 1 || v[0] != "/api/v1" {
		t.Errorf("the backend saw %s = %v, want /api/v1", principal.RestPrefixKey, v)
	}
}
