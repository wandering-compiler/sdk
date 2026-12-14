package restgw

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"google.golang.org/grpc/metadata"

	"github.com/wandering-compiler/sdk/go/lib/principal"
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
		got, _ = metadata.FromOutgoingContext(r.Context())
	}))
	req := httptest.NewRequest(http.MethodGet, "/api/v1/auth/oauth/start", nil)
	req = req.WithContext(metadata.AppendToOutgoingContext(req.Context(), principal.RestPrefixKey, "/evil", "w17-language", "cs"))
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
			viaDefault, _ = metadata.FromOutgoingContext(r.Context())
		})).
		ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/", nil))
	if len(viaDefault.Get(principal.RestPrefixKey)) != 0 {
		t.Error("a default stamp now writes a reserved key")
	}
}
