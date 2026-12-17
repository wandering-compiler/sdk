package restgw

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/wandering-compiler/sdk/go/internal/callmeta/callmetatest"
	"github.com/wandering-compiler/sdk/go/lib/principal"
)

// The stamp copies the request's outgoing metadata once: FromOutgoingContext
// already returns a copy the middleware owns, so copying it again cost a map
// and one slice per key on every request.
func TestGatewayStampMiddlewareAllocs(t *testing.T) {
	h := GatewayStampMiddleware([]GatewayStamp{
		{Key: principal.RestPrefixKey, Value: "/api/v1"},
	}, http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	req := httptest.NewRequest(http.MethodGet, "/api/v1/things", nil)
	req = req.WithContext(callmetatest.AppendToOutgoingContext(req.Context(),
		"traceparent", "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01",
		"w17-origins", "gateway",
		"w17-language", "cs",
		"x-w17-audience", "app",
		"x-request-id", "4b0b7c8e-2d4e-4f7a-9c1e-1f2e3d4c5b6a",
	))
	w := httptest.NewRecorder()
	got := testing.AllocsPerRun(200, func() { h.ServeHTTP(w, req) })
	t.Logf("allocs per request: %v", got)
	const ceiling = 11
	if got > ceiling {
		t.Fatalf("GatewayStampMiddleware: %v allocs per request, ceiling %d", got, ceiling)
	}
}
