package restgw

import (
	"net/http"

	"github.com/wandering-compiler/sdk/go/internal/callmeta"
	"github.com/wandering-compiler/sdk/go/lib/principal"
	"github.com/wandering-compiler/sdk/go/lib/reqmd"
)

// GatewayStamp is a value the gateway itself writes on every request it
// forwards, under a key it owns (x-w17-*): a fact about the gateway, such as
// the URL prefix of the REST surface the request came in on. Unlike a
// DefaultMetadataStamp — a fallback a client header or an upstream layer
// may already have set, and which may never name a reserved key — it is the
// only value of its key: the stamp replaces whatever the request carried.
type GatewayStamp struct {
	Key   string
	Value string
}

// gatewayStampKeys are the gateway-owned keys a GatewayStamp may write. The
// list is closed on purpose: a principal, a scope or a permission under the
// same namespace is written only by the auth layer from a verified answer,
// never stamped as a constant.
var gatewayStampKeys = map[string]bool{
	principal.RestPrefixKey: true,
}

// GatewayStampMiddleware writes each stamp into the outgoing metadata of
// every request, replacing any value the key already has. Mount it inside
// the edge (right in front of the routes), so nothing a client sent can
// stand in for it. A stamp on a key outside gatewayStampKeys is dropped and
// logged.
func GatewayStampMiddleware(stamps []GatewayStamp, next http.Handler) http.Handler {
	var kept []GatewayStamp
	for _, s := range stamps {
		if !gatewayStampKeys[s.Key] {
			logReservedMetadataKey("gateway stamp (not a gateway-owned key it may write)", s.Key)
			continue
		}
		kept = append(kept, s)
	}
	if len(kept) == 0 {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		if reqmd.On(ctx) {
			// The request keeps its metadata in its state (lib/reqmd).
			for _, s := range kept {
				reqmd.Set(ctx, s.Key, s.Value)
			}
			next.ServeHTTP(w, r)
			return
		}
		ctx, _ = callmeta.EditOutgoing(ctx, func(b *callmeta.Builder) error {
			for _, s := range kept {
				b.SetWire(s.Key, s.Value)
			}
			return nil
		})
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}
