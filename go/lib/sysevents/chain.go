package sysevents

import (
	"context"
	"strings"

	"google.golang.org/grpc/metadata"

	"github.com/wandering-compiler/sdk/go/internal/callchain"
)

// OriginsKey is the metadata a node passes its chain on in: the origins of
// the calls the outgoing call is made under, the edge first, comma
// separated (`rest,business`). The callee records it as its event's chain
// (SystemEvent.chain) and passes it on with its own origin added. An edge
// starts every chain and never reads it from a client; the public edges
// strip it from client input like every gateway-owned key
// (principal.IsGatewayOwnedKey), and it is never copied into an event's
// metadata (eventbus.ReservedMetadataKey).
const OriginsKey = "w17-origins"

// MaxChain bounds a chain: a longer incoming one keeps its first MaxChain
// origins (the edge and the nodes nearest to it).
const MaxChain = 16

// incomingChain is the chain md names: its `w17-origins`, each origin a
// lower-case token ([validOrigin]); an origin that is not one ends the
// chain there. Nil when there is none.
func incomingChain(md metadata.MD) []string {
	vs := md.Get(OriginsKey)
	if len(vs) == 0 || vs[0] == "" {
		return nil
	}
	// The first value: one a node set, never one appended after it. Its
	// origins are read in place, into one list sized for them.
	v := vs[0]
	out := make([]string, 0, min(strings.Count(v, ",")+1, MaxChain))
	for o := range strings.SplitSeq(v, ",") {
		if len(out) == MaxChain || !validOrigin(o) {
			break
		}
		out = append(out, o)
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// validOrigin reports whether o can be a chain's origin: 1 to 32 of
// [a-z0-9_-]. The origins a deployment's nodes record are such tokens; a
// chain is a selector's input, not free text.
func validOrigin(o string) bool {
	if o == "" || len(o) > 32 {
		return false
	}
	for i := 0; i < len(o); i++ {
		c := o[i]
		if (c < 'a' || c > 'z') && (c < '0' || c > '9') && c != '_' && c != '-' {
			return false
		}
	}
	return true
}

// under is the chain the calls made by a call of origin, itself made
// under chain, carry: chain with origin added (bounded by MaxChain).
func under(chain []string, origin string) []string {
	if !validOrigin(origin) || len(chain) >= MaxChain {
		return chain
	}
	out := make([]string, 0, len(chain)+1)
	return append(append(out, chain...), origin)
}

// withChain puts the chain the handler's calls are made under on ctx and
// on its outgoing metadata (`w17-origins`), replacing any value there.
func withChain(ctx context.Context, chain []string) context.Context {
	// The chain of the call being served — its incoming chain and its own
	// origin — on the handler's ctx (internal/callchain): what the calls
	// the handler makes, and its outbound calls, are made under.
	ctx = callchain.With(ctx, chain)
	if len(chain) == 0 {
		return ctx
	}
	v := strings.Join(chain, ",")
	if out, ok := metadata.FromOutgoingContext(ctx); ok {
		out.Set(OriginsKey, v)
		return metadata.NewOutgoingContext(ctx, out)
	}
	return metadata.NewOutgoingContext(ctx, metadata.MD{OriginsKey: []string{v}})
}

// ChainFromContext is the chain the calls made from ctx are made under:
// the served call's chain with its origin added ([] outside a recorded
// call).
func ChainFromContext(ctx context.Context) []string {
	return callchain.From(ctx)
}
