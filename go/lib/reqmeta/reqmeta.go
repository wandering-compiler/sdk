// Package reqmeta is the request metadata of a call, for business handlers
// and plugins: what the caller sent, read through typed getters, and the
// custom values this call sends on.
//
// Request metadata is not raw gRPC metadata inside a w17 process: the SDK
// keeps it as one typed, immutable value (the verified principal parsed
// once, the data scope, the device, the locale, the trace, …) and writes
// the wire's metadata itself, byte for byte what the tiers have always
// sent. Only the SDK and generated code set system values; a handler reads
// them here ([From]) and adds custom values of its own ([WithCustom]),
// which can never take a system value's key.
//
// Two sides, as before: [From] is what this call's caller sent; [WithCustom]
// adds to what this call sends to its next calls. A callee's outgoing side
// starts empty, and what crosses a hop is decided by the SDK's one hop
// rule: the verified principal is relayed, w17-tx-id never rides into a
// nested call unless the transaction is opened for it, paging only after
// paging.Forward.
package reqmeta

import (
	"context"
	"strings"

	"google.golang.org/grpc/metadata"

	"github.com/wandering-compiler/sdk/go/internal/callmeta"
)

// Incoming is a read-only view of what a call's caller sent. The zero value
// reads nothing.
type Incoming struct{ m *callmeta.Meta }

// From is ctx's incoming request metadata.
func From(ctx context.Context) Incoming { return Incoming{callmeta.Incoming(ctx)} }

// UserID is the verified caller's user id (the auth response's user_id),
// "" when the call carries no principal.
func (in Incoming) UserID() string { return in.m.Principal().UserID() }

// Principal is a copy of the verified caller's marshalled auth response
// (decode it into the project's generated AuthResp), nil when none.
func (in Incoming) Principal() []byte { return in.m.Principal().Bytes() }

// Scope is the caller's value of the scope name, and whether it has one
// that is not empty.
func (in Incoming) Scope(name string) (string, bool) {
	v, n := in.m.Scope(name)
	return v, n > 0 && v != ""
}

// Label is the caller's broadcast label name, and whether it has one.
func (in Incoming) Label(name string) (string, bool) {
	v, n := in.m.Label(name)
	return v, n > 0
}

// ScopeValues is the caller's first value of the scope name and how many
// values it has: the generated storage scope guard's reading (none refuses
// a required scope; the first value filters). An empty scope value is no
// scope: it answers none, as [Incoming.Scope] reads it, so the guard
// refuses it as missing. Prefer [Incoming.Scope] in a handler.
func (in Incoming) ScopeValues(name string) (first string, n int) { return in.m.Scope(name) }

// InTransaction reports whether the caller named a distributed
// transaction this call is to join (a non-empty w17-tx-id): a method that
// cannot take part in one refuses it.
func (in Incoming) InTransaction() bool {
	v, _ := in.m.First(callmeta.TxID)
	return v != ""
}

// Labels are every label by name, nil when none.
func (in Incoming) Labels() map[string]string {
	var out map[string]string
	in.m.RangeLabels(func(name, v string) bool {
		if out == nil {
			out = map[string]string{}
		}
		out[name] = v
		return true
	})
	return out
}

// DataScope is the range the request's audience sees: "" with none, the
// stamped value with one known value ("owner", "org", "all"), "owner" (the
// narrowest) with several, an unknown or an empty one — principal.
// DataScope's rule, which the generated storage guard reads through here.
func (in Incoming) DataScope() string { return in.m.DataScopeRange() }

// Device is the DPoP key the request's token is bound to, "" when none.
func (in Incoming) Device() string { v, _ := in.m.First(callmeta.Device); return v }

// Language is the request's language (the last non-blank value), "" when
// none.
func (in Incoming) Language() string { return in.m.Last(callmeta.Language) }

// FormatLocale is the request's formatting locale, "" when none.
func (in Incoming) FormatLocale() string { return in.m.Last(callmeta.FormatLocale) }

// RequestID is the request id the gateway assigned, "" when none.
func (in Incoming) RequestID() string { v, _ := in.m.First(callmeta.RequestID); return v }

// Custom is a copy of the custom key's values, nil when none.
func (in Incoming) Custom(key string) []string {
	v := in.m.Custom(key)
	if len(v) == 0 {
		return nil
	}
	return append([]string(nil), v...)
}

// CustomFirst is the custom key's first value, "" when none.
func (in Incoming) CustomFirst(key string) string {
	if v := in.m.Custom(key); len(v) > 0 {
		return v[0]
	}
	return ""
}

// WithCustom is ctx sending vals as the custom key on this call's next
// calls (replacing what it sent under key; no vals stops sending it): a
// derived context, ctx itself is unchanged. A key in the system's reserved
// namespace (x-w17-*, w17-*, grpc-*, traceparent, authorization, …), an
// invalid key or value, or more custom values than the bound is refused
// with an error and ctx is returned as it was.
func WithCustom(ctx context.Context, key string, vals ...string) (context.Context, error) {
	return callmeta.EditOutgoing(ctx, func(b *callmeta.Builder) error { return b.SetCustom(key, vals...) })
}

// WithCredential is ctx presenting authorization (the whole header value:
// "Bearer <token>", "DPoP <token>") as its calls' credential to ANOTHER
// surface's gateway — a service account calling a public surface with its
// own token (a generated client package's WithBearer). It rides on the
// next call's metadata as `authorization` and on that hop only: a callee
// never relays it. "" stops presenting one. A value with a control byte is
// refused (ctx returned as it was).
//
// Never for a call between the tiers of one deployment: they carry the
// verified principal the gateway stamped, never a credential.
func WithCredential(ctx context.Context, authorization string) (context.Context, error) {
	return callmeta.EditOutgoing(ctx, func(b *callmeta.Builder) error { return b.SetCredential(authorization) })
}

// WireMetadata is what a call made with ctx sends to another party's
// surface, as wire metadata: the values this call set on its next calls
// (custom values, a credential) and its trace context — never the
// principal of a call being served (grpcclient.ExternalDialOptions'
// serialization). A new map the caller owns; nil when it sends nothing.
// For code that hands metadata to a transport the SDK did not dial.
func WireMetadata(ctx context.Context) metadata.MD {
	return callmeta.External(ctx)
}

// Reserved reports whether key belongs to the system (WithCustom refuses
// it).
func Reserved(key string) bool { return callmeta.Reserved(key) }

// Transport reports whether the metadata key (any case) belongs to the
// transport of the hop it travels over, not to the call: an HTTP/2
// pseudo-header (`:authority`), `content-type`, `user-agent`, `te`, `host`
// or a `grpc-*` key. No edge forwards one to a backend and no event carries
// one; a generator refuses a declaration that would route a client's value
// into one.
func Transport(key string) bool {
	return callmeta.TransportKey(strings.ToLower(strings.TrimSpace(key)))
}

// RelayCustom is dst sending, on its next calls, every custom value src's
// caller sent (declared and runtime-only, plugin-owned included) — and
// nothing else: system values (the principal, scopes, the transaction,
// the trace) are never relayed through it; what crosses a hop of those is
// the SDK's hop rule's alone. For a proxy that forwards a call it received
// to another tier (the cluster tunnel).
func RelayCustom(dst context.Context, src Incoming) context.Context {
	if src.m == nil {
		return dst
	}
	ctx, _ := callmeta.EditOutgoing(dst, func(b *callmeta.Builder) error {
		src.m.RangeCustom(func(key string, vals []string) bool {
			b.RelayCustom(key, vals)
			return true
		})
		return nil
	})
	return ctx
}

// The request context a gateway states beside the principal, read the
// typed way: each is the first value the gateway stamped, "" when none (a
// surface that does not stamp it, a call that bypassed the gateway). Code
// that decides on one fails closed on "".

// ClientAddr is the client's address as the gateway saw it.
func (in Incoming) ClientAddr() string { return in.first(callmeta.ClientAddr) }

// Host is the host the request arrived on, as an audience gateway relays it
// (trimmed, as principal.Host reads it).
func (in Incoming) Host() string { return strings.TrimSpace(in.first(callmeta.Host)) }

// Audience is the audience the gateway serves (trimmed, as
// principal.Audience reads it).
func (in Incoming) Audience() string { return strings.TrimSpace(in.first(callmeta.Audience)) }

// OrgFrom is the audience's comma-separated list of places it takes the
// organization from.
func (in Incoming) OrgFrom() string { return in.first(callmeta.OrgFrom) }

// MembershipKinds is the audience's comma-separated list of admitted
// membership kinds.
func (in Incoming) MembershipKinds() string { return in.first(callmeta.MembershipKinds) }

// RestPrefix is the REST prefix the request was asked under.
func (in Incoming) RestPrefix() string { return in.first(callmeta.RestPrefix) }

// Surface is the surface the request was asked on (rest, mcp, rpc, cli, …).
func (in Incoming) Surface() string { return in.first(callmeta.Surface) }

// Method is the method the gateway was asked for.
func (in Incoming) Method() string { return in.first(callmeta.Method) }

// MCPResource is the MCP resource the request names.
func (in Incoming) MCPResource() string { return in.first(callmeta.MCPResource) }

// Product is the product a private surface's caller asks as.
func (in Incoming) Product() string { return in.first(callmeta.Product) }

// CallerDomain is the calling domain a private surface admitted.
func (in Incoming) CallerDomain() string { return in.first(callmeta.CallerDomain) }

// ProofKey is the thumbprint of the key the gateway verified a DPoP proof
// for that is not (yet) a device: a token mint's key, a 0.2 caller's bound
// key (x-w17-dpop-jkt). Prefer [Incoming.Device] for "the device".
func (in Incoming) ProofKey() string { return in.first(callmeta.DPoPJKT) }

// OrgSelector is the organization the client asked for (its w17-org), as
// the gateway forwards it: a request, not a verified scope.
func (in Incoming) OrgSelector() string { return in.first(callmeta.Org) }

// Header is a copy of the values a trusted tier forwarded under key (lower
// case) that is no system value — a forwarded HTTP header (user-agent,
// x-forwarded-for, a webhook's signature) or a custom value — nil when
// none, and always nil for a system value's key, a scope or a label (read
// those through their typed getters).
func (in Incoming) Header(key string) []string {
	if callmeta.System(key) {
		return nil
	}
	v := in.m.Lookup(key)
	if len(v) == 0 {
		return nil
	}
	return append([]string(nil), v...)
}

func (in Incoming) first(k callmeta.Key) string { v, _ := in.m.First(k); return v }

// Declarable reports whether key may be declared with [DeclareCustom]: a
// valid custom key (lower-case letters, digits, '-', '_', '.') outside the
// reserved namespaces. A generator declares exactly these of the keys it
// knows; the rest (a forwarded traceparent, user-agent) stay what they are.
func Declarable(key string) bool { return callmeta.ValidCustomKey(key) }

// DeclareCustom registers custom keys a project declares (generated code,
// at init): each gets an indexed slot, and a public edge accepts it from a
// client. It panics on a reserved or invalid key.
func DeclareCustom(keys ...string) { callmeta.DeclareCustom(keys...) }

// DeclarePluginCustom registers the custom keys a plugin owns — which may
// lie in the w17-* namespace (the cluster's w17-cluster-ticket) but never
// name a system value, a scope, a label or another reserved key. trusted
// says only trusted tiers set them: a public edge then drops a client's
// copy. Declaring a key twice for the same plugin keeps its slot; for
// another owner it panics.
func DeclarePluginCustom(plugin string, trusted bool, keys ...string) {
	callmeta.DeclarePluginCustom(plugin, trusted, keys...)
}
