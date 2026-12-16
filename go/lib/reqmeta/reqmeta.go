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

// ScopeValues is the caller's first value of the scope name ("" when
// none, or when it is empty) and how many values it has: the generated
// storage scope guard's reading (none refuses a required scope; the first
// value filters). Prefer [Incoming.Scope] in a handler.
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
// stamped value with one, "owner" (the narrowest) with several.
func (in Incoming) DataScope() string {
	v, n := in.m.First(callmeta.DataScope)
	switch {
	case n == 1:
		return v
	case n > 1:
		return "owner"
	}
	return ""
}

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

// Reserved reports whether key belongs to the system (WithCustom refuses
// it).
func Reserved(key string) bool { return callmeta.Reserved(key) }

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
