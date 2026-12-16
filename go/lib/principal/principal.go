// Package principal reads the authenticated caller out of a handler's
// context.
//
// On an authenticated request the gateway verifies the credential and
// threads the resulting principal into gRPC metadata that flows into
// every layer:
//
//   - `x-w17-user` — always present: base64(proto-marshaled AuthResp),
//     the full verified principal (user id, permissions, custom claims).
//   - `x-w17-scope-<name>` — one per entry in AuthResp.scopes, present
//     only for the scopes the project actually declares.
//
// This package is that metadata's read side, as [UserID], [Envelope]
// and [Scope], plus its relay side, [ForwardToOutgoing]. It exists
// because the write side (the gateway) and the storage codegen's read
// side already agree on this wire contract, but a hand-written handler
// had no supported way to join in: it had to hardcode the metadata keys
// and hand-roll base64 + proto.Unmarshal, i.e. reimplement platform
// internals. Reach for these helpers instead.
//
// AuthResp is generated per project, so this package cannot name the
// type — the caller passes an instance of their own generated message
// and the helpers fill it in.
//
// Deliberately dependency-light (grpc metadata + protobuf only) so a
// storage / business handler or a plugin module can import it without
// pulling in the gateway's HTTP stack.
//
// # Trust boundary
//
// The envelope is NOT signed. A backend tier believes `x-w17-user`,
// `x-w17-scope-*` and `w17-label-*` for two reasons only: the gateway strips
// those namespaces from everything a client sends before stamping its own
// ([SanitizeGatewayMD], [WithGatewayMD]), and the backend is reachable only
// from trusted tiers. Anything that can open a gRPC connection to a backend
// directly can claim any user, any scope and any event audience. Deployments
// MUST keep backend tiers off untrusted networks — network policy, or
// internal mutual TLS so only the platform's own tiers can connect.
//
// # Choosing between these and a data scope
//
// If you want to FILTER rows by the caller, prefer declaring a
// `(w17.db.scope)` on the model: the storage codegen emits the WHERE
// automatically and there is nothing to read. Reach for [UserID] when
// the caller's identity is a VALUE your logic needs — e.g. recording
// the creator of an organization.
package principal

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"strings"

	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"

	"github.com/wandering-compiler/sdk/go/internal/callmeta"
	"github.com/wandering-compiler/sdk/go/internal/mdview"
)

// userMetadataKey is the metadata key the gateway always threads the
// base64-encoded marshaled AuthResp under, whether or not the project
// declares any data scopes.
const userMetadataKey = "x-w17-user"

// scopeKeyPrefix is the metadata key prefix the gateway writes one
// entry per declared scope under: `x-w17-scope-<scope_name>`, the
// scope name verbatim (snake_case; gRPC metadata accepts underscores).
const scopeKeyPrefix = "x-w17-scope-"

// ErrNoPrincipal reports that no verified caller could be read from the
// context. Every failure mode collapses to this — absent metadata, an
// undecodable envelope, an empty user id — because the distinction is
// never actionable for the caller and leaking it tells an unauthenticated
// prober how far it got.
//
// It means the request is unauthenticated from this handler's point of
// view: either it bypassed the gateway (a direct gRPC call), or the RPC
// is `exclude_auth` / its surface declares no `auth_methods`. Handlers
// fail closed on it:
//
//	uid, err := principal.UserID(ctx, &pb.AuthResp{})
//	if err != nil {
//	    return nil, status.Error(codes.Unauthenticated, "authentication required")
//	}
var ErrNoPrincipal = errors.New("principal: no authenticated caller in context")

// UserIDMessage is a project's generated AuthResp — any proto message
// exposing the user id. Generated AuthResp types satisfy this
// structurally; no registration or wiring needed.
type UserIDMessage interface {
	proto.Message
	GetUserId() string
}

// UserID returns the authenticated caller's user id.
//
// dst is an empty instance of the project's generated AuthResp, used as
// the decode target for the envelope fallback:
//
//	uid, err := principal.UserID(ctx, &pb.AuthResp{})
//
// It reads the cheap `x-w17-scope-user_id` key first, then falls back to
// decoding the `x-w17-user` envelope. The fallback is what makes this
// work in a project scoped by something other than user_id (say org_id):
// the gateway only threads the scope key for scopes the project actually
// declares, so the envelope is the only source that is always present.
//
// Fails closed — returns ("", [ErrNoPrincipal]) rather than an empty
// string a caller might mistake for a real id.
func UserID(ctx context.Context, dst UserIDMessage) (string, error) {
	// No incoming metadata at all falls through to the envelope read, which
	// finds none and fails closed with the same error.
	if uid, _ := mdview.Get(ctx, scopeKeyPrefix+"user_id"); uid != "" {
		return uid, nil
	}
	if err := envelopeFromMD(ctx, dst); err != nil {
		return "", err
	}
	if uid := dst.GetUserId(); uid != "" {
		return uid, nil
	}
	return "", ErrNoPrincipal
}

// Envelope decodes the full verified principal into dst — the project's
// generated AuthResp:
//
//	var who pb.AuthResp
//	if err := principal.Envelope(ctx, &who); err != nil { ... }
//
// Use it when a handler needs more than the user id (permission ids, the
// session token id, custom claims). For just the id, prefer [UserID],
// which also honours the scope fast-path.
//
// Returns [ErrNoPrincipal] if no decodable envelope is present; dst is
// then left as the caller supplied it.
func Envelope(ctx context.Context, dst proto.Message) error {
	return envelopeFromMD(ctx, dst)
}

// envelopeFromMD is the shared base64 + unmarshal step. Any decode
// failure collapses to ErrNoPrincipal (see the sentinel's doc) while
// staying wrapped so a server-side log can still tell the modes apart. It
// reads the envelope off ctx's incoming metadata: that key's list, not a
// copy of the whole metadata (internal/mdview).
func envelopeFromMD(ctx context.Context, dst proto.Message) error {
	env, _ := mdview.Get(ctx, userMetadataKey)
	if env == "" {
		return ErrNoPrincipal
	}
	raw, err := base64.StdEncoding.DecodeString(env)
	if err != nil {
		return fmt.Errorf("%w: undecodable envelope: %w", ErrNoPrincipal, err)
	}
	if err := proto.Unmarshal(raw, dst); err != nil {
		return fmt.Errorf("%w: unmarshal envelope: %w", ErrNoPrincipal, err)
	}
	return nil
}

// Scope returns the value of a declared data scope — the same
// gateway-stamped metadata the generated storage layer reads for its
// auto-WHERE.
//
// Returns ("", false) when the scope isn't present: the project doesn't
// declare it, or the request is unauthenticated. Fail closed on false —
// an absent scope is never "match everything".
//
//	orgID, ok := principal.Scope(ctx, "org_id")
//	if !ok {
//	    return nil, status.Error(codes.PermissionDenied, "missing required scope: org_id")
//	}
func Scope(ctx context.Context, name string) (string, bool) {
	v, _ := mdview.Get(ctx, mdview.Lower(ScopeKey(name)))
	return v, v != ""
}

// Label reads one BROADCAST label off the verified principal —
// `w17-label-<name>`, stamped by the gateway from the auth response.
//
// Same fail-closed shape as [Scope], and for a stronger reason. A label
// answers "what KIND of caller is this", so a rule built on one reads
// `refuse unless the label says X`. Absence must therefore deny: if the
// decorator that stamps it stops running, or the value is dropped on a hop,
// the answer becomes "not X" and the guarded path refuses — rather than
// admitting everyone because a string went missing.
//
//	kind, _ := principal.Label(ctx, "account_kind")
//	if kind != "bot" {
//	    return nil, status.Error(codes.PermissionDenied, "machines only")
//	}
func Label(ctx context.Context, name string) (string, bool) {
	v, _ := mdview.Get(ctx, mdview.Lower(LabelKey(name)))
	return v, v != ""
}

// LabelKey returns the canonical gRPC metadata key for a label name
// (`account_kind` → `w17-label-account_kind`). Prefer [Label].
func LabelKey(name string) string {
	return LabelKeyPrefix + name
}

// ScopeKey returns the canonical gRPC metadata key for a scope name
// (`org_id` → `x-w17-scope-org_id`). Rarely needed directly — prefer
// [Scope]. Exposed so a caller reading metadata by hand spells the key
// the same way the gateway stamps it.
func ScopeKey(name string) string {
	return scopeKeyPrefix + name
}

// ForwardToOutgoing relays the verified principal from a handler's
// INCOMING metadata onto the ctx's OUTGOING metadata, so a hand-written
// tier that dials a downstream tier carries the caller's identity onward.
//
// It is the relay counterpart to the read-side helpers. The gateway stamps
// the principal as gRPC metadata on its first hop, and the doc contract is
// that it "flows into every layer" — but gRPC does NOT copy a server's
// incoming metadata onto the clients it dials. In-process (composed) tiers
// inherit the same ctx so the principal rides along for free; across a real
// gRPC hop it stops at the first tier unless something re-emits it. This is
// that re-emit. The generated inter-tier client installs it automatically
// (see [core/grpcx.DialOpts]); it is exported for the rare hand-built dial
// that bypasses that path.
//
// It moves EXACTLY what the gateway stamps from its verified auth response —
// the `x-w17-user` envelope, every `x-w17-scope-<name>` key, every
// `w17-label-<name>` broadcast label, the verified device id
// ([DeviceMetadataKey]) when the gateway checked a DPoP proof, and a token
// mint's verified key ([MintKeyMetadataKey]), and an audience gateway's data
// range ([DataScopeMetadataKey]) and its own context ([AudienceKey],
// [MembershipKindsKey], [OrgFromKey], [HostKey]) and the principal kind
// ([KindKey]) — and nothing else. The
// range is relayed so
// a facade's storage calls see what the request may see; a facade serving an
// audience request cannot widen it for its own calls, since the relayed
// value replaces its own (a wider range is declared on the method,
// `(w17.widen_scope)`, where review sees it). Paging
// (`x-w17-paging-*`), tracing, i18n, and tx-routing metadata have their own
// propagation and are deliberately left alone; blanket-forwarding paging in
// particular would bleed one query's LIMIT / keyset onto sibling storage
// calls.
//
// The audience's context is here because a backend reads it on calls that
// run no auth method — a registration takes the organization from the host
// and the kind of membership from the audience — and project code that wraps
// such a call (a facade signing people up) reaches the plugin one hop later.
// Dropped there, the registration saw no host and no audience, and an
// organization's open sign-up policy never applied. The gateway writes these
// keys from its own constants and the request's host
// (restgw.AudienceContextMiddleware), after the edge cleared the client's
// copies, so relaying them is as safe as relaying the scopes.
//
// The labels are here because they decide an event's AUDIENCE exactly as the
// scopes decide its rows, and an emit fires from whichever tier the call
// reached — usually not the first one. Relaying only the scopes made the two
// disagree by HOP COUNT: a storage-tier emit one hop from the gateway kept
// its labels (the gateway's own outgoing metadata carried them), and the same
// emit reached through one more tier — a facade, or a subscriber handler
// calling back into storage — arrived unlabelled. An unlabelled event is
// delivered to NOBODY on a label-partitioned surface (restgw.entitled), so
// the failure is a public event that silently never reaches `/w17-events`,
// three tiers from the relay that dropped the key. Forwarding them is as safe
// as forwarding the scopes and for the same reason: a client's own
// `w17-label-*` never survives the edge ([SanitizeGatewayMD] clears the
// namespace before the gateway stamps its own), so everything reaching this
// relay is gateway-written.
//
// The verified principal wins. When the incoming side carries any of these
// keys, the outgoing side's copy of the whole relayed set is REPLACED by the
// incoming one: an outgoing value for a relayed key is overwritten, and an
// outgoing-only relayed key (a scope or label the verified principal does not
// carry) is dropped. Nothing on the outgoing side distinguishes a deliberate
// override from a context reused across requests, and the second is the
// dangerous one — a stale `x-w17-scope-*` riding along with a different
// caller's envelope would scope the next hop to someone else's rows. Every
// other outgoing key (paging, tracing, locale, tx routing) is kept as is.
//
// Calling a downstream tier as a DIFFERENT principal is therefore an explicit
// act: drop the principal first with [Without] (or name the user with
// [ActAs]). When ctx carries no incoming principal (an unauthenticated /
// gateway-bypassed call, or the gateway itself, which stamps the outgoing side
// directly) the context is returned unchanged, so downstream scope guards
// still fail closed and the gateway's own stamps travel as written.
//
// The forward is idempotent and safe to apply on every hop: values are never
// duplicated.
//
// Trust boundary: the relayed keys are an unsigned envelope. A backend trusts
// them because only the gateway can put them on a request — it strips the
// namespaces from client input ([SanitizeGatewayMD]) — and because backend
// tiers are reachable only from trusted tiers. Any peer that can open a gRPC
// connection to a backend can stamp them itself; see the package doc.
func ForwardToOutgoing(ctx context.Context) context.Context {
	// One copy of the incoming side (every key lower-cased): a namespace
	// has no narrower public read. Its lists are this call's own, so the
	// relayed ones go onto the outgoing side as they are.
	var relayed metadata.MD
	if m := callmeta.Bound(ctx); m != nil {
		// The call's typed metadata, in place: its lists are capped and
		// never written, so they go onto the outgoing side as they are.
		m.RangeWire(func(key string, vals []string) bool {
			if isRelayedKey(key) {
				if relayed == nil {
					relayed = metadata.MD{}
				}
				relayed[key] = vals
			}
			return true
		})
	} else {
		in, ok := metadata.FromIncomingContext(ctx)
		if !ok {
			return ctx
		}
		for key, vals := range in {
			if len(vals) > 0 && isRelayedKey(key) {
				if relayed == nil {
					relayed = metadata.MD{}
				}
				relayed[key] = vals
			}
		}
	}
	if len(relayed) == 0 {
		return ctx
	}
	out, _ := metadata.FromOutgoingContext(ctx)
	next := metadata.MD{}
	for key, vals := range out {
		if isRelayedKey(strings.ToLower(key)) {
			continue
		}
		next[key] = append([]string(nil), vals...)
	}
	for key, vals := range relayed {
		next[key] = vals
	}
	return metadata.NewOutgoingContext(ctx, next)
}

// isRelayedKey reports whether a (lowercase) metadata key is one of the
// gateway stamps [ForwardToOutgoing] relays.
func isRelayedKey(key string) bool {
	return key == userMetadataKey ||
		key == DataScopeMetadataKey ||
		key == DeviceMetadataKey ||
		key == MintKeyMetadataKey ||
		key == AudienceKey ||
		key == MembershipKindsKey ||
		key == OrgFromKey ||
		key == HostKey ||
		key == RestPrefixKey ||
		key == KindKey ||
		strings.HasPrefix(key, scopeKeyPrefix) ||
		strings.HasPrefix(key, LabelKeyPrefix)
}
