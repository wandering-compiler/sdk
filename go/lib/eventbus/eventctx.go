package eventbus

import (
	"context"
	"strings"

	"google.golang.org/grpc/metadata"

	"github.com/wandering-compiler/sdk/go/internal/callmeta"
	"github.com/wandering-compiler/sdk/go/lib/principal"
)

// LabelKeyPrefix is the gRPC metadata prefix carrying an event's
// BROADCAST labels: `w17-label-<name>`. The gateway stamps one entry per
// entry in the verified principal's `AuthResp.labels`, and the /w17-events
// hub matches an event's labels against each connected principal's before
// delivering.
//
// Re-exported, not redeclared: the namespace is OWNED by the gateway side
// ([principal.LabelKeyPrefix]), which also strips it off a client's
// metadata. Two spellings of a reserved prefix are two chances to disagree
// about what is reserved.
const LabelKeyPrefix = principal.LabelKeyPrefix

// rangeContext ranges over THE ONE metadata side an event's context data is read
// from, for every emit tier and for the reserved invalidate topic alike.
//
// Incoming first, outgoing second, and never a merge of the two:
//
//   - a SERVER-tier emit fires inside a handler that RECEIVED the call, so
//     the gateway's stamps (x-w17-user, x-w17-scope-*, w17-label-*, trace
//     context) arrived as INCOMING metadata;
//   - a GATEWAY-tier emit fires from the handler that just BUILT the
//     outgoing context it is about to forward on, so nothing has arrived
//     and the same stamps are OUTGOING.
//
// Reading a different side per field is what made these two diverge: the
// labels reader was fixed to consult both sides and the metadata reader
// beside it was not, so every REST/MCP gateway-tier event shipped a
// labelled envelope with an EMPTY Metadata map — and subscriber dispatch
// reinjects exactly that map to carry `x-w17-scope-*` into the handler
// call, so a subscriber on such an event was denied by the scope guard
// three services from the cause. One chooser means the envelope's fields
// can no longer describe two different requests.
//
// Not a merge, deliberately: on the rpc tier both sides are populated and
// only one of them is the sanitized copy the gateway stamped its verified
// principal onto (the interceptor installs it on BOTH sides for exactly
// this reason — see principal.WithGatewayMD). Merging would let whichever
// side is not that copy contribute keys.
//
// fn only reads what it is handed: the side's typed Meta, in place. The
// outgoing side is read as a call made with ctx carries it
// (callmeta.ForHop: with the trace context and chain of that call).
func rangeContext(ctx context.Context, fn func(key string, vals []string) bool) bool {
	m := contextMeta(ctx)
	if m.Empty() {
		return false
	}
	m.RangeWire(fn)
	return true
}

// contextMeta is the side [rangeContext] reads, as a Meta (nil when none).
func contextMeta(ctx context.Context) *callmeta.Meta {
	if m := callmeta.Incoming(ctx); !m.Empty() {
		return m
	}
	return callmeta.ForHop(ctx)
}

// MetadataFromContext snapshots the originating RPC's gRPC metadata into a
// flat string→string map for `Event.Metadata`.
//
// What is carried: everything an event legitimately needs on the far side —
// the gateway-stamped principal and scopes (`x-w17-*`), broadcast labels
// (`w17-label-*`), locale (`w17-language`, `w17-format-locale`), trace and
// correlation context (`traceparent`, `tracestate`, `baggage`,
// `x-request-id`) and any custom header the API declares for propagation.
//
// What is not: transport-internal keys and credentials ([ReservedMetadataKey]).
// The map is persisted with the event — in the broker stream and in the
// dead-letter stream, possibly for a long time — and replayed into every
// subscriber's context, so a request credential copied here would outlive the
// request and reach code that was never its audience. Subscribers do not
// authenticate with the caller's credential: the gateway-verified principal
// travels in the `x-w17-*` keys.
//
// Multi-value keys collapse to ONE value, chosen the way that key's reader on
// the subscriber side chooses, so the emitter and every subscriber interpret
// the same request identically:
//
//   - the gateway-owned namespaces (`x-w17-*`, `w17-label-*`) keep the FIRST
//     value, as [principal.UserID], [principal.Scope] and [LabelsFromContext]
//     read them (the gateway sets them single-valued anyway);
//   - every other key keeps the LAST value — the metadata convention where a
//     declared binding is appended after any value an earlier layer wrote, and
//     the one the locale readers (`i18n.LocaleFromContext`,
//     `i18n.FormatLocaleFromContext`) follow. Keeping the first value here
//     rendered a subscriber's messages in a different language than the
//     emitter's.
//
// Returns nil when ctx carries no metadata on either side (an emit
// triggered outside an RPC scope). Subscriber dispatch treats nil and
// empty identically.
//
// The generated emit helpers (server tier and gateway tier) call this;
// keeping the body here rather than rendering it into each bundle is what
// keeps the two tiers from drifting apart again.
func MetadataFromContext(ctx context.Context) map[string]string {
	var flat map[string]string
	ok := rangeContext(ctx, func(k string, vs []string) bool {
		if v, ok := MetadataEntry(k, vs); ok {
			if flat == nil {
				flat = make(map[string]string, 8)
			}
			flat[k] = v
		}
		return true
	})
	if ok && flat == nil {
		flat = map[string]string{}
	}
	return flat
}

// MetadataFromMD is [MetadataFromContext] for metadata already in hand —
// what the call's incoming (or the handler's outgoing) metadata was — with
// the same filter and the same choice of value per key, without the copy a
// context lookup makes. md is only read. nil when md is empty, as
// MetadataFromContext answers for a context without metadata.
//
// A context's metadata is read with its keys lower-cased; an md with an
// upper-case key is read through exactly that path, so the answer is the
// same whatever md holds.
func MetadataFromMD(md metadata.MD) map[string]string {
	if len(md) == 0 {
		return nil
	}
	if !MetadataIsLower(md) {
		return MetadataFromContext(callmeta.WithIncoming(context.Background(), callmeta.Parse(md)))
	}
	return flattenMD(md)
}

// MetadataFromMeta is [MetadataFromContext] for a call's typed metadata
// already in hand (the SDK's records keep it): the same filter and the same
// choice of value per key. nil when m is empty.
func MetadataFromMeta(m *callmeta.Meta) map[string]string {
	if m.Empty() {
		return nil
	}
	flat := make(map[string]string, 8)
	m.RangeWire(func(k string, vs []string) bool {
		if v, ok := MetadataEntry(k, vs); ok {
			flat[k] = v
		}
		return true
	})
	return flat
}

// MetadataIsLower reports whether every key of md is lower case: md is
// then filtered as it is ([MetadataEntry] per key), as a context reads it.
// One that is not is read through [MetadataFromMD], which lower-cases it
// first.
func MetadataIsLower(md metadata.MD) bool {
	for k := range md {
		if hasUpper(k) {
			return false
		}
	}
	return true
}

// MetadataEntry is the envelope filter for ONE key of lower-cased
// metadata ([MetadataIsLower]): the value key k carries in an event's
// Metadata, and whether it is carried at all — never a reserved key
// ([ReservedMetadataKey]) nor one without a value; the first value of a
// gateway-owned key, the last non-blank value of any other
// ([MetadataFromContext]). [MetadataFromMD] is it over every key; a
// serializer that writes the entries straight from md (the system events'
// encoder) calls it per key so the two cannot choose differently.
func MetadataEntry(k string, vs []string) (string, bool) {
	if len(vs) == 0 {
		return "", false
	}
	switch metadataVerdict(k) {
	case verdictFirst:
		if vs[0] == "" && (strings.HasPrefix(k, callmeta.ScopePrefix) || strings.HasPrefix(k, LabelKeyPrefix)) {
			// An empty scope or label names nothing (callmeta.NamedAbsent):
			// never in an event, whichever form the metadata is read in.
			return "", false
		}
		return vs[0], true
	case verdictFirstTrimmed:
		// Read as its reader reads it (principal.Host, principal.Audience:
		// trimmed); blank is none.
		v := strings.TrimSpace(vs[0])
		return v, v != ""
	case verdictLast:
		return lastNonEmpty(vs), true
	}
	return "", false
}

func hasUpper(s string) bool {
	for i := 0; i < len(s); i++ {
		if c := s[i]; c >= 'A' && c <= 'Z' {
			return true
		}
	}
	return false
}

// flattenMD is the envelope filter over lower-cased metadata.
func flattenMD(md metadata.MD) map[string]string {
	flat := make(map[string]string, len(md))
	for k, vs := range md {
		if v, ok := MetadataEntry(k, vs); ok {
			flat[k] = v
		}
	}
	return flat
}

// lastNonEmpty is the last value that is not blank, else the last value:
// the locale readers skip an empty value the same way.
func lastNonEmpty(vs []string) string {
	for i := len(vs) - 1; i >= 0; i-- {
		if strings.TrimSpace(vs[i]) != "" {
			return vs[i]
		}
	}
	return vs[len(vs)-1]
}

// reservedMetadataKeys are transport-internal headers that must never ride an
// event envelope, whatever the originating request happened to carry.
//
// `w17-tx-id` is the one that matters and the reason this list exists. An
// emit is DEFERRED UNTIL COMMIT, so the transaction named in the originating
// request is settled before any subscriber sees the event — while generated
// dispatch replays this map into the subscriber's context wholesale, which
// makes the subscriber look like a participant in a transaction that is over.
// A subscriber never asserts a transaction; one was being handed to it.
//
// Kept as a literal rather than imported from `service/tx/txregistry` on
// purpose, and the import is avoided in BOTH directions: `lib/` does not
// depend on `service/`, and a test-only import the other way would drag NATS
// and its dependencies into the go.sum of every downstream module — `go mod
// tidy` keeps sums sufficient to test dependencies, so plugin modules would
// inherit the broker stack from an assertion. Both ends pin the same literal
// instead; `txregistry.TestHeaderName_IsTheStrippedEnvelopeKey` fails on a
// rename and points here.
//
// `w17-conn-id` travels with the transaction id: it is the routing token that
// pins a call to the storage connection holding the transaction. Replayed into
// a subscriber it would pin the subscriber's own storage calls to a
// connection that belongs to a settled transaction. `distx.ConnIDHeader` is
// pinned the same way (`TestConnIDHeader_IsTheStrippedEnvelopeKey`).
var reservedMetadataKeys = map[string]bool{
	"w17-tx-id":   true,
	"w17-conn-id": true,
	// The system events' chain (sysevents.OriginsKey): runtime plumbing,
	// never an event's metadata.
	"w17-origins": true,
	// The entry point of the emitting call (principal.EntryKey). A
	// subscriber is an entry of its own — the generated dispatch stamps it
	// for each delivery — so the emitter's must never reach it: replayed, it
	// would let a subscriber start a transition restricted to the method
	// that emitted the event.
	"x-w17-entry": true,
}

// credentialHeaders are request headers that carry a credential by
// definition, matched by exact (lower-case) name.
var credentialHeaders = map[string]bool{
	"authorization":       true,
	"proxy-authorization": true,
	"cookie":              true,
	"set-cookie":          true,
	// The gateway's own slot for a credential lifted out of a URL; it is
	// in the gateway-owned namespace, so it is named here explicitly rather
	// than caught by the segment rule below.
	"x-w17-credential": true,
	// A DPoP proof (RFC 9449), sent next to `authorization: DPoP <token>`:
	// a signed JWS bound to this request.
	"dpop": true,
	// The environment gate's credential (lib/envgate), for a caller whose
	// Authorization is taken; the gate consumes it, named here all the same.
	"w17-basic-auth": true,
}

// credentialNameSegments flag a header as credential-bearing when any
// `-`/`_`-separated segment of its name is one of them: `x-api-key`,
// `x-auth-token`, `x-amz-security-token`, `x-session-id`, `x-csrf-token`,
// `x-client-secret`, and the usual webhook and vendor shapes:
// `x-hub-signature`, `x-access-key`, `x-signing-key`, `x-user-pass`,
// `x-otp`, `x-bearer`. Whole segments, not substrings, so ordinary names
// that merely contain the letters (`x-author-id`, `x-keyboard-layout`) keep
// travelling.
var credentialNameSegments = map[string]bool{
	"auth":          true,
	"authorization": true,
	"apikey":        true,
	"bearer":        true,
	"cookie":        true,
	"credential":    true,
	"credentials":   true,
	"jwt":           true,
	"key":           true,
	"otp":           true,
	"pass":          true,
	"passwd":        true,
	"password":      true,
	"pwd":           true,
	"secret":        true,
	"session":       true,
	"signature":     true,
	"token":         true,
}

// grpcGatewayHeaderPrefix is the prefix grpc-gateway puts on the permanent
// HTTP headers it forwards (`grpcgateway-cookie`); the name behind it is
// classified like the bare header.
const grpcGatewayHeaderPrefix = "grpcgateway-"

// isCredentialKey reports whether a metadata key carries a request
// credential. The gateway-owned namespaces never do — they hold the verified
// principal, scopes and labels a subscriber needs — so they are exempt from
// the segment rule even when a declared scope or label name happens to
// contain a flagged word; only the exact names above apply to them.
func isCredentialKey(k string) bool {
	k = strings.TrimPrefix(strings.ToLower(strings.TrimSpace(k)), grpcGatewayHeaderPrefix)
	if credentialHeaders[k] {
		return true
	}
	if principal.IsGatewayOwnedKey(k) {
		return false
	}
	// The `-`/`_`/`.`-separated segments, walked in place (empty segments
	// skipped, as strings.FieldsFunc skips them).
	prev := ""
	for rest := k; rest != ""; {
		i := strings.IndexAny(rest, "-_.")
		seg := rest
		if i >= 0 {
			seg, rest = rest[:i], rest[i+1:]
		} else {
			rest = ""
		}
		if seg == "" {
			continue
		}
		if credentialNameSegments[seg] {
			return true
		}
		if prev == "api" && seg == "key" {
			return true
		}
		prev = seg
	}
	return false
}

// ReservedMetadataKey reports whether a metadata key must be stripped from an
// event envelope: a transport-internal key (`w17-tx-id`) or a request
// credential (`authorization`, `cookie`, `x-api-key`, `*-token`, …).
//
// Generated subscriber dispatch applies the same predicate when it replays
// `Event.Metadata` into the handler's context, so envelopes persisted before
// a key was added here are filtered on delivery too. The transaction keys
// never get that far: a delivery whose envelope carries one is refused by
// the bus itself (ErrTransactionKeyInEnvelope). Exported also so the
// drift test that owns the transaction key's real definition can check this
// list against it.
//
// The transport's own keys (callmeta.TransportKey: `:authority`,
// `content-type`, `user-agent`, `grpc-*`, …) are reserved too: grpc-go's
// server adds them to a call served over a wire and an in-process call has
// none, so an envelope that kept them described the deployment's topology,
// not the request (report 01a280aa-0c94, item 2).
func ReservedMetadataKey(k string) bool {
	lk := strings.ToLower(k)
	return reservedMetadataKeys[lk] || callmeta.TransportKey(strings.TrimSpace(lk)) || isCredentialKey(k)
}

// LabelsFromContext extracts the originating request's broadcast labels —
// the [LabelKeyPrefix] metadata entries — into a flat map with the prefix
// stripped, for `Event.Labels` (and for the reserved invalidate topic's
// own labels field).
//
// nil means the event is unlabelled. On a surface that partitions its
// events by label that means the event reaches NOBODY (restgw.entitled):
// an event that cannot be scoped to an organization has no principal it can be
// shown to safely.
func LabelsFromContext(ctx context.Context) map[string]string {
	var labels map[string]string
	rangeContext(ctx, func(k string, vs []string) bool {
		// An empty value is no label, as principal.Label reads it.
		if len(vs) == 0 || vs[0] == "" || len(k) <= len(LabelKeyPrefix) || k[:len(LabelKeyPrefix)] != LabelKeyPrefix {
			return true
		}
		if labels == nil {
			labels = map[string]string{}
		}
		labels[k[len(LabelKeyPrefix):]] = vs[0]
		return true
	})
	return labels
}

// RowScope is one data scope of a model a mutation touched
// (`(w17.db.scope)` entry), for [RowScopes].
type RowScope struct {
	// Name is the scope's name — the AuthResp.scopes key, the
	// `x-w17-scope-<name>` suffix.
	Name string
	// Owner marks an OWNER-axis entry.
	Owner bool
	// Row is the row's own value of the scope's column, read off the
	// mutation's response when it IS the row; "" when it is not.
	Row string
	// Bypassed: the method bypasses this scope (`(w17.db.bypass_scope)`),
	// so storage enforced nothing the request carried.
	Bypassed bool
}

// RowScopes returns the data-scope values of the rows a mutation touched,
// as the storage tier knows them at emit, keyed by scope name — what an
// InvalidateEvent carries in `scopes`, so a hub can deliver it to the
// clients who may READ those rows, whoever wrote them.
//
// Per scope: the row's own value when the response carries the row (Row);
// otherwise the value storage held every touched row to — the request's
// `x-w17-scope-<name>`, which the generated statement both filtered on
// and stamped — unless the method bypasses the scope, or the scope is
// OWNER-axis and the request's range (`x-w17-data-scope` "org" / "all")
// lifted it: then the rows' value is not known and the scope is left out.
// Left out means "not known", never "matches": a hub delivers such an
// event by the scopes it does carry.
func RowScopes(ctx context.Context, scopes []RowScope) map[string]string {
	md := contextMeta(ctx)
	lifted := false
	if v := md.Values(callmeta.DataScope); len(v) == 1 && (v[0] == principal.DataScopeOrg || v[0] == principal.DataScopeAll) {
		lifted = true
	}
	var out map[string]string
	set := func(name, v string) {
		if out == nil {
			out = map[string]string{}
		}
		out[name] = v
	}
	for _, s := range scopes {
		switch {
		case s.Name == "":
		case s.Row != "":
			set(s.Name, s.Row)
		case s.Bypassed || (s.Owner && lifted):
		default:
			if v := md.Lookup(strings.ToLower(principal.ScopeKey(s.Name))); len(v) == 1 && v[0] != "" {
				set(s.Name, v[0])
			}
		}
	}
	return out
}

// RestoreMetadata is ctx carrying an event's persisted metadata (its
// Event.Metadata map) as the originating call's: on the incoming side —
// what the subscriber's handler reads, the storage scope guard included —
// and appended to the outgoing side, so the trace, the scopes and the
// custom values travel on from the handler's own calls — all but the page
// keys, which reach a next call only through paging.Forward, as on every
// other hop (callmeta.Delivered). Keys a delivery
// never restores ([ReservedMetadataKey]: the transaction keys, credentials)
// are dropped, which also covers envelopes persisted before a key was
// reserved. Keys in any case are read, as an old envelope may hold them.
// ctx itself when md is empty. Generated subscriber dispatch calls it.
func RestoreMetadata(ctx context.Context, md map[string]string) context.Context {
	if len(md) == 0 {
		return ctx
	}
	return callmeta.Delivered(ctx, callmeta.ParseEnvelope(md, ReservedMetadataKey))
}
