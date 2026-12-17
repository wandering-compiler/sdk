// HTTP→gRPC metadata RENAMING + default-value seed
// stamping. Sibling of [MetadataPropagationMiddleware] which
// forwards headers verbatim under a lower-cased key. The
// renaming middleware maps each HTTP header to a different
// metadata key (e.g. Accept-Language → w17-language); the
// default-stamp middleware seeds a metadata key with a fallback
// value only when nothing upstream has already populated it.
//
// Both middlewares are pass-through when their config is empty
// — operators who don't opt into rename / default seed pay
// nothing.
//
// Ordering convention (gateway main template wires them in
// this order between MetadataPropagationMiddleware and the
// router):
//
//   MetadataPropagation → MetadataRename → MetadataDefaultStamp → router
//
// So consumer-side last-value-wins ordering ends up:
//
//   verbatim header forward (lowest precedence)
//   → rename (outranks verbatim when both target same key; within
//     the rename list itself, later entries outrank earlier ones,
//     which is why the parser emits an AUTO-INSTALLED rule such as
//     Accept-Language → w17-language FIRST and the author's own
//     entries after it)
//   → handler-level metadata_bindings emit (per-endpoint,
//     outranks all upstream values when fired; it is emitted inside
//     the handler, so it can only ever append last)
//   → default stamp, which writes ONLY a key nothing above wrote —
//     a gap-filler, never a competitor. Its guard reads
//     `metadata.FromOutgoingContext`, which DOES observe pairs an
//     earlier middleware appended (grpc-go merges `raw.added`), so
//     the fallback cannot land on top of a caller's choice.
//
// A deferred propagation layer ([DeferredMetadataPropagationMiddleware])
// keeps the verbatim forwards in the request's state instead of on the
// context; they still come first, in front of every value above, in the
// one build of the backend call's metadata ([NewOutgoingStamp]).
//
// Nothing in the chain OVERWRITES: every writer appends. Consumers
// reading the metadata key must therefore pick the LAST value of
// `md.Get(key)` to honour this precedence — that is what
// `i18n.LocaleFromContext` and `i18n.FormatLocaleFromContext` do for
// the two locale keys.

package restgw

import (
	"net/http"
	"strings"

	"github.com/wandering-compiler/sdk/go/internal/callmeta"
	"github.com/wandering-compiler/sdk/go/internal/reqstate"
	"github.com/wandering-compiler/sdk/go/lib/httpheader"
	"github.com/wandering-compiler/sdk/go/lib/principal"
	"github.com/wandering-compiler/sdk/go/lib/reqmd"
)

// HeaderRenameRule is one HTTP header → gRPC metadata key
// renaming entry. Parser resolves both author-declared and
// auto-installed (e.g. Accept-Language → w17-language) rules
// into a flat list; the generator emits the list into the
// middleware config.
type HeaderRenameRule struct {
	// HTTP is the HTTP header name (case-insensitive match
	// via http.Header semantics).
	HTTP string

	// Metadata is the target gRPC metadata key (lowercase
	// ASCII per gRPC convention).
	Metadata string
}

// MetadataRenameMiddleware appends the matching HTTP header
// value to the outgoing gRPC metadata under the rule's target
// key. Multiple rules may map distinct HTTP headers to the
// same metadata key — the last present header's value lands
// last (consumer-side last-wins).
//
// Empty rules list returns `next` unchanged — operators
// without rename rules pay nothing.
//
// Headers absent / blank on the incoming request are skipped
// (the middleware never injects empty metadata values).
//
// A rule whose TARGET is a gateway-reserved key
// ([principal.IsEdgeReservedKey]) is dropped and logged, for the
// reason [MetadataPropagationMiddleware] gives: renaming an innocuous
// client header into `x-w17-user` is the same forgery under another
// name. So is a rule whose SOURCE or target is a credential header
// ([principal.IsCredentialHeader]): renamed, a credential is still the
// caller's credential.
//
// A source header that takes one value ([ListHeader] is false) and was
// sent more than once refuses the request ([WriteRepeatedHeader]).
func MetadataRenameMiddleware(rules []HeaderRenameRule, next http.Handler) http.Handler {
	rules = withoutReservedRenames(rules)
	if len(rules) == 0 {
		return next
	}
	// The HTTP names canonicalised once, into a copy (the caller's slice is
	// left as it was): the per-request reads index the header map — what
	// Header.Get finds — without canonicalising each name every time.
	canon := make([]HeaderRenameRule, len(rules))
	for i, rule := range rules {
		canon[i] = HeaderRenameRule{HTTP: http.CanonicalHeaderKey(rule.HTTP), Metadata: rule.Metadata}
	}
	rules = canon
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		for _, rule := range rules {
			if repeated(r.Header, rule.HTTP) {
				WriteRepeatedHeader(r.Context(), w, rule.HTTP)
				return
			}
		}
		if ctx := r.Context(); reqmd.On(ctx) {
			// The request keeps its metadata in its state (lib/reqmd).
			for _, rule := range rules {
				if v := httpheader.First(r.Header, rule.HTTP); v != "" {
					reqmd.Append(ctx, rule.Metadata, v)
				}
			}
			next.ServeHTTP(w, r)
			return
		}
		var pairs []string
		for _, rule := range rules {
			v := httpheader.First(r.Header, rule.HTTP)
			if v == "" {
				continue
			}
			pairs = append(pairs, rule.Metadata, v)
		}
		if len(pairs) > 0 {
			r = r.WithContext(appendOutgoing(r.Context(), pairs...))
		}
		next.ServeHTTP(w, r)
	})
}

// DefaultMetadataStamp is one (key, value) fallback entry —
// the value lands on the outgoing gRPC metadata under `Key`
// only when no upstream middleware has already populated that
// key.
type DefaultMetadataStamp struct {
	// Key is the target gRPC metadata key (lowercase ASCII).
	Key string

	// Value is the default value to stamp when Key is absent
	// from the outgoing metadata.
	Value string
}

// MetadataDefaultStampMiddleware seeds the outgoing gRPC
// metadata with a per-key fallback value when that key has not
// been populated by upstream middleware. Used for surface-
// level defaults like `w17-language: <RestApi.default_language>`
// — the request's Accept-Language → w17-language rename (or an
// explicit URL routing) wins when present; this middleware
// fills the gap when none of those fired.
//
// Empty stamps list returns `next` unchanged.
//
// Per-key existence check is via `metadata.FromOutgoingContext`,
// plus the headers a [DeferredMetadataPropagationMiddleware] kept in
// the request's state. When the key already has at least one value,
// this middleware is a no-op for that key.
//
// A stamp on a gateway-reserved key ([principal.IsEdgeReservedKey])
// is dropped and logged. A default principal, scope or label would
// land on exactly the requests auth did not vouch for — the
// unauthenticated ones, and the scopes a resolver left unset on
// purpose so the scoped read fails closed.
func MetadataDefaultStampMiddleware(stamps []DefaultMetadataStamp, next http.Handler) http.Handler {
	stamps = withoutReservedStamps(stamps)
	if len(stamps) == 0 {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		if reqmd.On(ctx) {
			// The request keeps its metadata in its state (lib/reqmd): the
			// guard reads it through the library's view, and every stamp is
			// decided against what the layers outside wrote before any is
			// added, as the context's copy decided them.
			var miss [8]bool
			missing := miss[:0]
			if len(stamps) > len(miss) {
				missing = make([]bool, 0, len(stamps))
			}
			for _, s := range stamps {
				missing = append(missing, !reqmd.Has(ctx, s.Key))
			}
			for i, s := range stamps {
				if missing[i] {
					reqmd.Append(ctx, s.Key, s.Value)
				}
			}
			next.ServeHTTP(w, r)
			return
		}
		out := callmeta.Outgoing(ctx)
		// The headers a deferred propagation layer kept in the request's
		// state are written too, as if they were on the context.
		var propagated []string
		if st := reqstate.Pending(ctx); st != nil {
			propagated = st.MD
		}
		var pairs []string
		for _, s := range stamps {
			if len(out.Lookup(strings.ToLower(s.Key))) == 0 && !reqstate.HasKey(propagated, s.Key) {
				pairs = append(pairs, s.Key, s.Value)
			}
		}
		if len(pairs) > 0 {
			r = r.WithContext(appendOutgoing(ctx, pairs...))
		}
		next.ServeHTTP(w, r)
	})
}

// withoutReservedRenames drops the rename rules whose target metadata key
// the gateway reserves, logging each one.
func withoutReservedRenames(rules []HeaderRenameRule) []HeaderRenameRule {
	var kept []HeaderRenameRule
	for i, rule := range rules {
		if principal.IsEdgeReservedKey(rule.Metadata) || principal.IsCredentialHeader(rule.Metadata) || principal.IsCredentialHeader(rule.HTTP) || callmeta.TransportKey(strings.ToLower(rule.Metadata)) {
			if kept == nil {
				kept = append(make([]HeaderRenameRule, 0, len(rules)), rules[:i]...)
			}
			logReservedMetadataKey("rename", rule.HTTP+" → "+rule.Metadata)
			continue
		}
		if kept != nil {
			kept = append(kept, rule)
		}
	}
	if kept == nil {
		return rules
	}
	return kept
}

// withoutReservedStamps drops the default stamps on a gateway-reserved
// metadata key, logging each one.
func withoutReservedStamps(stamps []DefaultMetadataStamp) []DefaultMetadataStamp {
	var kept []DefaultMetadataStamp
	for i, s := range stamps {
		if principal.IsEdgeReservedKey(s.Key) || principal.IsCredentialHeader(s.Key) || callmeta.TransportKey(strings.ToLower(s.Key)) {
			if kept == nil {
				kept = append(make([]DefaultMetadataStamp, 0, len(stamps)), stamps[:i]...)
			}
			logReservedMetadataKey("default stamp", s.Key)
			continue
		}
		if kept != nil {
			kept = append(kept, s)
		}
	}
	if kept == nil {
		return stamps
	}
	return kept
}
