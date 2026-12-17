// REST → gRPC outgoing-metadata propagation. The
// generated gateway wraps its mux with this middleware when the
// REST registry declares `metadata_propagation`. For every
// configured header the middleware reads the incoming request
// (as `r.Header.Get` would, under the name canonicalised once)
// and, when present + non-empty, appends the value to the
// outgoing gRPC metadata under the lowercase header name (gRPC
// metadata keys are case-insensitive but conventionally
// lowercase) — on the context, or, in its deferred form, in the
// request's per-request state, for the one build of the backend
// call's metadata to include.
//
// Scoped at the api level — replaces the per-method
// `(w17.http_required_headers) → AppendToOutgoingContext` emit
// the gateway used before. Required-ness, format checks,
// and per-method consumption of header values now live on
// `(w17.field)` annotations + explicit `fields[]` HEADER
// bindings (handler-side decode into the request msg).
//
// Defaults match the W3C trace-context + correlation header set
// every observability stack expects (`X-Request-Id`,
// `traceparent`, `tracestate`, `baggage`); the parser resolves
// the final list before reaching the generator, so this
// middleware sees the literal header set to forward.

package restgw

import (
	"context"
	"log"
	"net"
	"net/http"
	"strings"

	"github.com/wandering-compiler/sdk/go/internal/callmeta"
	"github.com/wandering-compiler/sdk/go/internal/reqstate"
	"github.com/wandering-compiler/sdk/go/lib/principal"
	"github.com/wandering-compiler/sdk/go/lib/reqmd"
)

// MetadataPropagationMiddleware forwards a configured set of
// HTTP headers to the outgoing gRPC metadata for every request
// reaching `next`. When `headers` is empty the wrap is a
// pass-through — operators who don't need propagation pay
// nothing.
//
// Header values reach the upstream gRPC handler via
// `metadata.FromIncomingContext`. Key normalisation:
// metadata key = `strings.ToLower(headerName)` (precomputed,
// no per-request allocation).
//
// A forwarded header that takes one value ([ListHeader] is false) and was
// sent more than once refuses the request ([WriteRepeatedHeader]): the
// gateway does not choose which of the values the backend reads.
//
// A credential header ([principal.IsCredentialHeader]: authorization,
// cookie, dpop, …) is never forwarded, whatever the list says, and is
// logged once here: the gateway verifies a credential, the backend gets
// the verified principal.
//
// Headers absent / blank on the incoming request are skipped —
// the middleware never injects empty metadata keys. X-Forwarded-For is
// the exception in both directions: listed, it always carries the
// client address the gateway resolved through its trusted proxies
// ([ClientAddrMiddleware]), whatever the caller sent or omitted.
//
// A header whose metadata key is reserved for the gateway
// ([principal.IsEdgeReservedKey]: `x-w17-user`, `x-w17-scope-*`,
// `w17-label-*`, the transaction keys, `grpcgateway-*`) is never
// forwarded, whatever the list says, and is logged once here. Those
// keys reach the backend only from the gateway's own stamping of the
// verified auth response; forwarded from a client they would be a
// principal or organization scope the caller chose — on a route without
// auth nothing overwrites them, and on one with auth a scope or label
// the response omits keeps the client's value, which the backend reads
// first. The generator refuses such a list too; this is the runtime
// half, for every gateway that does not come from it.
//
// The pairs are appended to the request's context
// (metadata.AppendToOutgoingContext), where any reader finds them. A
// chain whose every reader builds the backend call's metadata through
// [NewOutgoingStamp] (the generated gateway) uses
// [DeferredMetadataPropagationMiddleware] instead, which keeps them in
// the request's state.
func MetadataPropagationMiddleware(headers []string, next http.Handler) http.Handler {
	p := newPropagation(headers)
	if p == nil {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if h := p.repeated(r); h != "" {
			WriteRepeatedHeader(r.Context(), w, h)
			return
		}
		next.ServeHTTP(w, p.attach(r))
	})
}

// DeferredMetadataPropagationMiddleware is [MetadataPropagationMiddleware]
// for a chain that builds every backend call's outgoing metadata through
// this package: it reads the same headers into the same pairs, but keeps
// them in the request's per-request state instead of a context value and
// a copy of the request. The generated gateway's REST chain uses it.
//
// The pairs are part of the request's outgoing metadata, in front of each
// key's other values — exactly where appending them here put them — for
// every reader that asks this package or the SDK layers that read it:
//
//   - [NewOutgoingStamp], the generated handler's one build of the
//     backend call's metadata;
//   - [WithPropagatedMetadata], for a backend call made outside it (an
//     auth call, a download's record gate, [MakeAuthFunc]);
//   - [MetadataDefaultStampMiddleware]'s guard, lib/sysevents' HTTP edge
//     (which attaches them when it sets the call's traceparent) and
//     lib/i18n's locale readers.
//
// A reader that calls metadata.FromOutgoingContext on the request's
// context itself does not see them: such a chain keeps
// [MetadataPropagationMiddleware]. A request without the state (no
// [RecoverPanicMiddleware] or other state-installing layer outside), or
// one whose state already holds pairs (a second propagation layer), has
// them appended to its context as that middleware does. A layer outside
// this one must not write a forwarded key itself: its value would be
// placed after the forwarded one instead of before it (the generated
// chain's outer layers write only gateway-reserved keys, which are never
// forwarded).
func DeferredMetadataPropagationMiddleware(headers []string, next http.Handler) http.Handler {
	p := newPropagation(headers)
	if p == nil {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if h := p.repeated(r); h != "" {
			WriteRepeatedHeader(r.Context(), w, h)
			return
		}
		ctx := r.Context()
		st := reqstate.From(ctx)
		switch {
		case st != nil && st.MDOn && !reqstate.Built(ctx, st):
			// The request keeps its whole outgoing metadata in the state
			// (lib/reqmd): the pairs go after what the layers outside wrote,
			// into room reserved once for every header (the state's array
			// while they fit) instead of growing from nil.
			st.MD = p.read(r, st.MDReserve(2*len(p.headers)))
		case st == nil || len(st.MD) > 0:
			next.ServeHTTP(w, p.attach(r))
			return
		default:
			buf := st.MDBuf[:0]
			if 2*len(p.headers) > len(st.MDBuf) {
				buf = make([]string, 0, 2*len(p.headers))
			}
			st.MD = p.read(r, buf)
		}
		next.ServeHTTP(w, r)
	})
}

// propagation is one propagation layer's configuration, resolved once.
type propagation struct {
	headers  []string // as configured, reserved ones dropped
	canon    []string // the canonical form of each, for r.Header[canon]
	keys     []string // the metadata key of each
	resolved []bool   // Host or X-Forwarded-For: read by headerValue
}

// newPropagation resolves headers; nil when nothing is left to forward.
func newPropagation(headers []string) *propagation {
	headers = withoutReservedHeaders(headers)
	if len(headers) == 0 {
		return nil
	}
	p := &propagation{
		headers:  headers,
		canon:    make([]string, len(headers)),
		keys:     make([]string, len(headers)),
		resolved: make([]bool, len(headers)),
	}
	for i, h := range headers {
		p.canon[i] = http.CanonicalHeaderKey(h)
		p.keys[i] = metadataKeyFor(h)
		p.resolved[i] = strings.EqualFold(h, "host") || strings.EqualFold(h, "x-forwarded-for")
	}
	return p
}

// repeated is the first forwarded header that is single-valued and was sent
// more than once ([SingleHeader]), "" when none: the request is refused
// rather than one of its values forwarded. Host and X-Forwarded-For are the
// gateway's own resolution, never a client's line read as is.
func (p *propagation) repeated(r *http.Request) string {
	for i, canon := range p.canon {
		if !p.resolved[i] && repeated(r.Header, canon) {
			return canon
		}
	}
	return ""
}

// read appends the request's pairs (key, value) to buf and returns it.
func (p *propagation) read(r *http.Request, buf []string) []string {
	for i := range p.headers {
		if v := p.value(r, i); v != "" {
			buf = append(buf, p.keys[i], v)
		}
	}
	return buf
}

// attach returns r with the request's pairs appended to its outgoing
// metadata (r itself when there are none).
func (p *propagation) attach(r *http.Request) *http.Request {
	// The pairs on the stack: the append copies them.
	var stack [12]string
	buf := stack[:0]
	if 2*len(p.headers) > len(stack) {
		buf = make([]string, 0, 2*len(p.headers))
	}
	pairs := p.read(r, buf)
	if len(pairs) == 0 {
		return r
	}
	return r.WithContext(appendOutgoing(r.Context(), pairs...))
}

// value reads header i to forward: Host and X-Forwarded-For as
// [headerValue] resolves them, any other header as r.Header.Get reads it,
// under its name canonicalised once instead of on every call.
func (p *propagation) value(r *http.Request, i int) string {
	if p.resolved[i] {
		return headerValue(r, p.headers[i])
	}
	if vs := r.Header[p.canon[i]]; len(vs) > 0 {
		return vs[0]
	}
	return ""
}

// WithPropagatedMetadata returns ctx carrying on its outgoing metadata the
// request's metadata kept in its state (lib/reqmd: the headers a
// [DeferredMetadataPropagationMiddleware] kept, and under
// [RequestMetadataMiddleware] everything the layers wrote and the
// call-scoped keys) — ctx itself when it carries it already, or there is
// none. A backend call made with a request's context outside the generated
// handler's build (an auth call, a download's record gate) is made with
// it, so the call carries what the layers used to put on the context.
func WithPropagatedMetadata(ctx context.Context) context.Context {
	return reqmd.Outgoing(ctx)
}

// RequestMetadataMiddleware makes every layer inside it keep the request's
// outgoing metadata in its per-request state, built once per backend call
// (lib/reqmd.Middleware). The generated gateway mounts it right inside
// [ClientAddrMiddleware], outside every layer that writes the metadata.
func RequestMetadataMiddleware(next http.Handler) http.Handler {
	return reqmd.Middleware(next)
}

// metadataKeyFor is the gRPC metadata key a forwarded header travels under:
// its lower-cased name, except for the two the gRPC hop owns. `host` is the
// transport's :authority (the backend's address) and `user-agent` is replaced
// by the client's own ("grpc-go/…"), so forwarded under their own names the
// browser's values never arrive. They travel as x-forwarded-host and
// x-forwarded-user-agent instead (found live by examples/auth-proof: every
// device was labelled grpc-go, and a sign-up never saw its Host).
func metadataKeyFor(header string) string {
	switch k := strings.ToLower(header); k {
	case "host":
		return "x-forwarded-host"
	case "user-agent":
		return "x-forwarded-user-agent"
	default:
		return k
	}
}

// headerValue reads a header to forward. Go keeps the request's Host out of
// r.Header (it is r.Host), so Host read from the map was always empty.
func headerValue(r *http.Request, header string) string {
	if strings.EqualFold(header, "host") {
		// The host the request arrived on as ClientAddrMiddleware resolved
		// it (a trusted peer's X-Forwarded-Host, else Host; lower-case, no
		// port), not r.Host: behind a same-origin proxy that calls the
		// gateway on its internal address, r.Host is that address and a
		// backend taking the tenant from the host saw the gateway's name.
		// Only when ClientAddrMiddleware did not run is r.Host used.
		if h := RequestHostFrom(r.Context()); h != "" {
			return h
		}
		return r.Host
	}
	if strings.EqualFold(header, "x-forwarded-for") {
		// The client's address as the gateway RESOLVED it (the trusted
		// proxies' hops believed, nothing else), never the header as the
		// caller wrote it: a backend reading x-forwarded-for records it as
		// the client — the auth plugin's device and sign-in IP — and a
		// raw header let a direct caller name any address it liked. Only
		// when ClientAddrMiddleware did not run is the peer used.
		if a := ClientAddrFrom(r.Context()); a != "" {
			return a
		}
		if host, _, err := net.SplitHostPort(r.RemoteAddr); err == nil {
			return host
		}
		return ""
	}
	return r.Header.Get(header)
}

// withoutReservedHeaders drops the propagation entries whose metadata key
// the gateway reserves, logging each one. Returns headers itself when
// nothing is dropped.
func withoutReservedHeaders(headers []string) []string {
	for i, h := range headers {
		if !neverForwarded(h) {
			continue
		}
		kept := append(make([]string, 0, len(headers)-1), headers[:i]...)
		for _, h := range headers[i:] {
			if neverForwarded(h) {
				logReservedMetadataKey("propagation header", h)
				continue
			}
			kept = append(kept, h)
		}
		return kept
	}
	return headers
}

// neverForwarded reports whether the header h may never be forwarded to a
// backend: its metadata key is the gateway's ([principal.IsEdgeReservedKey])
// or the transport's (content-type, te, a grpc-* key: callmeta.
// TransportKey — Host and User-Agent travel as x-forwarded-host and
// x-forwarded-user-agent, [metadataKeyFor]), or it carries a credential
// ([principal.IsCredentialHeader]).
func neverForwarded(h string) bool {
	k := metadataKeyFor(h)
	return principal.IsEdgeReservedKey(k) || principal.IsCredentialHeader(h) || callmeta.TransportKey(k)
}

// logReservedMetadataKey reports a configuration entry that targets a
// gateway-reserved metadata key and is therefore ignored.
func logReservedMetadataKey(what, key string) {
	log.Printf("restgw: metadata %s %q targets a gateway-reserved key or a credential and is ignored; x-w17-*, w17-label-*, the transaction keys and grpcgateway-* are set only by the gateway itself, never from a client header, and a credential (authorization, cookie, dpop) is the gateway's to verify, never forwarded", what, key)
}
