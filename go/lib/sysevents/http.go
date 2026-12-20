package sysevents

import (
	"bufio"
	"context"
	"errors"
	"log"
	"net"
	"net/http"
	"net/netip"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"

	"github.com/wandering-compiler/sdk/go/internal/callmeta"
	"github.com/wandering-compiler/sdk/go/internal/reqstate"
	"github.com/wandering-compiler/sdk/go/lib/httpheader"
	"github.com/wandering-compiler/sdk/go/lib/ratelimit"
	"github.com/wandering-compiler/sdk/go/lib/redact"
	syseventspb "github.com/wandering-compiler/sdk/go/pb/w17/sysevents"
)

// HTTP edges (REST, admin, MCP over HTTP): the middleware around the
// surface sees the request's client, its route's status and the requests
// refused before any handler ran; the generated handler inside it knows
// the method, the messages and the outcome, and tells the request's
// [Call]. One request is one event, enqueued when the request ends into
// the same queues, under the same overload rule and batching, as the
// Recorder's gRPC calls.

// Purpose is what a call is recorded for (Edge.purposes).
type Purpose = syseventspb.Purpose

// The purposes a surface or method declares.
const (
	PurposeMarketing = syseventspb.Purpose_PURPOSE_MARKETING
	PurposeAudit     = syseventspb.Purpose_PURPOSE_AUDIT
)

// HTTPOptions configure [Recorder.HTTPMiddleware].
type HTTPOptions struct {
	// Origin is the surface's origin (OriginREST, OriginAdmin, …).
	// "" → the Recorder's Config.Origin.
	Origin string
	// OriginOf, when set, chooses the origin per request — the generated
	// command-line client's calls are origin cli ([OriginByUserAgent]);
	// "" → Origin.
	OriginOf func(r *http.Request) string
	// TrustedProxies are the proxies whose X-Forwarded-For is believed
	// when the client's address is read — as the rate limiter reads it
	// (ratelimit.ClientIP).
	TrustedProxies []netip.Prefix
	// RequestIDHeader names the header carrying the request's id
	// (Edge.request_id). "" → none is read.
	RequestIDHeader string
	// RequestIDFrom, when set, reads the request's id from its context —
	// where an outer middleware that assigns one when the client sent none
	// keeps it; a non-empty answer wins over RequestIDHeader.
	RequestIDFrom func(ctx context.Context) string
	// Purposes is what the request is recorded for (Edge.purposes); nil →
	// none declared. Called once per request, before the handler; the
	// handler's [Call.SetPurposes] (or [Call.Describe]) replaces it.
	Purposes func(r *http.Request) []Purpose
}

// Call is one HTTP request as its handler describes it to the middleware.
// [CallFrom] gives it to the handler; its methods are safe on a nil *Call
// (no middleware, or system events off), so a handler calls them
// unconditionally.
//
// The messages are kept as pointers and encoded — redacted — in the
// background after the request ended, as the gRPC interceptors' are: a
// handler must not change a request or response after handing it over.
type Call struct {
	mu        sync.Mutex
	method    string
	typeID    uint64
	route     string
	req, resp proto.Message
	// respWire is the body the edge sent for resp, copied, when respWired:
	// recorded as it is instead of resp being encoded (SetSentResponse).
	respWire  []byte
	respWired bool
	code      codes.Code
	consent   *bool
	refused   bool
	md        *callmeta.Meta
	err       error
	stream    atomic.Bool
	in, out   atomic.Uint32
	// purposes replace the middleware's when purposesSet.
	purposes    []Purpose
	purposesSet bool
	// keepResponse: the described method records its response (SetResult).
	keepResponse bool
	// sync: the described method is answered only once its event is stored
	// (Finish).
	sync bool
	// rec is the edge's record of the call, whose finish records the
	// event now (Finish); nil on a Call no edge recorded. finished: the
	// call's event was claimed — by Finish or by the edge's own end — so
	// it is recorded once, whoever comes second records nothing.
	rec      *callRec
	syncWait time.Duration
	finished atomic.Bool
}

// Finish stores a sync call's event before the call is answered
// ((w17.request_events).audit_mode = AUDIT_MODE_SYNC): the event is
// recorded now, with httpStatus (the status the handler is about to write;
// 0 on a gRPC edge), its batch is closed at once, and Finish waits for the
// sink to take it — at most the Recorder's SyncWait, and never past ctx. A
// wait that runs out is logged and the call goes on, its event still
// queued. A call whose method is not sync, or that is finished already,
// is left to the edge: Finish does nothing.
func (c *Call) Finish(ctx context.Context, httpStatus int) {
	if c == nil {
		return
	}
	c.mu.Lock()
	isSync, rec, method := c.sync, c.rec, c.method
	c.mu.Unlock()
	if !isSync || rec == nil || c.finished.Swap(true) {
		return
	}
	done := rec.finish(httpStatus)
	wait := c.syncWait
	t := time.NewTimer(wait)
	defer t.Stop()
	select {
	case err := <-done:
		if err != nil {
			log.Printf("sysevents: %s: a sync call's event was not stored: %v", method, err)
		}
	case <-t.C:
		log.Printf("sysevents: %s: a sync call's event was not stored within %s; answering, the event still queued", method, wait)
	case <-ctx.Done():
		log.Printf("sysevents: %s: the caller left before a sync call's event was stored; the event is still queued", method)
	}
}

type callKey struct{}

// CallFrom is the request's Call; nil when no middleware recorded the
// request.
func CallFrom(ctx context.Context) *Call {
	if c, ok := ctx.Value(callKey{}).(*Call); ok {
		return c
	}
	if st := reqstate.From(ctx); st != nil {
		c, _ := st.Call.(*Call)
		return c
	}
	return nil
}

// httpCall is what HTTPMiddleware keeps for one request, in one allocation:
// the call's record and the status writer.
type httpCall struct {
	callRec
	sw statusWriter
}

// SetMetadata is the call's verified context, as the handler built it after
// authenticating the caller (the principal, scopes and labels the gateway
// stamps for the tier it calls). It replaces what the request carried when
// it arrived: an edge node authenticates inside its handler, after this
// middleware, so only the handler knows who the caller is.
func (c *Call) SetMetadata(md metadata.MD) {
	if c == nil || md == nil {
		return
	}
	c.setMeta(callmeta.ParseShared(md))
}

// setMeta is [Call.SetMetadata] of the typed, immutable Meta.
func (c *Call) setMeta(m *callmeta.Meta) {
	c.mu.Lock()
	c.md = m
	c.mu.Unlock()
}

// hasMetadata reports whether the handler handed over the call's metadata
// (SetMetadata).
func (c *Call) hasMetadata() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.md != nil
}

// SetError records the call's error text (its status message for a gRPC
// error); SetCode records its code.
func (c *Call) SetError(err error) {
	if c == nil {
		return
	}
	c.mu.Lock()
	c.err = err
	c.mu.Unlock()
}

// SetMethod names the method serving the request (`/pkg.Service/Method`);
// it sets the event's type id. A request whose handler never calls it was
// refused before a handler ran (Edge.refused, type id 0).
func (c *Call) SetMethod(fullMethod string) {
	if c == nil {
		return
	}
	id := TypeID(fullMethod)
	c.mu.Lock()
	c.method, c.typeID = fullMethod, id
	c.mu.Unlock()
}

// SetRoute sets the route template ("/api/v1/notes/{id}"), never the raw
// path.
func (c *Call) SetRoute(tmpl string) {
	if c == nil {
		return
	}
	c.mu.Lock()
	c.route = tmpl
	c.mu.Unlock()
}

// SetRequest hands over the decoded request.
func (c *Call) SetRequest(msg proto.Message) {
	if c == nil {
		return
	}
	c.mu.Lock()
	c.req = msg
	c.mu.Unlock()
}

// SetResponse hands over the response.
func (c *Call) SetResponse(msg proto.Message) {
	if c == nil {
		return
	}
	c.mu.Lock()
	c.resp = msg
	c.respWire, c.respWired = nil, false
	c.mu.Unlock()
}

// SetSentResponse hands over the response as the edge sent it: msg is the
// message the body was encoded from (with the fields the surface leaves out
// of it cleared — restgw.WriteResponseFiltered's copy), wire the body, its
// protobuf encoding. It changes nothing unless the call records its
// response (SetResult kept one, of msg's type) and is not recorded yet.
//
// The event then records what left the system: msg. When nothing in msg is
// a value the event may not carry (redact.Set.Verbatim — no sensitive
// field set, at any depth), the body itself is recorded, copied (it is
// usually a pooled buffer, reused once written), instead of msg being
// encoded again; otherwise msg is encoded through its redaction plan, as
// any response is. wire must be msg's encoding: a JSON body is not one.
func (c *Call) SetSentResponse(msg proto.Message, wire []byte) {
	if c == nil || msg == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.resp == nil || c.finished.Load() ||
		c.resp.ProtoReflect().Descriptor().FullName() != msg.ProtoReflect().Descriptor().FullName() {
		return
	}
	c.resp = msg
	c.respWire, c.respWired = nil, false
	if redact.Default.Verbatim(msg) {
		c.respWire, c.respWired = append([]byte(nil), wire...), true
	}
}

// SetCode sets the call's gRPC status code (SystemEvent.code). Unset, the
// event's code is OK: the HTTP status is Edge.http_status either way.
func (c *Call) SetCode(code codes.Code) {
	if c == nil {
		return
	}
	c.mu.Lock()
	c.code = code
	c.mu.Unlock()
}

// SetConsent sets the client's marketing consent (Edge.marketing_consent).
func (c *Call) SetConsent(marketing bool) {
	if c == nil {
		return
	}
	c.mu.Lock()
	c.consent = &marketing
	c.mu.Unlock()
}

// Refused marks the request refused before its handler ran (auth, geo,
// rate limit, captcha) although a method was already named.
func (c *Call) Refused() {
	if c == nil {
		return
	}
	c.mu.Lock()
	c.refused = true
	c.mu.Unlock()
}

// CountIn counts one message received from the client on a stream (SSE,
// WebSocket); the event is then a KIND_STREAM one.
func (c *Call) CountIn() {
	if c == nil {
		return
	}
	c.stream.Store(true)
	c.in.Add(1)
}

// CountOut counts one message sent to the client on a stream.
func (c *Call) CountOut() {
	if c == nil {
		return
	}
	c.stream.Store(true)
	c.out.Add(1)
}

// edgeCall is what an HTTP request hands the writer: strings, scalars and
// the client's utm map, read before the handler; built into an Edge in the
// background, in its own pb and client (the call's record holds them, so
// they are no allocation of their own).
type edgeCall struct {
	route, ip, userAgent, referrer, requestID string
	httpMethod                                string
	utm                                       map[string]string
	status                                    int
	consent                                   *bool
	purposes                                  []Purpose
	refused                                   bool
	code                                      codes.Code

	pb     syseventspb.Edge
	client syseventspb.Client
}

// proto builds the event's Edge; nil on a gRPC call. Called once per
// call, by the writer.
func (e *edgeCall) proto() *syseventspb.Edge {
	if e == nil {
		return nil
	}
	out := &e.pb
	out.Route = e.route
	out.HttpStatus = uint32(e.status) //nolint:gosec // G115: an HTTP status is a small positive int.
	out.MarketingConsent = e.consent
	out.Purposes = e.purposes
	out.Refused = e.refused
	out.RequestId = e.requestID
	out.HttpMethod = e.httpMethod
	if e.ip != "" || e.userAgent != "" || e.referrer != "" || len(e.utm) > 0 {
		cl := &e.client
		cl.Ip, cl.UserAgent, cl.Referrer, cl.Utm = e.ip, e.userAgent, e.referrer, e.utm
		out.Client = cl
	}
	return out
}

// HTTPMiddleware records every request as one event: the client (through
// opts.TrustedProxies), the trace context (the incoming `traceparent`
// header, else a new root), the status written and what the handler told
// the request's [Call]. The handler's ctx carries the Call ([CallFrom])
// and the call's trace ([TraceFromContext], and `traceparent` on its
// outgoing gRPC metadata), so the storage call it makes is this event's
// child.
//
// A request whose handler named no method (SetMethod) is recorded refused
// with type id 0, so audit sees requests refused before any handler. An
// SSE or WebSocket request is one event too, enqueued when it ends, with
// its message counts. Under OverloadSlow a request may be answered 429
// before the handler when the queue stays full, as a gRPC call is
// answered RESOURCE_EXHAUSTED.
//
// A nil Recorder, or one without a Sink, returns next unchanged.
func (r *Recorder) HTTPMiddleware(opts HTTPOptions) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		if r == nil || r.closed.Load() {
			return next
		}
		origin := opts.Origin
		if origin == "" {
			origin = r.origin
		}
		// The configured name, canonicalised once: the per-request read
		// indexes the header map (what Header.Get finds) without
		// canonicalising, and allocating for, "X-Request-ID" each time.
		requestIDHeader := http.CanonicalHeaderKey(opts.RequestIDHeader)
		return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			if r.closed.Load() {
				next.ServeHTTP(w, req)
				return
			}
			start := time.Now()
			// The method is not known yet: the request's queue is picked
			// by its path, which spreads the edge's events over the queues.
			q := r.queueFor(TypeID(req.URL.Path))
			ctx := req.Context()
			slot, err := r.admit(ctx, q, start)
			if err != nil {
				http.Error(w, "the server is overloaded: try again later", http.StatusTooManyRequests)
				return
			}
			hc := &httpCall{}
			e := &hc.edge
			e.ip = clientIP(req, opts.TrustedProxies)
			e.userAgent = req.UserAgent()
			e.referrer = req.Referer()
			e.utm = utmOf(req)
			// The method is one of a handful of tokens; anything else a
			// client sends is not carried (it would be a label).
			e.httpMethod = knownHTTPMethod(req.Method)
			if opts.RequestIDFrom != nil {
				e.requestID = opts.RequestIDFrom(ctx)
			}
			if e.requestID == "" && requestIDHeader != "" {
				e.requestID = httpheader.First(req.Header, requestIDHeader)
			}
			if opts.Purposes != nil {
				e.purposes = opts.Purposes(req)
			}
			reqOrigin := origin
			if opts.OriginOf != nil {
				if o := opts.OriginOf(req); o != "" {
					reqOrigin = o
				}
			}
			md := callmeta.Incoming(ctx)
			t := newTrace(traceparentHeader(req.Header))
			hc.r, hc.q, hc.slot, hc.md, hc.start, hc.t, hc.origin = r, q, slot, md, start, t, reqOrigin
			c := &hc.call
			c.syncWait = r.cfg.SyncWait
			c.rec = &hc.callRec
			sw := &hc.sw
			sw.ResponseWriter, sw.call = w, c
			// An edge starts the chain: a client's `w17-origins` is not read.
			hctx := withEdgeTraceChainOn(ctx, t, under(nil, reqOrigin))
			// The handler finds the Call in the request's state (restgw's),
			// without a context value of its own; without the state, or
			// when an outer recorder's call is in it, as a context value.
			if st := reqstate.From(ctx); st != nil && st.Call == nil && ctx.Value(callKey{}) == nil {
				st.Call = c
			} else {
				hctx = context.WithValue(hctx, callKey{}, c)
			}
			// A handler that panics is still recorded: the deferred enqueue
			// runs while the panic unwinds through here, and the panic goes
			// on unrecovered to whatever answers it.
			returned := false
			defer func() {
				if c.finished.Swap(true) {
					// A sync call: Finish recorded it before the answer.
					return
				}
				e.status = sw.status
				switch {
				case e.status != 0:
				case returned:
					e.status = http.StatusOK
				default:
					e.status = http.StatusInternalServerError
				}
				r.enqueue(q, hc.pending(), slot)
			}()
			if hctx != ctx {
				req = req.WithContext(hctx)
			}
			next.ServeHTTP(sw, req)
			returned = true
		})
	}
}

// canonicalTraceparent is TraceparentKey as net/http keys a request's
// header (textproto.CanonicalMIMEHeaderKey): the header is read by that key
// directly, so the lower-case key is not canonicalised again per request as
// Header.Get does — the same entry Get finds.
const canonicalTraceparent = httpheader.Traceparent

// traceparentHeader is the request's `traceparent` header: its one value,
// "" when there is none — or more than one. W3C Trace Context has a
// receiver that cannot use the traceparent it got (two are one it cannot
// use) start a new trace rather than fail the request; restgw drops the
// header from the backend call's metadata the same way.
func traceparentHeader(h http.Header) string {
	if vs := h[canonicalTraceparent]; len(vs) == 1 {
		return vs[0]
	}
	return ""
}

// knownHTTPMethod is m when it is a standard HTTP method, else "_OTHER"
// (OpenTelemetry's semantic conventions' value for any other method).
func knownHTTPMethod(m string) string {
	switch m {
	case http.MethodGet, http.MethodHead, http.MethodPost, http.MethodPut, http.MethodPatch,
		http.MethodDelete, http.MethodConnect, http.MethodOptions, http.MethodTrace:
		return m
	}
	return "_OTHER"
}

// clientIP is the client's address: the peer, or, behind a trusted proxy,
// the first untrusted hop of X-Forwarded-For (ratelimit.ClientIP). ""
// when the peer's address does not parse.
//
// A request whose client restgw already resolved behind the same proxies
// (its per-request state) takes that address, and the text restgw formats
// for it once when the address has no zone (the two texts are the same
// then).
func clientIP(r *http.Request, trusted []netip.Prefix) string {
	if st := reqstate.From(r.Context()); st != nil && st.ClientSet && st.SameTrust(trusted) {
		switch ip := st.Client; {
		case !st.PeerOK || !ip.IsValid():
			return ""
		case ip.Zone() == "":
			return st.ClientText()
		default:
			return ip.Unmap().String()
		}
	}
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		host = r.RemoteAddr
	}
	peer, err := netip.ParseAddr(host)
	if err != nil {
		return ""
	}
	ip := ratelimit.ClientIP(peer, r.Header[httpheader.XForwardedFor], trusted)
	if !ip.IsValid() {
		return ""
	}
	return ip.Unmap().String()
}

// utmOf is the request's utm_* query parameters, keyed as sent
// (utm_source), the first value of each; nil when there are none.
func utmOf(r *http.Request) map[string]string {
	if !strings.Contains(r.URL.RawQuery, "utm_") {
		return nil
	}
	var out map[string]string
	for k, v := range r.URL.Query() {
		if len(k) > len("utm_") && strings.HasPrefix(k, "utm_") && len(v) > 0 {
			if out == nil {
				out = map[string]string{}
			}
			out[k] = v[0]
		}
	}
	return out
}

// statusWriter remembers the status and keeps what the writer it wraps can
// do: flushing (server-sent events), hijacking (WebSocket, which makes the
// call a stream), and Unwrap for http.ResponseController.
type statusWriter struct {
	http.ResponseWriter
	status int
	call   *Call
}

func (w *statusWriter) WriteHeader(code int) {
	if w.status == 0 {
		w.status = code
	}
	w.ResponseWriter.WriteHeader(code)
}

func (w *statusWriter) Write(b []byte) (int, error) {
	if w.status == 0 {
		w.status = http.StatusOK
	}
	return w.ResponseWriter.Write(b)
}

func (w *statusWriter) Flush() {
	if f, ok := w.ResponseWriter.(http.Flusher); ok {
		if w.status == 0 {
			w.status = http.StatusOK
		}
		f.Flush()
	}
}

func (w *statusWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	h, ok := w.ResponseWriter.(http.Hijacker)
	if !ok {
		return nil, nil, errors.New("sysevents: the response writer cannot be hijacked")
	}
	if w.status == 0 {
		w.status = http.StatusSwitchingProtocols
	}
	w.call.stream.Store(true)
	return h.Hijack()
}

func (w *statusWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }
