package sysevents

import (
	"context"
	"encoding/base64"
	"net"
	"net/http"
	"net/netip"
	"strings"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	"github.com/wandering-compiler/sdk/go/internal/callmeta"
	"github.com/wandering-compiler/sdk/go/lib/ratelimit"
	"github.com/wandering-compiler/sdk/go/lib/reqmd"
	syseventspb "github.com/wandering-compiler/sdk/go/pb/w17/sysevents"
)

// The edge nodes' side of a call: what a generated gateway knows about the
// methods it serves ([Method]), how a handler hands a call over in one step
// ([Call.Describe], [Call.SetCaller], [Call.SetResult]), and the edges that
// are not an HTTP handler behind [Recorder.HTTPMiddleware] — an MCP tool
// call, a call of a gateway's gRPC surface ([Recorder.StartEdge]) and an
// admin page's backend call ([EdgeConn]).

// Method is one method as an edge serves it: generated once per method of
// a surface, and handed to the request's Call by [Call.Describe].
type Method struct {
	// FullMethod is the backend method serving it, `/pkg.Service/Method`:
	// the event's type id, which the subscriber resolves.
	FullMethod string
	// Route is the HTTP route template ("/api/v1/notes/{id}"); "" off HTTP.
	Route string
	// Purposes are what its calls are recorded for: the surface's, or none
	// when the method is left out of them ((w17.request_events).exclude —
	// the call is still recorded, for telemetry).
	Purposes []Purpose
	// Response: the response is recorded too ((w17.request_events).response);
	// otherwise only the request and the outcome.
	Response bool
	// Sync: the call is not answered before its event is stored
	// ((w17.request_events).audit_mode = AUDIT_MODE_SYNC) — see
	// [Call.Finish].
	Sync bool

	// id is TypeID(FullMethod), computed on the method's first call: a
	// generated Method is a package-level table entry, and its fields do
	// not change once it is used. 0: not computed yet.
	id atomic.Uint64
}

// typeID is m's type id, computed once.
func (m *Method) typeID() uint64 {
	if id := m.id.Load(); id != 0 {
		return id
	}
	id := TypeID(m.FullMethod)
	m.id.Store(id)
	return id
}

// Describe names the method serving the request: its type id, route and
// purposes, and whether [Call.SetResult] keeps its response. A nil m does
// nothing.
func (c *Call) Describe(m *Method) {
	if c == nil || m == nil {
		return
	}
	id := m.typeID()
	c.mu.Lock()
	c.method, c.typeID = m.FullMethod, id
	if m.Route != "" {
		c.route = m.Route
	}
	c.purposes, c.purposesSet = m.Purposes, true
	c.keepResponse = m.Response
	c.sync = m.Sync
	c.mu.Unlock()
}

// described reports whether a method was named for the call.
func (c *Call) described() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.method != ""
}

// SetPurposes sets what the call is recorded for (Edge.purposes),
// replacing what the middleware's HTTPOptions.Purposes said; none = no
// purpose (telemetry only).
func (c *Call) SetPurposes(ps ...Purpose) {
	if c == nil {
		return
	}
	c.mu.Lock()
	c.purposes, c.purposesSet = ps, true
	c.mu.Unlock()
}

// SetResult records the call's outcome: its error and gRPC code, and — when
// the described method records its response and the call succeeded — the
// response.
func (c *Call) SetResult(resp proto.Message, err error) {
	if c == nil {
		return
	}
	c.mu.Lock()
	c.err = err
	c.code = status.Code(err)
	if err == nil && c.keepResponse && resp != nil {
		c.resp = resp
		c.respWire, c.respWired = nil, false
	}
	c.mu.Unlock()
}

// The verified principal the gateway stamps for the tier it calls: the
// auth response, base64 protobuf, whose user_id is field 2.
const userKey = "x-w17-user"

// SetCaller hands over the call's verified context: the metadata ctx
// carries OUT (what the gateway stamps for the backend call), else what it
// carries in. consentField, when not 0, is the auth response's
// marketing_consent field: the caller's consent is read from the stamped
// response (declared but unset reads as false, as proto3 does).
func (c *Call) SetCaller(ctx context.Context, consentField int32) {
	if c == nil {
		return
	}
	// What a backend call made with ctx carries — built from the request's
	// metadata when the gateway keeps it in its state (lib/reqmd), else
	// ctx's outgoing side (the build a generated route attached right
	// before calling this) — else what ctx carries in. The typed Meta is
	// immutable: the event reads it in place.
	m := reqmd.Built(ctx)
	if m == nil {
		m = callmeta.Incoming(ctx)
	}
	if m == nil {
		return
	}
	c.setMeta(m)
	if consentField == 0 {
		return
	}
	if consent, ok := consentOfRaw(m.Principal(), protowire.Number(consentField)); ok {
		c.SetConsent(consent)
	}
}

// ConsentOf reads the caller's marketing consent from the auth response
// stamped in md (`x-w17-user`), at field; false when the response does not
// set it. ok is false when md carries no auth response.
func ConsentOf(md metadata.MD, field protowire.Number) (consent, ok bool) {
	vs := md.Get(userKey)
	if len(vs) == 0 || vs[0] == "" {
		return false, false
	}
	raw, err := base64.StdEncoding.DecodeString(vs[0])
	if err != nil {
		return false, false
	}
	return consentOf(raw, field)
}

// consentOfRaw is [ConsentOf] of a call's parsed principal.
func consentOfRaw(p callmeta.Principal, field protowire.Number) (consent, ok bool) {
	if !p.OK() {
		return false, false
	}
	return consentOf([]byte(p.Raw()), field)
}

// consentOf reads field off a marshalled auth response.
func consentOf(raw []byte, field protowire.Number) (consent, ok bool) {
	for len(raw) > 0 {
		num, typ, n := protowire.ConsumeTag(raw)
		if n < 0 {
			return false, true
		}
		raw = raw[n:]
		if num == field && typ == protowire.VarintType {
			v, n := protowire.ConsumeVarint(raw)
			if n < 0 {
				return false, true
			}
			consent = v != 0
			raw = raw[n:]
			continue
		}
		n = protowire.ConsumeFieldValue(num, typ, raw)
		if n < 0 {
			return false, true
		}
		raw = raw[n:]
	}
	return consent, true
}

// CountStream wraps a gRPC server stream so the call counts the messages
// it receives and sends (CountIn, CountOut).
func (c *Call) CountStream(ss grpc.ServerStream) grpc.ServerStream {
	if c == nil {
		return ss
	}
	return &edgeStream{ServerStream: ss, call: c}
}

type edgeStream struct {
	grpc.ServerStream
	call *Call
}

func (s *edgeStream) RecvMsg(m any) error {
	err := s.ServerStream.RecvMsg(m)
	if err == nil {
		s.call.CountIn()
	}
	return err
}

func (s *edgeStream) SendMsg(m any) error {
	err := s.ServerStream.SendMsg(m)
	if err == nil {
		s.call.CountOut()
	}
	return err
}

// callRec is one call an edge records, in one allocation: the Call its
// handler describes, the edge's own fields, the queued record (with its
// event), and what recording it takes.
type callRec struct {
	call Call
	edge edgeCall
	p    pending
	r    *Recorder
	q    *queue
	slot bool
	md   *callmeta.Meta
	// in is the context a StartEdge call began with: its incoming metadata
	// is copied for the event when the call ends, only if the handler
	// handed over none of its own (SetMetadata, SetCaller), which replaces
	// it. nil for an HTTP request (md is what it arrived with).
	in     context.Context
	start  time.Time
	t      Trace
	origin string
}

// finish records the call now, with the HTTP status given (0 on a gRPC
// edge), and returns where its batch's outcome arrives: [Call.Finish],
// once it claimed the call.
func (rec *callRec) finish(httpStatus int) <-chan error {
	rec.edge.status = httpStatus
	return rec.r.enqueueSync(rec.q, rec.pending(), rec.slot)
}

// pending is the call's queued record, filled in once the request ended:
// what the handler handed over, over what the edge saw. Called once, by
// whoever claimed the call (Call.finished).
func (rec *callRec) pending() *pending {
	md := rec.md
	if rec.in != nil && !rec.call.hasMetadata() {
		md = callmeta.Incoming(rec.in)
	}
	return rec.call.fill(&rec.p, md, rec.start, rec.t, rec.origin, &rec.edge)
}

// end is a StartEdge call's end: it records the call unless that was done
// already — by a sync call's Finish, or by an earlier end.
func (rec *callRec) end() {
	c := &rec.call
	// A sync call is stored before it is answered: end runs before the
	// gRPC answer, so it waits here (Finish; nothing when a backend call
	// already finished it).
	c.Finish(context.Background(), 0)
	if c.finished.Swap(true) {
		return
	}
	rec.r.enqueue(rec.q, rec.pending(), rec.slot)
}

// fill turns the request's Call into the queued record p: what the
// handler handed over, over what the edge saw.
func (c *Call) fill(p *pending, md *callmeta.Meta, start time.Time, t Trace, origin string, e *edgeCall) *pending {
	p.kind, p.md, p.start, p.dur, p.trace, p.origin, p.edge = syseventspb.Kind_KIND_UNARY, md, start, time.Since(start), t, origin, e
	c.mu.Lock()
	p.typeID = c.typeID
	e.route, e.consent, e.code = c.route, c.consent, c.code
	e.refused = c.refused || c.method == ""
	if c.purposesSet {
		e.purposes = c.purposes
	}
	if c.md != nil {
		p.md = c.md
	}
	p.err = c.err
	switch {
	case len(e.purposes) == 0:
		// An edge call without a purpose is read for nothing but
		// telemetry, which reads no body: neither is kept.
		p.omit = OmittedRequest | OmittedResponse
	default:
		p.req = c.req
		if c.resp != nil {
			p.resp = c.resp
			p.respWire, p.respWired = c.respWire, c.respWired
		} else if c.err == nil && c.code == codes.OK && !c.keepResponse {
			// The method does not record its response
			// ((w17.request_events).response): left out on purpose.
			p.omit = OmittedResponse
		}
	}
	c.mu.Unlock()
	if c.stream.Load() {
		p.kind = syseventspb.Kind_KIND_STREAM
		p.in, p.out = c.in.Load(), c.out.Load()
		// A stream carries no bodies (and no reader decodes one): none is
		// encoded, and none is "left out".
		p.req, p.resp, p.respWire, p.respWired, p.omit = nil, nil, nil, false, 0
	}
	return p
}

// EdgeStart is what an edge that is not an HTTP handler knows of a call
// when it begins ([Recorder.StartEdge]).
type EdgeStart struct {
	// Origin is the edge's origin (OriginMCP, OriginRPC, …); "" → the
	// Recorder's Config.Origin.
	Origin string
	// ClientIP, UserAgent and Referrer describe the client, when the edge
	// knows it (Edge.client).
	ClientIP, UserAgent, Referrer string
	// RequestID is the request's id (Edge.request_id).
	RequestID string
	// Purposes are what the call is recorded for until its handler
	// describes it ([Call.Describe]): what a call refused before that is
	// recorded for.
	Purposes []Purpose
}

// StartEdge begins one call of an edge that serves it outside
// HTTPMiddleware: an MCP tool call, a call of a gateway's gRPC surface. The
// returned ctx carries the call's [Call] and its trace (the incoming
// `traceparent`, else a new root), as the middleware's handler ctx does
// (in its outgoing metadata too, unless the call keeps its metadata in the
// library — lib/reqmd.Begin — whose builds write it); end records it, with whatever the handler told the Call, and is safe to
// call once. Under OverloadSlow a full queue answers the call's error
// (RESOURCE_EXHAUSTED) before anything ran: the caller returns it.
//
// A nil Recorder, or one without a Sink, returns ctx unchanged and an end
// that does nothing; CallFrom then answers nil.
func (r *Recorder) StartEdge(ctx context.Context, s EdgeStart) (context.Context, func(), error) {
	if r == nil || r.closed.Load() {
		return ctx, func() {}, nil
	}
	start := time.Now()
	// Like the middleware's: the method is not named yet, so the queue is
	// picked by what the edge knows, its origin.
	origin := s.Origin
	if origin == "" {
		origin = r.origin
	}
	q := r.queueFor(TypeID(origin))
	slot, err := r.admit(ctx, q, start)
	if err != nil {
		return ctx, func() {}, err
	}
	// The client's traceparent alone now (a public edge's server keeps its
	// client's metadata raw and untrusted: callmeta.ClientValues); the
	// call's incoming Meta only when the call ends without metadata of the
	// handler's (callRec.in).
	// One value only: two are a traceparent the edge cannot use, and W3C
	// Trace Context starts a new trace then (callmeta.ParseUntrusted drops
	// them the same way).
	var tp string
	if v := callmeta.ClientValues(ctx, TraceparentKey); len(v) == 1 {
		tp = v[0]
	}
	t := newTrace(tp)
	rec := &callRec{r: r, q: q, slot: slot, in: ctx, start: start, t: t, origin: origin}
	c := &rec.call
	c.syncWait, c.rec = r.cfg.SyncWait, rec
	e := &rec.edge
	e.ip, e.userAgent, e.referrer, e.requestID, e.purposes = s.ClientIP, s.UserAgent, s.Referrer, s.RequestID, s.Purposes
	// An edge starts the chain: whatever `w17-origins` a client sent is
	// not read.
	return context.WithValue(withEdgeTraceChain(ctx, t, under(nil, origin)), callKey{}, c), rec.end, nil
}

// GRPCClient is the client of a gRPC call as an edge reads it: the peer's
// address through trusted proxies (the first untrusted hop of the
// `x-forwarded-for` metadata, as ratelimit.ClientIP reads it) and the
// `user-agent`.
func GRPCClient(ctx context.Context, trusted []netip.Prefix) (ip, userAgent string) {
	if ua := callmeta.ClientValues(ctx, "user-agent"); len(ua) > 0 {
		userAgent = ua[0]
	}
	p, ok := peer.FromContext(ctx)
	if !ok || p.Addr == nil {
		return "", userAgent
	}
	host, _, err := net.SplitHostPort(p.Addr.String())
	if err != nil {
		host = p.Addr.String()
	}
	addr, err := netip.ParseAddr(host)
	if err != nil {
		return "", userAgent
	}
	if got := ratelimit.ClientIP(addr, callmeta.ClientValues(ctx, "x-forwarded-for"), trusted); got.IsValid() {
		return got.Unmap().String(), userAgent
	}
	return "", userAgent
}

// CLIUserAgent starts the user agent of w17's generated command-line
// clients (`w17-cli/<binary>`): a gateway records their calls with origin
// cli.
const CLIUserAgent = "w17-cli"

// IsCLI reports whether a user agent is a generated command-line client's.
// gRPC appends its own (`w17-cli/notes grpc-go/1.70.0`).
func IsCLI(userAgent string) bool {
	return userAgent == CLIUserAgent || strings.HasPrefix(userAgent, CLIUserAgent+"/")
}

// OriginByUserAgent is an HTTPOptions.OriginOf that records a generated
// command-line client's requests as origin cli ([IsCLI]) and every other
// one under the surface's origin.
func OriginByUserAgent(r *http.Request) string {
	if IsCLI(r.UserAgent()) {
		return OriginCLI
	}
	return ""
}

// EdgeConn describes an edge's request through the backend call its
// handler makes — an admin page calls one backend method per request: the
// first call of a method in methods (by full method) names the request's
// Call ([Call.Describe]) and hands over its request, the metadata the edge
// stamped for it and its outcome. Calls of other methods (the sign-in
// lookup every request makes), later calls, and calls outside a recorded
// request pass straight through.
func EdgeConn(cc grpc.ClientConnInterface, methods map[string]*Method) grpc.ClientConnInterface {
	return &edgeConn{ClientConnInterface: cc, methods: methods}
}

type edgeConn struct {
	grpc.ClientConnInterface
	methods map[string]*Method
}

func (c *edgeConn) Invoke(ctx context.Context, method string, args, reply any, opts ...grpc.CallOption) error {
	call, m := CallFrom(ctx), c.methods[method]
	if call == nil || m == nil || call.described() {
		return c.ClientConnInterface.Invoke(ctx, method, args, reply, opts...)
	}
	call.Describe(m)
	if req, ok := args.(proto.Message); ok {
		call.SetRequest(req)
	}
	call.SetCaller(ctx, 0)
	err := c.ClientConnInterface.Invoke(ctx, method, args, reply, opts...)
	resp, _ := reply.(proto.Message)
	call.SetResult(resp, err)
	if err == nil {
		// A sync method's page is rendered only once its event is stored.
		call.Finish(ctx, http.StatusOK)
	}
	return err
}
