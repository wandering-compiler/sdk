// Package inprocgrpc is an in-process gRPC bridge: it lets a single
// binary host several generated gRPC tiers (storage, business, …) and
// have one tier call another DIRECTLY — no socket, no wire
// (de)serialization — while the generated client + server code stays
// byte-for-byte the same as the networked deployment.
//
// It works because the generated code is written against interfaces:
//
//   - generated `RegisterXxxServer(s grpc.ServiceRegistrar, impl)`
//     registers a server impl. [Conn] implements grpc.ServiceRegistrar,
//     so the SAME register call collects the impl here.
//   - generated `NewXxxClient(cc grpc.ClientConnInterface)` builds a
//     client. [Conn] implements grpc.ClientConnInterface, so a client
//     built on it dispatches each call straight to the registered
//     server handler.
//
// So a composed binary builds one Conn per backend tier, registers that
// tier's servers on it, and hands the Conn to the callers' generated
// clients (the gateway's per-service clients, the business tier's
// injected ClientSet, the admin handlers' client). Tier-to-tier calls
// then run as plain in-process function calls.
//
// Tracing stays functional: with package observx linked (w17 0.2 and
// older) every call opens an OTel span named after
// the gRPC method, so a composed binary's traces show the same per-hop
// breakdown the networked deployment would (one span per call instead
// of the wire transport's client+server span pair — the same process,
// so one span is correct). Request metadata the caller set as OUTGOING
// (the wire convention — `x-w17-user`, `w17-language`, …) is flipped to
// INCOMING so server handlers reading metadata.FromIncomingContext see
// exactly what the transport would have delivered — and the handler's own
// outgoing side is rebuilt the way a real hop rebuilds it, so nothing the
// caller carried rides into a NESTED in-process call uninvited. See
// [serverContext] for what "observationally equivalent to a wire hop"
// means here and why it is not optional.
//
// # Who owns a message
//
// Over the wire each side has its own bytes. In process the bridge keeps
// that where it costs little and is needed, and gives it up where it would
// cost a copy of every row of every list:
//
//   - The REQUEST is deep-copied into the handler's own message: the caller
//     may reuse its value the moment the call returns, and the handler may
//     keep or change what it got.
//   - The RESPONSE is moved: the caller's reply takes the handler's
//     response's top-level fields as they are, so its nested messages,
//     repeated fields, maps and bytes ARE the handler's (a generated
//     open-struct message; any other type is deep-copied — see moveProto).
//     So the handler must not keep, cache or touch its response — nor any
//     part of it — once it returned it, and must not return a message it
//     shares with anyone (a cached value, a package-level one, a part of its
//     request it still holds). That is gRPC's own contract for a server
//     response; here it is load-bearing. The caller owns the reply
//     outright, nested values included, and may change any of it, as it
//     may over the wire.
//   - Whatever reads the response after the handler returned must have read
//     it by then: the system-events recorder marshals it before its
//     interceptor returns (lib/sysevents), and the event_emit wrapper
//     snapshots what it emits before the commit.
//   - A STREAM message is cloned when it is sent, since a handler commonly
//     reuses one message for every Send; the receiver then gets that clone
//     moved into its message, which nothing else holds.
package inprocgrpc

import (
	"context"
	"errors"
	"fmt"
	"io"
	"reflect"
	"runtime/debug"
	"sync"

	"google.golang.org/grpc"
	grpccodes "google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	grpcerrgen "github.com/wandering-compiler/sdk/go/core/grpcerr/gen"
	"github.com/wandering-compiler/sdk/go/core/observx/obscore"
	"github.com/wandering-compiler/sdk/go/internal/callmeta"
	"github.com/wandering-compiler/sdk/go/internal/otelhook"
	"github.com/wandering-compiler/sdk/go/internal/reqstate"
	"github.com/wandering-compiler/sdk/go/lib/paging"
	"github.com/wandering-compiler/sdk/go/lib/principal"
	"github.com/wandering-compiler/sdk/go/service/tx/txscope"
)

// startSpan opens the call's internal OTel span when package observx
// installed the OTel instrumentation (code generated for w17 0.2 and
// older); otherwise the call opens none — a 0.3 binary records it as a
// system event through the tier's interceptors.
func startSpan(ctx context.Context, method string) (context.Context, otelhook.Span) {
	if start := otelhook.StartSpan; start != nil {
		return start(ctx, method, otelhook.SpanInternal)
	}
	return ctx, noSpan{}
}

type noSpan struct{}

func (noSpan) SetAttributes(...otelhook.KV)    {}
func (noSpan) AddEvent(string, ...otelhook.KV) {}
func (noSpan) SetError(string)                 {}
func (noSpan) End()                            {}

// Conn is an in-process gRPC bridge — see the package doc. One Conn
// represents one backend tier; register that tier's servers on it (via
// the generated RegisterXxxServer calls), then build the callers'
// clients on it (via the generated NewXxxClient). Safe for concurrent
// use once registration is complete; register all servers before
// serving any caller (the typical main-goroutine wiring order).
type Conn struct {
	interceptor       grpc.UnaryServerInterceptor
	streamInterceptor grpc.StreamServerInterceptor
	methods           map[string]*methodEntry
	streams           map[string]*streamEntry
	services          map[string]bool

	// The options collect into these; New chains them once.
	unaryInts  []grpc.UnaryServerInterceptor
	streamInts []grpc.StreamServerInterceptor
}

// methodEntry binds one fully-qualified method to its server impl + the
// generated unary handler (the same func stored in
// grpc.MethodDesc.Handler).
type methodEntry struct {
	impl    any
	handler func(srv any, ctx context.Context, dec func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error)
}

// streamEntry binds one fully-qualified streaming method to its server
// impl + the generated stream handler (the same func stored in
// grpc.StreamDesc.Handler).
type streamEntry struct {
	impl    any
	handler grpc.StreamHandler
}

// option configures a [Conn].
type option func(*Conn)

// WithUnaryInterceptor adds a server-side unary interceptor run for
// every in-process call on this Conn — the in-process equivalent of the
// interceptors a standalone bundle installs on its *grpc.Server (e.g.
// the storage tier's auto-rollback + eventbus-emit interceptors).
//
// Interceptor options ADD to one chain in the order they are given
// (outermost first); a later option never replaces an earlier one, so
// combining this with [WithUnaryInterceptors] cannot drop an interceptor
// silently. A nil interceptor is skipped.
func WithUnaryInterceptor(i grpc.UnaryServerInterceptor) option {
	return func(c *Conn) {
		if i != nil {
			c.unaryInts = append(c.unaryInts, i)
		}
	}
}

// WithUnaryInterceptors adds a server-side interceptor CHAIN run for
// every in-process call — the in-process equivalent of a bundle's
// grpc.ChainUnaryInterceptor server option. Interceptors run outermost
// first (grpc-go chain semantics), so a tier can hand its
// Resources.Interceptors() slice straight through. An empty / nil slice
// adds nothing. A composed -server uses this to apply the storage tier's
// auto-rollback + eventbus-emit chain on its Conn. Like grpc-go's chain
// option, repeated use appends (see [WithUnaryInterceptor]).
func WithUnaryInterceptors(interceptors ...grpc.UnaryServerInterceptor) option {
	return func(c *Conn) {
		for _, i := range interceptors {
			if i != nil {
				c.unaryInts = append(c.unaryInts, i)
			}
		}
	}
}

// chainUnary composes interceptors into a single one, outermost first
// (matching grpc-go's chainUnaryInterceptors). Empty → nil.
//
// The chain is folded ONCE, at New: each level wraps the levels inside it,
// so a call allocates only the handler closure each wrapping level hands
// to its interceptor (n-1 per call). Every level's closure captures only
// values fixed for that call, so an interceptor that calls its handler
// more than once (a retry) re-runs the inner levels and the final handler
// exactly as the first time.
func chainUnary(interceptors []grpc.UnaryServerInterceptor) grpc.UnaryServerInterceptor {
	n := len(interceptors)
	if n == 0 {
		return nil
	}
	chained := interceptors[n-1]
	for i := n - 2; i >= 0; i-- {
		chained = wrapUnary(interceptors[i], chained)
	}
	return chained
}

// wrapUnary runs outer with a handler that runs inner around the call's
// own handler, both seeing the same info.
func wrapUnary(outer, inner grpc.UnaryServerInterceptor) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		return outer(ctx, req, info, func(ctx context.Context, req any) (any, error) {
			return inner(ctx, req, info, handler)
		})
	}
}

// WithStreamInterceptor adds a server-side STREAM interceptor run for
// every in-process streaming call on this Conn — the in-process equivalent
// of a stream interceptor on a standalone bundle's *grpc.Server. Like the
// unary options, stream interceptor options append to one chain in the
// order given; a nil interceptor is skipped.
func WithStreamInterceptor(i grpc.StreamServerInterceptor) option {
	return func(c *Conn) {
		if i != nil {
			c.streamInts = append(c.streamInts, i)
		}
	}
}

// WithStreamInterceptors adds a server-side stream interceptor CHAIN run
// for every in-process streaming call — the in-process equivalent of
// grpc.ChainStreamInterceptor. Interceptors run outermost first (grpc-go
// chain semantics), so a tier can hand its slice straight through. An empty
// / nil slice installs nothing.
//
// This exists so the two deployments CAN agree. A composed binary runs a
// tier's servers on a Conn instead of a *grpc.Server, so a stream
// interceptor installed on the wire server has no counterpart here unless
// the composed wiring passes it — and a build stays green either way. No
// tier ships a stream chain today (the generated storage tier's chain is
// unary-only, and this transport mirrors the wire's recovery interceptor
// inline), so nothing wires this yet; whoever adds the first one must pass
// it here too, and this is the seam that makes that possible.
func WithStreamInterceptors(interceptors ...grpc.StreamServerInterceptor) option {
	return func(c *Conn) {
		for _, i := range interceptors {
			if i != nil {
				c.streamInts = append(c.streamInts, i)
			}
		}
	}
}

// chainStream composes stream interceptors into one, outermost first
// (matching grpc-go's chainStreamInterceptors). Empty → nil. Folded once,
// like [chainUnary], and re-entrant for the same reason.
func chainStream(interceptors []grpc.StreamServerInterceptor) grpc.StreamServerInterceptor {
	n := len(interceptors)
	if n == 0 {
		return nil
	}
	chained := interceptors[n-1]
	for i := n - 2; i >= 0; i-- {
		chained = wrapStream(interceptors[i], chained)
	}
	return chained
}

// wrapStream runs outer with a handler that runs inner around the call's
// own handler, both seeing the same info.
func wrapStream(outer, inner grpc.StreamServerInterceptor) grpc.StreamServerInterceptor {
	return func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		return outer(srv, ss, info, func(srv any, ss grpc.ServerStream) error {
			return inner(srv, ss, info, handler)
		})
	}
}

// New returns an empty Conn ready for RegisterService calls.
func New(opts ...option) *Conn {
	c := &Conn{methods: map[string]*methodEntry{}, streams: map[string]*streamEntry{}, services: map[string]bool{}}
	for _, o := range opts {
		o(c)
	}
	c.interceptor = chainUnary(c.unaryInts)
	c.streamInterceptor = chainStream(c.streamInts)
	return c
}

// RegisterService implements grpc.ServiceRegistrar: the generated
// RegisterXxxServer(conn, impl) calls land here, collecting each method's
// handler keyed by its fully-qualified name — unary methods (sd.Methods,
// dispatched by Invoke) and streaming methods (sd.Streams, dispatched by
// NewStream over an in-memory channel pair). Streaming lets a composed
// binary fold a tier that exposes a server-/client-/bidi-streaming method
// (e.g. the re-hosted CodegenService's GenerateProject) the same way the
// networked deployment would.
//
// Registration is checked the way a wire *grpc.Server checks it: a service
// registered twice, or an impl that does not implement the descriptor's
// handler type, panics at wiring time. The wire server treats both as
// fatal; quietly keeping the last registration would leave whichever tier
// or plugin registered last serving, with a green build.
func (c *Conn) RegisterService(sd *grpc.ServiceDesc, impl any) {
	if impl != nil && sd.HandlerType != nil {
		ht := reflect.TypeOf(sd.HandlerType).Elem()
		if st := reflect.TypeOf(impl); !st.Implements(ht) {
			panic(fmt.Sprintf("inprocgrpc: RegisterService found the handler of type %v that does not satisfy %v", st, ht))
		}
	}
	if c.services[sd.ServiceName] {
		panic(fmt.Sprintf("inprocgrpc: RegisterService found duplicate service registration for %q", sd.ServiceName))
	}
	c.services[sd.ServiceName] = true
	for i := range sd.Methods {
		m := sd.Methods[i]
		full := "/" + sd.ServiceName + "/" + m.MethodName
		c.methods[full] = &methodEntry{impl: impl, handler: m.Handler}
	}
	for i := range sd.Streams {
		s := sd.Streams[i]
		full := "/" + sd.ServiceName + "/" + s.StreamName
		c.streams[full] = &streamEntry{impl: impl, handler: s.Handler}
	}
}

// Invoke implements grpc.ClientConnInterface. It dispatches the call to
// the registered server handler in-process: no marshalling, no socket.
// args / reply are the caller's already-typed request / response
// messages; the handler receives a shallow proto-copy of args (the
// grpc handler contract allocates its own request value) and its result
// is copied back into reply. Wrapped in an OTel span + metadata flip
// (see the package doc).
//
// CallOptions: [grpc.Header] and [grpc.Trailer] are honoured — the handler's
// grpc.SetHeader / grpc.SendHeader / grpc.SetTrailer land in them, as they
// would over the wire (see [inprocServerTransportStream]). Every other
// option is INERT by construction: they configure a wire call (wait-for-
// ready, compressor, max message size, per-RPC credentials, peer address)
// and there is no wire here. They are accepted and ignored rather than
// rejected, because a caller that passes one is not wrong — the composed
// deployment simply has nothing for it to configure.
func (c *Conn) Invoke(ctx context.Context, method string, args, reply any, opts ...grpc.CallOption) error {
	// A call made with paging.Forward relays the page position its handler
	// reports onto the caller's own response, as the dialled connection's
	// paging.RelayPositionUnaryInterceptor does over the wire.
	if !paging.Forwarded(ctx) {
		return c.invoke(ctx, method, args, reply, opts...)
	}
	var hdr metadata.MD
	err := c.invoke(ctx, method, args, reply, append(opts, grpc.Header(&hdr))...)
	if err == nil {
		paging.RelayPosition(ctx, hdr)
	}
	return err
}

func (c *Conn) invoke(ctx context.Context, method string, args, reply any, opts ...grpc.CallOption) (err error) {
	if err := refuseDoneContext(ctx); err != nil {
		return err
	}
	e := c.methods[method]
	if e == nil {
		return status.Errorf(grpccodes.Unimplemented, "inprocgrpc: no in-process handler registered for %s", method)
	}

	// The server context first, from the caller's context exactly as the
	// caller passed it (serverContext hands over a gateway build only when
	// it is handed the very context the build returned); the span goes
	// on top, as NewStream's does.
	ctx, sts := serveUnary(ctx, method)

	ctx, span := startSpan(ctx, method)
	defer span.End()
	// A re-hosted unary handler runs in-process on the caller's
	// goroutine, so an uncaught panic would crash the whole composed
	// binary. Mirror the wire server's recover net (and NewStream's):
	// route value+stack through observx, return a GENERIC Internal so
	// the panic value never reaches the client. Reuses the same helper
	// generated handlers emit.
	defer grpcerrgen.RecoverPanic(ctx, method, &err)

	// A handler may set response header / trailer metadata through
	// grpc.SetHeader & friends, which need a ServerTransportStream in the
	// context — without one they FAIL (they don't silently no-op), so this
	// is what makes those calls work in-process at all. Delivery is
	// deferred so a handler that set headers before erroring still reports
	// them, matching the wire. The stream is this call's own (fresh with
	// the context node serveUnary made, never pooled).
	ctx = grpc.NewContextWithServerTransportStream(ctx, sts)
	defer sts.deliver(opts)

	dec := func(target any) error {
		return copyProto(target, args)
	}
	resp, err := e.handler(e.impl, ctx, dec, c.interceptor)
	if err != nil {
		err = contextStatus(err)
		span.SetError(err.Error())
		return err
	}
	// The response is MOVED into the reply, not copied: see "Who owns a
	// message" in the package doc.
	return moveProto(reply, resp)
}

// refuseDoneContext refuses a call whose context is already done, the way the
// wire client does: grpc-go never starts a call on a cancelled or expired
// context, so the server never sees it and the caller gets Canceled or
// DeadlineExceeded.
//
// In-process, the call used to be dispatched anyway — the handler ran with a
// context that was already done, and whatever it did before it first looked at
// that context happened. One measured consequence: a cancelled caller's
// distx.Run COMMITTED in a composed binary and rolled back over the wire. A
// composed binary is supposed to be observationally the same deployment as the
// split one, so this is the wire's answer, checked before anything else —
// before the method lookup, because over the wire the call never reaches a
// server that could say Unimplemented.
//
// Nothing in a composed binary relies on the old behaviour on purpose: the
// shutdown drain runs on a fresh context, eventbus handlers and publishes run
// detached (context.WithoutCancel), and a distx rollback detaches itself
// (TxHandle.Rollback).
func refuseDoneContext(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return status.FromContextError(err).Err()
	}
	return nil
}

// contextStatus turns a bare context error into the status error the wire
// delivers for it (Canceled / DeadlineExceeded): grpc-go maps a handler's
// context error to that code, and a client stream ended by its context
// reports it the same way, so status.Code must not answer Unknown just
// because the call stayed in-process. A status error, and any error that
// is not a context error, is returned unchanged.
func contextStatus(err error) error {
	if err == nil {
		return nil
	}
	if _, ok := status.FromError(err); ok {
		return err
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return status.FromContextError(err).Err()
	}
	return err
}

// inprocServerTransportStream is the unary call's stand-in for the
// transport stream grpc.SetHeader / grpc.SendHeader / grpc.SetTrailer
// operate on. Those helpers fetch it out of the handler's context and
// return an error when it is absent, so without one every header a
// re-hosted handler tried to set failed the call outright — while the same
// handler works over the wire.
//
// It collects what the handler set and hands it to the caller's
// [grpc.Header] / [grpc.Trailer] call options. The handler runs on the
// caller's goroutine for a unary call, but the mutex is kept because
// nothing stops a handler from setting a trailer from a goroutine it
// spawned, and an unsynchronised map write there would be a real race.
type inprocServerTransportStream struct {
	method string

	mu      sync.Mutex
	header  metadata.MD
	trailer metadata.MD
	sent    bool
}

func (s *inprocServerTransportStream) Method() string { return s.method }

// SetHeader accumulates header metadata until the headers are "sent".
// Setting after the send is an error, exactly as on the wire — the frame
// has left; pretending otherwise would hide a real ordering bug.
func (s *inprocServerTransportStream) SetHeader(md metadata.MD) error {
	if md.Len() == 0 {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.sent {
		return status.Error(grpccodes.FailedPrecondition, "inprocgrpc: headers were already sent")
	}
	s.header = metadata.Join(s.header, md)
	return nil
}

func (s *inprocServerTransportStream) SendHeader(md metadata.MD) error {
	if err := s.SetHeader(md); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.sent = true
	return nil
}

func (s *inprocServerTransportStream) SetTrailer(md metadata.MD) error {
	if md.Len() == 0 {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.trailer = metadata.Join(s.trailer, md)
	return nil
}

// deliver fills the caller's grpc.Header / grpc.Trailer call options.
// Options of any other kind configure a wire call and have nothing to
// configure here — see Invoke's doc.
func (s *inprocServerTransportStream) deliver(opts []grpc.CallOption) {
	if len(opts) == 0 {
		return
	}
	s.mu.Lock()
	header, trailer := s.header, s.trailer
	s.mu.Unlock()
	for _, o := range opts {
		switch v := o.(type) {
		case grpc.HeaderCallOption:
			if v.HeaderAddr != nil {
				*v.HeaderAddr = header
			}
		case grpc.TrailerCallOption:
			if v.TrailerAddr != nil {
				*v.TrailerAddr = trailer
			}
		}
	}
}

var _ grpc.ServerTransportStream = (*inprocServerTransportStream)(nil)

// serverContext rebuilds the caller's context into the one a handler would
// have been given across a REAL gRPC hop. The in-process shortcut must be
// observationally equivalent to the wire: a wire hop marshals the message
// (isolating it — copyProto does that here) and REBUILDS the metadata from
// the headers it received, and the shortcut must not quietly grant more
// than that rebuild would.
//
// Three steps, one per thing the wire does:
//
//  1. Relay the gateway's stamps. Every dialled inter-tier conn installs
//     principal.ForwardToOutgoing (core/grpcx.DialOpts) — a CLIENT-side
//     interceptor, so it does not exist on this path and has to be applied
//     here. It copies what the gateway wrote from its verified auth
//     response (`x-w17-user`, every `x-w17-scope-*`, every `w17-label-*`)
//     from the caller's incoming side onto its outgoing side — the
//     verified incoming principal replaces any outgoing copy — and moves
//     nothing else.
//  2. Deliver: the transport hands the server the caller's OUTGOING
//     metadata as INCOMING, so handlers reading
//     metadata.FromIncomingContext (principal, language, paging, tx-id, …)
//     behave identically in-process. The flip is UNCONDITIONAL — when the
//     caller set no outgoing metadata the handler gets an empty incoming
//     side, which is what an empty header set delivers; skipping the flip
//     used to leave the CALLER's own incoming metadata visible instead.
//  3. Clear the outgoing side: a real server context is built from the
//     received headers and carries no outgoing metadata at all, so
//     everything a handler forwards downstream is explicit.
//
// Step 3 is the one that matters, and step 1 is what makes it safe. Without
// step 3 a handler reached in-process still carried the ORIGINAL caller's
// outgoing metadata, and any NESTED in-process call (the business facade
// calling storage, a plugin's typed-client adapter) re-flipped it — so
// `w17-tx-id` rode along and the nested handler ADOPTED the caller's
// distributed transaction in a composed binary while the identical code
// opened a fresh transaction standalone. That contract is not a matter of
// taste: lib/principal/forward_test.go pins tx routing OUT of the wire
// relay. Without step 1, clearing the outgoing side would have broken the
// principal inheritance composed tiers rely on (they would fail closed at
// storage's scope guard) — the propagation was accidental, and this makes
// it deliberate and identical to the wire's.
func serverContext(ctx context.Context) context.Context {
	ctx, _ = serve(ctx)
	return ctx
}

// serve is [serverContext], also answering the map the callee is handed as
// its incoming metadata (for the tests: grpc-go answers only copies of it).
func serve(ctx context.Context) (context.Context, metadata.MD) {
	ctx, in := deliver(ctx)
	return metadata.NewOutgoingContext(callmeta.InstallMD(ctx, in), nil), in
}

// serveUnary is [serverContext] for a unary call, also answering the call's
// fresh transport stream, which lives in the allocation of the context node
// carrying the callee's metadata (one allocation per call, not two).
func serveUnary(ctx context.Context, method string) (context.Context, *inprocServerTransportStream) {
	ctx, in := deliver(ctx)
	ctx, sts := callmeta.InstallMDWith[inprocServerTransportStream](ctx, in)
	sts.method = method
	return metadata.NewOutgoingContext(ctx, nil), sts
}

// deliver is ctx prepared for its callee (steps 1 and the marks) and the
// incoming metadata the callee is handed (step 2), not yet installed.
func deliver(ctx context.Context) (context.Context, metadata.MD) {
	// Read before anything wraps ctx: the gateway build's map, when ctx is
	// the very context the build returned (see [delivered]).
	attached := reqstate.AttachedMDAsCopied(ctx)
	// Step 1 first: it is the one step that may change the outgoing side
	// (the two marks below change neither side's metadata), and a context
	// it returns unchanged is still the build's own.
	ctx = principal.ForwardToOutgoing(ctx)
	if reqstate.AttachedMD(ctx) == nil {
		attached = nil
	}
	// A tier hop is a process boundary in meaning: the callee sees the
	// caller's transaction through its metadata (w17-tx-id, moved to the
	// incoming side below), exactly as over the wire — never through the
	// in-process scope, which would make it JOIN here and open its own in a
	// split deployment. See txscope.Detach.
	ctx = txscope.Detach(ctx)
	// The caller's paging.Forward mark is the caller's: the handler's own
	// calls relay nothing unless it forwards the page itself.
	ctx = paging.WithoutForward(ctx)
	// Steps 2 and 3: the caller's outgoing metadata as the incoming side,
	// and no outgoing side.
	// The incoming side as the typed Meta the SDK reads (internal/callmeta)
	// and, for code not yet moved to it, the same map raw — never written
	// again: the copy made here, or a build nothing writes into.
	return ctx, delivered(ctx, attached)
}

// delivered is the incoming metadata the callee is handed: what
// metadata.FromOutgoingContext makes of the caller's outgoing side — a
// copy, every key lower-case — except when that side is a map a gateway
// build attached (lib/reqmd's Builder.Attach) and is already exactly what
// the copy would be. Then the callee gets that very map.
//
// attached is that map when [serverContext] was handed the very context the
// build returned (reqstate.AttachedMDAsCopied) and relayed no principal onto it: a
// context nothing was derived from since, so its outgoing side is the map
// as stored — not replaced by a later NewOutgoingContext, nothing appended
// by AppendToOutgoingContext (which keeps the map and adds lists beside it,
// which a copy would merge). Any context derived from the build's (a
// hand-written append, ActAs, paging.Forward, a deadline, a value) is
// copied, whether or not it touched the metadata: the rule is the identity
// of the context, which this SDK builds, and reads nothing of grpc-go's.
//
// Handing the map over is safe because nothing can write into it again:
//
//   - the builder copies its map before any later write (reqmd.Builder);
//   - grpc-go's readers of the callee's incoming side copy
//     (metadata.FromIncomingContext, ValueFromIncomingContext), no SDK API
//     returns the map (reqstate is internal), and the callee's own outgoing
//     side starts empty, so the map never reaches a writer through a nested
//     call either.
//
// The copy also lower-cases every key and gives a key without values an
// empty list; a map with either is copied as before (AttachedMDAsCopied
// answers nil for it).
func delivered(ctx context.Context, attached metadata.MD) metadata.MD {
	if attached != nil {
		return attached
	}
	md, _ := metadata.FromOutgoingContext(ctx)
	return md
}

// NewStream implements grpc.ClientConnInterface for streaming methods. It
// runs the registered server stream handler in a goroutine and bridges it
// to the caller over an in-memory channel pair — no socket, no wire
// (de)serialization — so a composed binary's tier-to-tier streaming call
// runs as a direct in-process pipe. Works for server-, client-, and
// bidi-streaming (the generated client/server code is identical to the
// networked deployment; only the transport differs).
//
// The channels are UNBUFFERED: each server SendMsg blocks until the caller
// RecvMsgs it, giving natural backpressure (the producing handler can't
// outrun the consumer — e.g. the gateway forwarding to a real wire client).
func (c *Conn) NewStream(ctx context.Context, desc *grpc.StreamDesc, method string, _ ...grpc.CallOption) (grpc.ClientStream, error) {
	if err := refuseDoneContext(ctx); err != nil {
		return nil, err
	}
	e := c.streams[method]
	if e == nil {
		return nil, status.Errorf(grpccodes.Unimplemented, "inprocgrpc: no in-process handler registered for streaming %s", method)
	}

	// Rebuild the caller's context the way a wire hop would (as Invoke
	// does — see [serverContext]). The server context derives from the
	// caller's, so caller cancellation (or abandoning the stream) cancels
	// the handler's context too.
	serverBase := serverContext(ctx)
	spanCtx, span := startSpan(serverBase, method)
	serverCtx, cancel := context.WithCancel(spanCtx)

	p := &inprocStream{
		clientCtx:   ctx,
		serverCtx:   serverCtx,
		cancel:      cancel,
		c2s:         make(chan proto.Message),
		s2c:         make(chan proto.Message),
		finished:    make(chan struct{}),
		headerReady: make(chan struct{}),
	}

	go func() {
		defer span.End()
		defer func() {
			if r := recover(); r != nil {
				// Route value+stack through observx (Sentry + the OTel
				// span) so the panic is visible in telemetry, then finish
				// the stream with a GENERIC Internal — the panic value
				// never reaches the client (in a single-binary deploy the
				// gateway relays this status to external callers). Mirrors
				// grpcerrgen.RecoverStreamInterceptor; inline because we
				// report completion via p.finish, not a return value.
				obscore.ReportError(serverCtx, fmt.Errorf("PANIC %s: %v\n%s", method, r, debug.Stack()))
				p.finish(status.Errorf(grpccodes.Internal, "%s: internal error", method))
			}
		}()
		// Run the tier's stream interceptor chain around the handler, as a
		// standalone bundle's grpc.ChainStreamInterceptor would. Without
		// this the two deployments could not agree even if the composed
		// wiring passed a chain — see [WithStreamInterceptors].
		err := contextStatus(c.dispatchStream(e, method, desc, p))
		if err != nil {
			span.SetError(err.Error())
		}
		p.finish(err)
	}()

	return clientStream{p: p}, nil
}

// dispatchStream runs one streaming call's handler, wrapped in the Conn's
// stream interceptor chain when it has one. The StreamServerInfo mirrors
// what grpc-go builds from the same StreamDesc, so an interceptor can tell
// client- from server- from bidi-streaming; a caller that passes no desc
// (only low-level tests do) gets the method name and false flags rather
// than a panic.
func (c *Conn) dispatchStream(e *streamEntry, method string, desc *grpc.StreamDesc, p *inprocStream) error {
	if c.streamInterceptor == nil {
		return e.handler(e.impl, serverStream{p: p})
	}
	info := &grpc.StreamServerInfo{FullMethod: method}
	if desc != nil {
		info.IsClientStream = desc.ClientStreams
		info.IsServerStream = desc.ServerStreams
	}
	return c.streamInterceptor(e.impl, serverStream{p: p}, info, e.handler)
}

// inprocStream is the shared core of one in-process streaming call: two
// unbuffered channels (client→server, server→client) plus completion
// state. The clientStream and serverStream views read/write opposite ends.
// Each channel has a single producer (the caller goroutine writes c2s; the
// handler goroutine writes s2c) and the producer is the only closer, so
// there is no send-on-closed-channel race.
type inprocStream struct {
	clientCtx context.Context
	serverCtx context.Context
	cancel    context.CancelFunc

	c2s chan proto.Message // client → server (CloseSend closes it)
	s2c chan proto.Message // server → client (never closed; see finished)
	// finished is closed by finish() to end the stream.
	//
	// The end of a stream is signalled by a SEPARATE channel rather than by
	// closing s2c, because closing the channel a producer may still be
	// sending on is a panic — and on a handler-spawned goroutine no recover
	// can catch it, so in a composed binary one late Send takes the whole
	// PROCESS down where the wire would merely return an error. Reordering
	// close and cancel does not fix that: a sender parked in the select
	// picks randomly between a ready Done() and a closed send channel.
	finished chan struct{}

	closeSendOnce sync.Once
	finishOnce    sync.Once
	err           error // final status; readable once finished is observed closed

	// Response header / trailer metadata, the streaming twin of
	// inprocServerTransportStream: the handler sets it through its
	// grpc.ServerStream and the caller reads it through
	// ClientStream.Header / .Trailer. headerReady is closed once the
	// headers are "sent" — explicitly, on the first message, or when the
	// stream ends — so a caller parked in Header() is always released.
	// It is nil only on a bare inprocStream built by a low-level test.
	hdrMu       sync.Mutex
	header      metadata.MD
	trailer     metadata.MD
	headerOnce  sync.Once
	headerReady chan struct{}
	// trailersOnly is set when the stream ended before the handler sent any
	// headers. Written before headerReady is closed and read only after it
	// is observed closed, so the channel orders it.
	trailersOnly bool
}

// markHeaderSent releases anyone waiting in ClientStream.Header. Idempotent
// and safe on a bare stream (nil channel).
func (p *inprocStream) markHeaderSent() {
	p.headerOnce.Do(func() {
		if p.headerReady != nil {
			close(p.headerReady)
		}
	})
}

// headerSent reports whether the response headers have been flushed. The
// closed channel is the happens-before edge, so no lock is needed.
func (p *inprocStream) headerSent() bool {
	if p.headerReady == nil {
		return false
	}
	select {
	case <-p.headerReady:
		return true
	default:
		return false
	}
}

// finish records the handler's final error and closes the server→client
// channel, ending the caller's RecvMsg loop (io.EOF on nil, else err). The
// handler goroutine calls it exactly once, after it stops sending on s2c.
func (p *inprocStream) finish(err error) {
	p.finishOnce.Do(func() {
		p.err = err
		// A stream that ends without ever sending headers still answers
		// Header() — the wire delivers a trailers-only response there, and
		// a Header() that could block forever would be worse than one that
		// returns empty.
		p.headerOnce.Do(func() {
			p.trailersOnly = true
			if p.headerReady != nil {
				close(p.headerReady)
			}
		})
		close(p.finished)
		p.cancel()
	})
}

// clientStream is the caller's grpc.ClientStream view.
type clientStream struct{ p *inprocStream }

func (s clientStream) Context() context.Context { return s.p.clientCtx }

// Header blocks until the handler sends its response headers (explicitly,
// with its first message, or by ending the stream) and returns them —
// the wire contract. A cancelled caller context releases it with that
// error rather than waiting for a handler that may never answer.
func (s clientStream) Header() (metadata.MD, error) {
	if s.p.headerReady != nil {
		select {
		case <-s.p.clientCtx.Done():
			return nil, contextStatus(s.p.clientCtx.Err())
		case <-s.p.headerReady:
		}
		// A stream the caller cancelled usually ends before any header is
		// sent, and then both cases above are ready at once; the select
		// would pick one at random. Headers that were never sent are not an
		// answer to a cancelled caller.
		if err := s.p.clientCtx.Err(); err != nil && s.p.trailersOnly {
			return nil, contextStatus(err)
		}
	}
	s.p.hdrMu.Lock()
	defer s.p.hdrMu.Unlock()
	return s.p.header, nil
}

// Trailer returns the handler's trailer metadata. Per the gRPC contract it
// is only populated once the stream has ended (RecvMsg returned an error).
func (s clientStream) Trailer() metadata.MD {
	s.p.hdrMu.Lock()
	defer s.p.hdrMu.Unlock()
	return s.p.trailer
}

func (s clientStream) CloseSend() error {
	s.p.closeSendOnce.Do(func() { close(s.p.c2s) })
	return nil
}

func (s clientStream) SendMsg(m any) error {
	cp, err := cloneMsg(m)
	if err != nil {
		return err
	}
	// Watch the server side too. serverCtx is cancelled by finish() when the
	// handler returns, but it is a CHILD of clientCtx — cancelling it does NOT
	// cancel clientCtx. So a caller that keeps sending after the handler
	// returned early (an errored client-streaming/bidi handler that stopped
	// draining c2s) would otherwise block forever on the unbuffered c2s send
	// whose only reader — the handler goroutine — is already gone. The
	// serverCtx.Done() arm unblocks the send with the server's context error,
	// mirroring the wire transport (SendMsg after the server ends the stream
	// returns an error rather than hanging); the caller then reads the real
	// status via RecvMsg. serverCtx may be nil in low-level unit tests that
	// drive a bare inprocStream; a nil Done channel is simply never ready.
	var serverDone <-chan struct{}
	if s.p.serverCtx != nil {
		serverDone = s.p.serverCtx.Done()
	}
	select {
	case <-s.p.clientCtx.Done():
		return contextStatus(s.p.clientCtx.Err())
	case <-serverDone:
		return contextStatus(s.p.serverCtx.Err())
	case s.p.c2s <- cp:
		return nil
	}
}

func (s clientStream) RecvMsg(m any) error {
	select {
	case <-s.p.clientCtx.Done():
		return contextStatus(s.p.clientCtx.Err())
	case <-s.p.finished:
		// No send can still be pending: finish runs after the handler
		// returned, and any sender parked on s2c is released by this same
		// channel with an error.
		if s.p.err != nil {
			return s.p.err
		}
		return io.EOF
	case v := <-s.p.s2c:
		// v is the bridge's own clone (serverStream.SendMsg), so it is moved,
		// not copied a second time: nothing else holds it.
		return moveProto(m, v)
	}
}

// serverStream is the handler's grpc.ServerStream view. Header/trailer
// metadata is a no-op in-process (the caller reads neither — there is no
// wire frame to carry them); the identity/language metadata handlers care
// about is already threaded in as incoming context.
type serverStream struct{ p *inprocStream }

func (s serverStream) Context() context.Context { return s.p.serverCtx }

// SetHeader accumulates response headers until they are sent; sending is
// what releases a caller waiting in ClientStream.Header.
func (s serverStream) SetHeader(md metadata.MD) error {
	if md.Len() == 0 {
		return nil
	}
	s.p.hdrMu.Lock()
	defer s.p.hdrMu.Unlock()
	if s.p.headerSent() {
		return status.Error(grpccodes.FailedPrecondition, "inprocgrpc: headers were already sent")
	}
	s.p.header = metadata.Join(s.p.header, md)
	return nil
}

func (s serverStream) SendHeader(md metadata.MD) error {
	if err := s.SetHeader(md); err != nil {
		return err
	}
	s.p.markHeaderSent()
	return nil
}

func (s serverStream) SetTrailer(md metadata.MD) {
	if md.Len() == 0 {
		return
	}
	s.p.hdrMu.Lock()
	defer s.p.hdrMu.Unlock()
	s.p.trailer = metadata.Join(s.p.trailer, md)
}

func (s serverStream) SendMsg(m any) error {
	cp, err := cloneMsg(m)
	if err != nil {
		return err
	}
	// The wire flushes response headers with the first message; do the same
	// so a caller waiting in Header() is released by the first frame.
	s.p.markHeaderSent()
	select {
	case <-s.p.serverCtx.Done():
		return contextStatus(s.p.serverCtx.Err())
	case <-s.p.finished:
		// A goroutine the handler spawned, still sending after the handler
		// returned. The wire answers this with an error; so do we.
		return status.Error(grpccodes.Canceled, "inprocgrpc: SendMsg after the handler returned")
	case s.p.s2c <- cp:
		return nil
	}
}

func (s serverStream) RecvMsg(m any) error {
	select {
	case <-s.p.serverCtx.Done():
		return contextStatus(s.p.serverCtx.Err())
	case v, ok := <-s.p.c2s:
		if !ok {
			return io.EOF // client called CloseSend
		}
		// v is the bridge's own clone (clientStream.SendMsg): moved, as above.
		return moveProto(m, v)
	}
}

// cloneMsg deep-copies a stream message at SEND time so the sender may
// reuse its value the moment SendMsg returns (the grpc contract), mirroring
// Invoke's copy-in/copy-out for unary. The receiver lands the clone with
// moveProto: the clone is the bridge's alone, so one copy per message is all
// the grpc contract needs.
func cloneMsg(m any) (proto.Message, error) {
	pm, ok := m.(proto.Message)
	if !ok {
		return nil, fmt.Errorf("inprocgrpc: stream message %T is not a proto.Message", m)
	}
	return proto.Clone(pm), nil
}

// copyProto deep-copies src into dst (both proto messages). Used to
// honour the grpc handler contract (the handler owns its request value) — a
// struct copy, NOT a wire (de)serialization round-trip.
func copyProto(dst, src any) error {
	dm, ok := dst.(proto.Message)
	if !ok {
		return fmt.Errorf("inprocgrpc: destination %T is not a proto.Message", dst)
	}
	sm, ok := src.(proto.Message)
	if !ok {
		return fmt.Errorf("inprocgrpc: source %T is not a proto.Message", src)
	}
	proto.Reset(dm)
	proto.Merge(dm, sm)
	return nil
}

// Compile-time assertions: Conn is both a server registrar and a client
// conn — the two halves of the bridge.
var (
	_ grpc.ServiceRegistrar    = (*Conn)(nil)
	_ grpc.ClientConnInterface = (*Conn)(nil)
)

// CalleeContext is ctx as an in-process callee reached WITHOUT a Conn is
// to be given it — a generated typed-client adapter calling a storage
// server's method directly: what the caller put on its outgoing side,
// with the verified principal relayed over it (the hop rule every call
// follows, callmeta.ForHop), arrives as the incoming side, and the callee
// starts with no outgoing side. ctx itself when the caller's outgoing side
// is empty (the callee then reads the caller's own incoming side, as it
// always did).
func CalleeContext(ctx context.Context) context.Context {
	if callmeta.Outgoing(ctx).Empty() {
		return ctx
	}
	in := callmeta.ForHop(ctx)
	return callmeta.WithOutgoing(callmeta.ReplaceIncoming(ctx, in), nil)
}
