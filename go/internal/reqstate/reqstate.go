// Package reqstate is the one per-request state an HTTP gateway's
// middleware chain shares: one context value and one request copy for the
// whole chain, where each layer used to add a context value and copy the
// *http.Request of its own.
//
// lib/restgw installs it (its outermost middleware, RecoverPanicMiddleware,
// or the first of its layers that finds none), and the layers of restgw,
// restgw/dpopgw, lib/dpop and lib/sysevents write their field instead of
// wrapping the context. Every exported reader of those packages reads the
// state and keeps its old context key as a fallback, so code that puts a
// value on a context by hand, and a chain without the state, behave as
// before.
//
// A state is its own context node: the context it was installed on is its
// parent, and it answers its key itself (as context.WithValue's node would),
// so installing it costs the one allocation of the state and the request
// copy net/http needs to carry a new context.
//
// A state is never reused (no sync.Pool): a request's context can outlive
// its handler — a stream, a goroutine the handler started — and a reused
// state would hand one request's values to another.
//
// Each field is written by one layer. A field set while the layer runs
// (before it calls the next handler) and read by the layers inside it needs
// no lock; the fields a handler may write while another goroutine of the
// same request reads them carry their own.
package reqstate

import (
	"context"
	"fmt"
	"net/http"
	"net/netip"
	"net/url"
	"sync"
	"sync/atomic"
	"time"

	"github.com/wandering-compiler/sdk/go/core/tracectx"
	"github.com/wandering-compiler/sdk/go/internal/callchain"
	"github.com/wandering-compiler/sdk/go/internal/callmeta"
)

type key struct{}

// State is one request's state, and the context node that carries it
// ([New], [With]): the context it was installed on is its parent. The zero
// value is ready to use; as a context, a state with no parent is an empty
// one (no deadline, never done, no values but itself).
type State struct {
	// parent is the context the state was installed on: Deadline, Done, Err
	// and every Value but the state's own key are its. Set once, by New or
	// the first With, before the state is reachable from any context.
	parent context.Context

	// The client: restgw.ClientAddrMiddleware. Client is what
	// ratelimit.ClientIP resolved behind Trusted, as resolved (not unmapped,
	// zone kept); PeerOK is false when the request's peer was no address.
	// Its text is formatted once, on the first read (ClientText).
	ClientSet  bool
	PeerOK     bool
	Client     netip.Addr
	Trusted    []netip.Prefix
	Host       string
	clientOnce sync.Once
	clientText string

	// RequestID is the id restgw assigned the request; IDVals backs the
	// single-value header slice it is written to.
	RequestIDSet bool
	RequestID    string
	IDVals       [1]string

	// RedactOn: the request has a credential redactor (Redactor).
	RedactOn bool
	Redactor Redactor

	// KindOn: the request has a slot for its principal kind (Kind).
	KindOn bool
	Kind   Locked

	// WSOrigins is the WebSocket origin allowlist restgw's CORS layer hands
	// to AcceptWebSocket.
	WSOriginsSet bool
	WSOrigins    []string

	// AuthMethod is what the route calls (restgw.WithAuthMethodRequest).
	AuthMethodSet bool
	AuthMethod    string

	// DPoPOnceOn: the request has a lib/dpop verify-once slot (DPoPOnce,
	// which holds lib/dpop's entry).
	DPoPOnceOn bool
	DPoPOnce   atomic.Value

	// Verdict is what the DPoP gate verified (restgw/dpopgw).
	VerdictSet bool
	Verdict    Verdict

	// Edge is a DPoP edge's own per-request state (the generated
	// dpop_edge.go's), set through restgw/dpopgw.WithEdgeState: an edge
	// generated before the state moved into the library (DPoPEdge).
	Edge any

	// DPoPEdgeOn: a DPoP edge took DPoPEdge for the request
	// (restgw/dpopgw.BeginEdgeRequest).
	DPoPEdgeOn bool
	DPoPEdge   DPoPEdge

	// DPoPMark is what a restgw/dpopgw.WSAuth established for the request
	// once it accepted it: the wrapper's identity and the device thumbprint.
	DPoPMark DPoPMark

	// Call is the request's system-events call (lib/sysevents).
	Call any

	// MD is the outgoing metadata the gateway's layers wrote for the
	// request's backend calls (key, value, …; keys lower-case, in the order
	// written), left off the context: a backend call's metadata is the
	// context's with these in front of each key's values, built once per
	// call (lib/reqmd). MDBuf backs it.
	//
	// MDOn is set by lib/reqmd's middleware: every layer of the chain
	// writes here (lib/reqmd's writers), and the call-scoped keys
	// (traceparent, w17-origins) are written by each build from the
	// context of the call. Without it only restgw's deferred propagation
	// layer writes here (its pairs alone), and every other layer writes the
	// context as it always did.
	//
	// Written only by the middlewares, before they call the next handler;
	// read by every build after them, from any goroutine of the request.
	MDOn  bool
	MD    []string
	MDBuf [32]string

	// EdgeTrace is the trace lib/sysevents' HTTP edge made for the request,
	// with its traceparent formatted once (EdgeTraceparent): a build whose
	// context carries exactly that trace writes it without formatting it
	// again. Set by the edge before it calls the next handler.
	EdgeTraceSet    bool
	EdgeTrace       tracectx.Trace
	EdgeTraceparent string
	// EdgeInState: the edge put its trace and its chain (EdgeChain) on the
	// request through this state instead of two context nodes and a copy
	// of the request — the state answers both keys as those nodes would
	// (Value). Set by the edge before it calls the next handler, only when
	// nothing above the state carries either.
	EdgeInState bool
	EdgeChain   []string

	// Auth is the request's decoded auth response (restgw.AuthRespOf),
	// with the bytes it was decoded from.
	Auth AuthSlot
}

// AuthSlot holds one decoded auth response and the exact bytes it came
// from, under its own lock: a stream's re-auth probe writes a new answer
// from the watchdog's goroutine while the handler's reads the old one.
//
// The message is READ-ONLY. It is shared by every reader of the request
// (and, through restgw's per-encoding memo, by other requests that present
// the same bytes): read it through its getters, never set a field on it.
type AuthSlot struct {
	mu   sync.Mutex
	data string
	msg  any
}

// Get is the message decoded from data (a principal's immutable bytes),
// when the slot holds a decode of exactly these bytes; nil, false otherwise.
func (a *AuthSlot) Get(data string) (any, bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.msg == nil || a.data != data {
		return nil, false
	}
	return a.msg, true
}

// Put records msg as the decode of data, replacing what the slot held.
func (a *AuthSlot) Put(data string, msg any) {
	a.mu.Lock()
	a.data, a.msg = data, msg
	a.mu.Unlock()
}

// Verdict mirrors restgw/dpopgw.Verified, which this package cannot import.
type Verdict struct {
	Thumbprint     string
	AccessToken    string
	MintUnrecorded bool
}

// Redactor collects the URL credentials found while serving one request.
// The outermost middleware installs it, so a handler deep in the chain can
// register a value that a wrapper outside it — which holds an earlier copy
// of the request — still sees when it describes the request.
type Redactor struct {
	mu     sync.Mutex
	values []string
}

// Add registers one value.
func (c *Redactor) Add(v string) {
	c.mu.Lock()
	c.values = append(c.values, v)
	c.mu.Unlock()
}

// Apply returns f(p, values) under the redactor's lock.
func (c *Redactor) Apply(p string, f func(p string, values []string) string) string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return f(p, c.values)
}

// Locked is a string written and read under its own lock.
type Locked struct {
	mu sync.Mutex
	v  string
}

// Set sets the value.
func (l *Locked) Set(v string) {
	l.mu.Lock()
	l.v = v
	l.mu.Unlock()
}

// Get reads the value.
func (l *Locked) Get() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.v
}

// DPoPEdge is a DPoP edge's per-request state (restgw/dpopgw.EdgeRequest,
// which documents it): what the generated edge established for one HTTP
// request. Only the edge writes it, under Mu.
type DPoPEdge struct {
	Mu sync.Mutex
	// Edge is the edge the request passed (the generated *dpopEdge).
	Edge any
	// URL is the request URL as the edge received it.
	URL *url.URL
	// Req is the request as the edge received it.
	Req *http.Request
	// JKT is the key whose possession the request proved; MintJKT the key
	// of a verified unbound proof.
	JKT, MintJKT string
	// Token / Device: the auth method confirmed Token is bound to Device;
	// Data is that confirmation's principal (immutable), handed out once.
	Token, Device string
	Data          callmeta.Principal
	// HeadersSum is the fingerprint of the headers the binding call asked
	// with (restgw/dpopgw.HeaderFingerprint); HeadersSet says it was taken.
	HeadersSum [32]byte
	HeadersSet bool
	// Probing is set while the edge's possession pass runs: the edge's
	// replay stores record nothing then.
	Probing bool
}

// DPoPMark is what one restgw/dpopgw.WSAuth wrapper established for the
// request: the wrapper itself (its identity, compared by pointer: one
// wrapper never trusts another's mark) and the device thumbprint, "" for a
// stream bound to none. Under its own lock: a stream's re-auth probe reads
// it from the watchdog's goroutine.
type DPoPMark struct {
	mu    sync.Mutex
	owner any
	thumb string
}

// Set records that owner accepted the request, bound to thumb ("" for
// none).
func (m *DPoPMark) Set(owner any, thumb string) {
	m.mu.Lock()
	m.owner, m.thumb = owner, thumb
	m.mu.Unlock()
}

// Get is the thumbprint owner recorded and whether owner accepted the
// request at all; "", false when owner recorded nothing (or nil is asked).
func (m *DPoPMark) Get(owner any) (string, bool) {
	if owner == nil {
		return "", false
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.owner != owner {
		return "", false
	}
	return m.thumb, true
}

// New is a new state installed on parent, which is itself the context that
// carries it: one allocation where a state and a context.WithValue node
// were two. parent must not be nil.
func New(parent context.Context) *State {
	if parent == nil {
		panic("reqstate: cannot install a state on a nil context")
	}
	return &State{parent: parent}
}

// From is ctx's state, nil without one.
func From(ctx context.Context) *State {
	if ctx == nil {
		return nil
	}
	st, _ := ctx.Value(key{}).(*State)
	return st
}

// With returns ctx carrying st: st itself, with ctx as its parent, when st
// has none yet (a state is installed once), else a context.WithValue node
// over ctx — a state already in a chain keeps its parent, so no chain is
// rewired and none can loop.
func With(ctx context.Context, st *State) context.Context {
	if ctx == nil {
		panic("reqstate: cannot install a state on a nil context")
	}
	if st.parent == nil {
		st.parent = ctx
		return st
	}
	return context.WithValue(ctx, key{}, st)
}

// Of is r's state, installing a new one — one allocation and one request
// copy — when r has none.
func Of(r *http.Request) (*State, *http.Request) {
	if st := From(r.Context()); st != nil {
		return st, r
	}
	st := New(r.Context())
	return st, r.WithContext(st)
}

// Deadline is the parent's (context.Context).
func (s *State) Deadline() (time.Time, bool) {
	if s.parent == nil {
		return time.Time{}, false
	}
	return s.parent.Deadline()
}

// Done is the parent's (context.Context): the state never cancels on its
// own, so a context derived from it registers with the parent's canceller
// directly.
func (s *State) Done() <-chan struct{} {
	if s.parent == nil {
		return nil
	}
	return s.parent.Done()
}

// Err is the parent's (context.Context).
func (s *State) Err() error {
	if s.parent == nil {
		return nil
	}
	return s.parent.Err()
}

// Value is the state itself for its key, else the parent's answer
// (context.Context) — what a context.WithValue node holding it answers.
func (s *State) Value(k any) any {
	if _, ok := k.(key); ok {
		return s
	}
	if s.EdgeInState {
		if v, ok := tracectx.ValueFor(k, s.EdgeTrace); ok {
			return v
		}
		if v, ok := callchain.ValueFor(k, s.EdgeChain); ok {
			return v
		}
	}
	if s.parent == nil {
		return nil
	}
	return s.parent.Value(k)
}

// String names the context as the context package names its nodes.
func (s *State) String() string {
	return contextName(s.parent) + ".WithValue(reqstate.State)"
}

func contextName(c context.Context) string {
	if c == nil {
		return "<nil>"
	}
	if st, ok := c.(fmt.Stringer); ok {
		return st.String()
	}
	return fmt.Sprintf("%T", c)
}

// SetClient records the client as restgw.ClientAddrMiddleware resolved it.
func (s *State) SetClient(addr netip.Addr, peerOK bool, trusted []netip.Prefix, host string) {
	s.ClientSet, s.PeerOK, s.Client, s.Trusted, s.Host = true, peerOK, addr, trusted, host
}

// ClientText is the client's address as restgw records it (unmapped,
// without a zone), "" when the peer was no address. Formatted once.
func (s *State) ClientText() string {
	s.clientOnce.Do(func() {
		if s.PeerOK {
			s.clientText = s.Client.Unmap().WithZone("").String()
		}
	})
	return s.clientText
}

// SameTrust reports whether trusted holds exactly the prefixes the client
// was resolved behind.
func (s *State) SameTrust(trusted []netip.Prefix) bool {
	if len(trusted) != len(s.Trusted) {
		return false
	}
	for i := range trusted {
		if trusted[i] != s.Trusted[i] {
			return false
		}
	}
	return true
}
