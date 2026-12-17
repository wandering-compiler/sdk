package sysevents

import (
	"sync"
	"sync/atomic"
)

// What a call's event carries of its request and response: only what is
// declared to be read (SystemEvent.omitted).
//
//   - An edge call (a gateway surface: HTTPMiddleware, StartEdge, EdgeConn)
//     with a purpose — marketing, audit, the surface's or the method's — carries
//     its request, and its response only when the method records it
//     ([Method.Response], which [Call.SetResult] applies). An edge call
//     WITHOUT a purpose carries neither: the only readers of an edge body,
//     the request consumers (lib/eventlog), read an edge call only for its
//     purpose, and telemetry reads no body.
//   - An inner call (a storage, business or eventbus node: the unary
//     interceptor) carries both, unless the process running the domain's
//     subscriber (subscriber.Serve, the storage tier) declared what its
//     consumers read ([DeclareBodyReads]) and none of them reads this call's —
//     a consumer reads an inner call only when its sources select it, by
//     the call's origin and the edge its chain starts at. A recorder whose
//     stream has no declaration IN ITS PROCESS (a business tier deployed on
//     its own, a Python one) cannot know, and records both: the safe default.
//   - Either body is cut to fit the record's ceiling ([RecordCeiling]; the
//     paths cut are SystemEvent.truncated), and left out (omitted) when not
//     even emptying every variable-size field fits it.
//
// The decision is a table built at startup — the generated [Method]s, the
// declaration — and one lookup per call.

// The bits of SystemEvent.omitted.
const (
	// OmittedRequest: the request was left out on purpose.
	OmittedRequest uint32 = 1 << iota
	// OmittedResponse: the response was left out on purpose.
	OmittedResponse
)

// RecordCeiling bounds one event's bodies together, encoded: a body above
// its share is cut (redact.Set.Append), never dropped whole unless even
// cut it does not fit. The decision of 2026-10-17's per-record ceiling.
const RecordCeiling = 64 << 10

// recordMetaRoom is what of the ceiling is left for the event's own fields.
const recordMetaRoom = 4 << 10

// bodyBudget is one body's share of the ceiling: all of it when the event
// records only that body, half when it records both.
func bodyBudget(both bool) int {
	b := RecordCeiling - recordMetaRoom
	if both {
		b /= 2
	}
	return b
}

// BodyReads is what a domain's system-event consumers read of the inner
// calls' bodies, as the process running its subscriber declares it
// ([DeclareBodyReads]).
type BodyReads struct {
	// All: a consumer reads the bodies of every call (one that does not say
	// which it reads).
	All bool
	// Calls are the inner calls some consumer reads the bodies of.
	Calls []BodySelector
}

// BodySelector selects inner calls by the node that served them and the
// edge their chain starts at.
type BodySelector struct {
	// Origin is the node (OriginStorage, OriginBusiness, …).
	Origin string
	// Root is the edge the call's chain starts at (its first origin, or
	// the call's own origin when it was made under nothing); "" any.
	Root string
}

// bodyPlan is a BodyReads compiled for the per-call lookup.
type bodyPlan struct {
	all bool
	// byOrigin: the inner origins whose calls some consumer reads; a
	// rootSet with any set reads them whatever their chain.
	byOrigin map[string]rootSet
}

type rootSet struct {
	any   bool
	roots map[string]bool
}

func compileBodyReads(r BodyReads) *bodyPlan {
	p := &bodyPlan{all: r.All, byOrigin: map[string]rootSet{}}
	for _, s := range r.Calls {
		rs := p.byOrigin[s.Origin]
		if s.Root == "" {
			rs.any = true
		} else {
			if rs.roots == nil {
				rs.roots = map[string]bool{}
			}
			rs.roots[s.Root] = true
		}
		p.byOrigin[s.Origin] = rs
	}
	return p
}

// reads reports whether some consumer reads the bodies of an inner call
// of origin made under chain.
func (p *bodyPlan) reads(origin string, chain []string) bool {
	if p.all {
		return true
	}
	rs, ok := p.byOrigin[origin]
	if !ok {
		return false
	}
	if rs.any {
		return true
	}
	root := origin
	if len(chain) > 0 {
		root = chain[0]
	}
	return rs.roots[root]
}

// bodyReadsSlot is where a stream's declaration is kept: shared by the
// recorder of the stream and the declaring subscriber, whichever comes
// first. nil in it: no declaration, every inner body is recorded.
type bodyReadsSlot = atomic.Pointer[bodyPlan]

// declared are the declarations of this process's streams, by the stream's
// key (Open's: broker and domain).
var declared struct {
	mu    sync.Mutex
	byKey map[string]*bodyReadsSlot
}

func slotFor(key string) *bodyReadsSlot {
	declared.mu.Lock()
	defer declared.mu.Unlock()
	if declared.byKey == nil {
		declared.byKey = map[string]*bodyReadsSlot{}
	}
	s := declared.byKey[key]
	if s == nil {
		s = new(bodyReadsSlot)
		declared.byKey[key] = s
	}
	return s
}

// streamKey is a stream's identity in this process: its broker and domain.
func streamKey(o StreamOptions) string {
	return o.NatsDSN + "\x00" + o.RedisDSN + "\x00" + o.Domain
}

// DeclareBodyReads tells this process's recorder of the stream o names
// what the domain's consumers read of inner calls' bodies: from then on an
// inner call it records carries its bodies only when reads selects it. The
// process that runs the domain's subscriber calls it ([subscriber.Serve])
// with every consumer it hands the batches — it is the only one that knows
// them all. Before it (and in a process that never calls it) every inner
// body is recorded. It may come before or after the stream's [Open].
func DeclareBodyReads(o StreamOptions, reads BodyReads) {
	slotFor(streamKey(o)).Store(compileBodyReads(reads))
}

// declareBodyReads is DeclareBodyReads for this Recorder's stream alone
// (a Recorder built by New, in a test).
func (r *Recorder) declareBodyReads(reads BodyReads) {
	if r.reads == nil {
		r.reads = new(bodyReadsSlot)
	}
	r.reads.Store(compileBodyReads(reads))
}

// innerBodies reports whether an inner call of this view, made under
// chain, records its bodies.
func (r *Recorder) innerBodies(chain []string) bool {
	if r.reads == nil {
		return true
	}
	p := r.reads.Load()
	return p == nil || p.reads(r.origin, chain)
}

// recordCapped is record with the body cut to budget: the paths cut, each
// prefixed with prefix ("request.", "response."), and whether the body is
// omitted because not even cut it fits.
func recordCapped(m any, budget int, prefix string) (out []byte, cut []string, omitted bool) {
	out, cut, err := recordCut(m, budget)
	if err != nil {
		return nil, nil, true
	}
	for i, c := range cut {
		cut[i] = prefix + c
	}
	return out, cut, false
}
