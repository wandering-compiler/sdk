package sysevents

import (
	"context"
	"errors"
	"log"
	"math"
	"sync"
	"time"

	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	"github.com/wandering-compiler/sdk/go/internal/callmeta"
	"github.com/wandering-compiler/sdk/go/lib/eventbus"
	"github.com/wandering-compiler/sdk/go/lib/redact"
	syseventspb "github.com/wandering-compiler/sdk/go/pb/w17/sysevents"
)

// writeTimeout bounds one Sink.Write attempt; a timed-out attempt is
// retried like a failed one.
const writeTimeout = 30 * time.Second

// write is one queue's writer: it turns pending calls into events, closes
// a batch at BatchBytes or BatchWait after its first event, and writes
// it. It returns once Close closed the queue and the last batch is
// written (or abandoned, when Close's ctx ended).
func (r *Recorder) write(q *queue) {
	defer r.wg.Done()
	var (
		batch   []*syseventspb.SystemEvent
		size    int
		timer   = time.NewTimer(time.Hour)
		timerC  <-chan time.Time
		waiters []chan error
		// A sink that takes encoded events (StreamSink) gets each event
		// marshalled once, here: its encoding gives the batch budget too,
		// and the batch envelope is assembled from it instead of the whole
		// tree being sized and marshalled again. An event that does not
		// encode is sanitized first (sanitize); rawsOK is false only when
		// it still does not, and that batch is written as a message.
		_, encodes = r.cfg.Sink.(encodedSink)
		raws       [][]byte
		rawsOK     = true
		// mds[i] is the md batch[i]'s metadata was encoded from directly
		// (encode); nil when the event carries its metadata itself.
		mds []*callmeta.Meta
		// enc hand-encodes the events (wire.go) into arena, which the next
		// batch reuses: raws are views into it, read only while the batch
		// is written.
		enc   eventEncoder
		arena []byte
	)
	timer.Stop()
	flush := func() {
		timer.Stop()
		timerC = nil
		var err error
		if len(batch) > 0 {
			if !encodes || !rawsOK {
				raws = nil
				// Written as messages: an event whose metadata was encoded
				// from its call's md gets it as a map now.
				for i, md := range mds {
					if md != nil {
						batch[i].Metadata = eventbus.MetadataFromMeta(md)
					}
				}
			}
			err = r.flush(batch, raws)
		}
		for _, w := range waiters {
			w <- err
		}
		batch, size, waiters, rawsOK = nil, 0, nil, true
		clear(raws)
		raws = raws[:0]
		clear(mds)
		mds = mds[:0]
		// A batch is BatchBytes and one event; an arena grown far past that
		// by an outsized event is let go rather than held.
		if cap(arena) > 4*r.cfg.BatchBytes {
			arena = nil
		}
		arena = arena[:0]
	}
	for {
		select {
		case p, ok := <-q.items:
			if !ok {
				flush()
				return
			}
			q.release()
			if len(batch) == 0 {
				timer.Reset(r.cfg.BatchWait)
				timerC = timer.C
			}
			start := len(arena)
			ev, out, md, encoded := r.encode(&enc, arena, p, encodes)
			arena = out
			if !encoded {
				rawsOK = false
			}
			batch = append(batch, ev)
			mds = append(mds, md)
			b := arena[start:len(arena):len(arena)]
			raws = append(raws, b)
			size += protowire.SizeTag(3) + protowire.SizeBytes(len(b))
			if p.done != nil {
				// A sync call waits for its event to be stored: its batch
				// closes now.
				waiters = append(waiters, p.done)
				flush()
				continue
			}
			if size >= r.cfg.BatchBytes {
				flush()
			}
		case <-timerC:
			flush()
		}
	}
}

// encode builds p's event and appends its encoding to arena. Every event
// is encoded, whatever the sink: the encoding is the batch budget, and it
// is the check that the event encodes at all. One that does not (a string
// that is not UTF-8) is made valid here, alone — kept in a batch, it would
// fail the whole batch on every retry until Close; ok is false when even
// that does not encode.
//
// For a sink that takes encoded events (direct) the call's metadata is
// encoded from its md, filtered entry by entry as eventbus.MetadataFromMD
// filters it, instead of being built into a map first: md is then that
// md and the event carries no metadata of its own — the writer sets it
// should the batch be written as messages after all. Otherwise, and when
// md's keys are not lower case, the event carries the map.
func (r *Recorder) encode(enc *eventEncoder, arena []byte, p *pending, direct bool) (ev *syseventspb.SystemEvent, out []byte, md *callmeta.Meta, ok bool) {
	if direct && p.ev == nil && !p.md.Empty() {
		md = p.md
	}
	ev = r.event(p, md == nil)
	start := len(arena)
	var err error
	if md != nil {
		out, err = enc.appendEventMD(arena, ev, md)
	} else {
		out, err = enc.appendEvent(arena, ev)
	}
	if err == nil {
		return ev, out, md, true
	}
	if md != nil {
		ev.Metadata = eventbus.MetadataFromMeta(md)
	}
	ev = r.sanitize(ev)
	out, err = enc.appendEvent(out[:start], ev)
	return ev, out, nil, err == nil
}

// event builds a call's SystemEvent: here, off the request path, each
// message is marshalled once and the metadata filtered as an event
// envelope's is.
//
// The trace ids are views of p's own arrays, not copies: p is the call's
// alone — built once on the request path, never pooled, reused or changed
// once queued — and the event only reads them. The event keeps p alive as
// long as it is held; a sink that keeps a batch keeps its calls' records.
//
// withMD: the event carries the call's metadata (filtered); without it the
// caller writes the metadata itself (encode).
func (r *Recorder) event(p *pending, withMD bool) *syseventspb.SystemEvent {
	if p.ev != nil {
		return p.ev
	}
	// Built in the record's own message: event runs once per record.
	ev := &p.built
	ev.TypeId = p.typeID
	ev.Kind = p.kind
	ev.StartUnixNano = p.start.UnixNano()
	ev.DurationNanos = int64(p.dur)
	p.bodies(ev)
	ev.TraceId = p.trace.TraceID[:]
	ev.SpanId = p.trace.SpanID[:]
	ev.MessagesIn = p.in
	ev.MessagesOut = p.out
	ev.Origin = p.origin
	ev.Edge = p.edge.proto()
	ev.Chain = p.chain
	if !p.trace.IsRoot() {
		ev.ParentSpanId = p.trace.ParentSpanID[:]
	}
	if p.err != nil {
		st := status.Convert(p.err)
		ev.Code = uint32(st.Code())
		ev.Error = st.Message()
	}
	// An edge handler's SetCode is the call's code even when SetError
	// handed over a plain error (which converts to Unknown).
	if p.edge != nil && (p.err == nil || p.edge.code != 0) {
		ev.Code = uint32(p.edge.code)
	}
	if withMD && !p.md.Empty() {
		// The very filter an event envelope passes: the verified principal,
		// scopes, labels, locale and trace keys; never a credential or a
		// transport-internal key (eventbus.ReservedMetadataKey).
		ev.Metadata = eventbus.MetadataFromMeta(p.md)
	}
	return ev
}

// sanitize is ev with its strings made valid UTF-8 (validUTF8), counted
// in Stats.Sanitized. The first one is logged: the text comes from
// clients, and a line per event would let one fill the log.
func (r *Recorder) sanitize(ev *syseventspb.SystemEvent) *syseventspb.SystemEvent {
	if r.sanitized.Add(1) == 1 {
		log.Printf("sysevents: %s: an event of type %x carried a string that is not UTF-8; invalid bytes are recorded as U+FFFD (Stats.Sanitized counts them)", r.cfg.Service, ev.GetTypeId())
	}
	return validUTF8(ev)
}

// bodies sets ev's request and response as recorded, each cut to its
// share of the ceiling, and what was left out on purpose (p.omit: by the
// recording rule; or here, a body that does not fit even cut). The
// response was encoded already on the request path (a unary server call's,
// redacted and cut there; an HTTP edge's body as it was sent, when nothing
// in it is left out — Call.SetSentResponse — and it fits its share), else
// it is encoded now.
func (p *pending) bodies(ev *syseventspb.SystemEvent) {
	omit := p.omit
	cut := p.cut
	hasResp := p.respWired || p.resp != nil
	budget := bodyBudget(hasResp && omit&OmittedRequest == 0)
	if omit&OmittedRequest == 0 {
		var reqCut []string
		var left bool
		ev.Request, reqCut, left = recordCapped(p.req, budget, "request.")
		if left {
			omit |= OmittedRequest
		}
		cut = append(cut, reqCut...)
	}
	switch {
	case omit&OmittedResponse != 0:
	case p.respWired && (p.resp == nil || len(p.respWire) <= budget):
		ev.Response = p.respWire
	case p.resp != nil:
		var respCut []string
		var left bool
		ev.Response, respCut, left = recordCapped(p.resp, budget, "response.")
		if left {
			omit |= OmittedResponse
		}
		cut = append(cut, respCut...)
	}
	ev.Omitted = omit
	ev.Truncated = cut
}

// record is a request or response as an event carries it: its redacted
// encoding (redact.Default — every generated type registers its plan
// there), without the fields that may never leave the request. Anything
// that is not a protobuf message, a message of a type without a plan, and
// one that does not encode is carried as no bytes: what is not known to be
// safe to keep is not written to the stream at all. Uncut: the recorder
// itself cuts through recordCut.
func record(m any) []byte {
	b, _, _ := recordCut(m, 0)
	return b
}

// recordCut is record with the encoding bounded by ceiling (> 0): a body
// above it is cut (redact.Set.Append) and cut names what was; an error
// when not even emptying every variable-size field fits it.
//
// The encoding is made in a pooled scratch buffer and copied out at its
// size: one allocation of its own. (Sizing it first would walk the message
// twice, and proto.Size allocates per map.)
func recordCut(m any, ceiling int) (out []byte, cut []string, err error) {
	pm, ok := m.(proto.Message)
	if !ok || pm == nil {
		return nil, nil, nil
	}
	mr := pm.ProtoReflect()
	if !mr.IsValid() || !redact.Default.Has(mr.Descriptor().FullName()) {
		return nil, nil, nil
	}
	bp := recordBufs.Get().(*[]byte)
	b, cut, err := redact.Default.Append((*bp)[:0], pm, ceiling)
	if errors.Is(err, redact.ErrTooLarge) {
		err = errTooLarge
	} else if err != nil {
		// Not known to be safe: no bytes, as before the ceiling.
		err = nil
	} else if len(b) > 0 {
		out = append([]byte(nil), b...)
	}
	// A buffer grown far past a usual body by an outsized one is let go
	// rather than held.
	if cap(b) <= maxRecordBuf {
		*bp = b
		recordBufs.Put(bp)
	}
	return out, cut, err
}

// errTooLarge: a body does not fit its share of the ceiling even cut.
var errTooLarge = errors.New("sysevents: the body does not fit the record's ceiling")

// recordBufs are record's scratch buffers; one larger than maxRecordBuf is
// not kept.
var recordBufs = sync.Pool{New: func() any { b := make([]byte, 0, 1024); return &b }}

const maxRecordBuf = 64 << 10

// flush writes one batch, retrying with backoff while the sink fails —
// the queue fills meanwhile and the overload rule applies. The drops since
// the previous batch ride on it. Once Close's ctx ended, the batch is
// abandoned and its events count as dropped. It reports whether the sink
// took the batch (nil) or it was abandoned.
func (r *Recorder) flush(events []*syseventspb.SystemEvent, raws [][]byte) error {
	if r.abortCtx.Err() != nil {
		r.lost(len(events))
		return errAbandoned
	}
	batch := &syseventspb.SystemEvents{
		Service:  r.cfg.Service,
		Instance: r.cfg.Instance,
		Events:   events,
		Dropped:  r.takeDropped(),

		Environment:    r.cfg.Environment,
		ServiceVersion: r.cfg.ServiceVersion,
	}
	backoff := r.cfg.RetryMin
	for failures := 0; ; failures++ {
		ctx, cancel := context.WithTimeout(r.abortCtx, writeTimeout)
		var err error
		if es, ok := r.cfg.Sink.(encodedSink); ok && raws != nil {
			err = es.writeEncoded(ctx, batch, raws)
		} else {
			err = r.cfg.Sink.Write(ctx, batch)
		}
		cancel()
		if err == nil {
			if failures > 0 {
				log.Printf("sysevents: %s: the sink took the batch after %d failed writes", r.cfg.Service, failures)
			}
			r.batches.Add(1)
			r.written.Add(uint64(len(events)))
			r.in.add(r.in.batches, 1)
			return nil
		}
		r.writeFailures.Add(1)
		r.in.add(r.in.writeFailure, 1)
		if failures == 0 {
			log.Printf("sysevents: %s: writing a batch of %d events failed, retrying with backoff: %v", r.cfg.Service, len(events), err)
		}
		t := time.NewTimer(backoff)
		select {
		case <-t.C:
		case <-r.abortCtx.Done():
			t.Stop()
			r.lost(len(events))
			return errAbandoned
		}
		backoff = min(2*backoff, r.cfg.RetryMax)
	}
}

// takeDropped is the drop count the next batch reports, reset to what
// does not fit in it.
func (r *Recorder) takeDropped() uint32 {
	n := r.sinceBatch.Swap(0)
	if n > math.MaxUint32 {
		r.sinceBatch.Add(n - math.MaxUint32)
		return math.MaxUint32
	}
	return uint32(n)
}

// lost counts events abandoned at Close: no batch follows to report them.
func (r *Recorder) lost(n int) {
	r.dropped.Add(uint64(n))
	r.in.add(r.in.dropped, int64(n))
}
