package subscriber

import (
	"sync"
	"sync/atomic"
	"unicode/utf8"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/wandering-compiler/sdk/go/lib/sysevents"
	syseventspb "github.com/wandering-compiler/sdk/go/pb/w17/sysevents"
)

// Lazy decoding.
//
// A batch is VALIDATED in full when it arrives — every byte proto.Unmarshal
// would read, with the same verdict — so a batch that does not decode is
// still refused at delivery, with proto.Unmarshal's own error (the
// refused envelope is decoded eagerly to get it). What is not built then
// is the decoded form: the batch's header and each event's header fields
// are read with one scan, and an event's SystemEvent, chain and bodies
// are decoded from its bytes on the first call of their accessor.
//
// The bytes an event decodes from are the batch's own: the envelope the
// bus handed over is copied once (or is already a fresh buffer, when
// withoutParts dropped parts from it), so a transport that reuses its
// buffer after the handler returns cannot change an event a Drop consumer
// reads later.

// The SystemEvents and SystemEvent fields the scan reads.
const (
	fieldService        = 1
	fieldInstance       = 2
	fieldDropped        = 4
	fieldEnvironment    = 5
	fieldServiceVersion = 6

	fieldTypeID  = 1
	fieldCode    = 6
	fieldTraceID = 7
	fieldKind    = 11
	fieldOrigin  = 15
	fieldEdge    = 16
	fieldChain   = 19
	fieldWeight  = 20
	fieldOmitted = 21
)

// lazyEvent is what an Event decodes its parts from.
type lazyEvent struct {
	dec *runner
	// enc is the encoded SystemEvent, as kept: in the batch's own buffer.
	enc []byte
	// md is the method the bodies decode as; nil when they are not decoded.
	md protoreflect.MethodDescriptor
	// request and response are the encoded bodies; wantRequest and
	// wantResponse say whether the accessor decodes them.
	request, response         []byte
	wantRequest, wantResponse bool

	origin  string
	traceID []byte
	weight  uint32

	rawOnce, chainOnce, requestOnce, responseOnce sync.Once
	chain                                         []string
	// raw, requestMsg and responseMsg are the parts decoded on first use;
	// kept here rather than on the Event so a copied Event shares them.
	raw                     *syseventspb.SystemEvent
	requestMsg, responseMsg proto.Message
}

// decodeBatch is envelope's batch, its events decoded lazily; a Permanent
// error, the one decodeEager answers, when it is not a SystemEvents batch.
func (s *runner) decodeBatch(envelope []byte) (*Batch, error) {
	if s.skip&Bodies != 0 {
		// Without bodies nothing costly is left to defer: the stripped
		// event is one Unmarshal, while lazily it is a validation, a scan
		// and the same Unmarshal on Raw (BenchmarkDecode, omits=3).
		return s.decodeEager(envelope)
	}
	kept := withoutParts(envelope, s.skip)
	if !validMessage(systemEventsSpec(), kept) {
		// Refused: proto.Unmarshal says why. Should it accept what the
		// validation refused, the batch is decoded eagerly, as it was.
		return s.decodeEager(envelope)
	}
	if len(kept) > 0 && len(envelope) > 0 && &kept[0] == &envelope[0] {
		// The bus's buffer: the events must not alias it.
		kept = append([]byte(nil), kept...)
	}
	return s.decodeLazy(kept), nil
}

// decodeLazy is the batch of a validated envelope it owns.
func (s *runner) decodeLazy(envelope []byte) *Batch {
	n := 0
	for b := envelope; len(b) > 0; {
		num, typ, tn := protowire.ConsumeTag(b)
		m := protowire.ConsumeFieldValue(num, typ, b[tn:])
		if num == fieldEvents && typ == protowire.BytesType {
			n++
		}
		b = b[tn+m:]
	}
	batch := &Batch{Events: make([]*Event, n)}
	events := make([]Event, n)
	lazies := make([]lazyEvent, n)
	var service, instance, environment, version []byte
	i := 0
	for b := envelope; len(b) > 0; {
		num, typ, tn := protowire.ConsumeTag(b)
		m := protowire.ConsumeFieldValue(num, typ, b[tn:])
		v := b[tn : tn+m]
		b = b[tn+m:]
		switch {
		case typ == protowire.BytesType && num == fieldEvents:
			ev, _ := protowire.ConsumeBytes(v)
			events[i].lazy = &lazies[i]
			s.scanEvent(&events[i], ev)
			batch.Events[i] = &events[i]
			i++
		case typ == protowire.BytesType && num == fieldService:
			service, _ = protowire.ConsumeBytes(v)
		case typ == protowire.BytesType && num == fieldInstance:
			instance, _ = protowire.ConsumeBytes(v)
		case typ == protowire.BytesType && num == fieldEnvironment:
			environment, _ = protowire.ConsumeBytes(v)
		case typ == protowire.BytesType && num == fieldServiceVersion:
			version, _ = protowire.ConsumeBytes(v)
		case typ == protowire.VarintType && num == fieldDropped:
			d, _ := protowire.ConsumeVarint(v)
			batch.Dropped = uint32(d) //nolint:gosec // G115: proto truncates a uint32 field so.
		}
	}
	batch.Service, batch.Instance = s.names.intern(service), s.names.intern(instance)
	batch.Environment, batch.ServiceVersion = s.names.intern(environment), s.names.intern(version)
	return batch
}

// scanEvent reads the header of the encoded event ev into e (whose lazy
// part is zero), as proto.Unmarshal would: the last occurrence of a field
// wins, and one of the wrong wire type is not the field.
func (s *runner) scanEvent(e *Event, ev []byte) {
	l := e.lazy
	l.dec, l.enc = s, ev
	var (
		typeID   uint64
		code     uint32
		omitted  uint32
		kind     syseventspb.Kind
		hasEdge  bool
		originB  []byte
		varint   uint64
		bytesVal []byte
	)
	for b := ev; len(b) > 0; {
		num, typ, tn := protowire.ConsumeTag(b)
		m := protowire.ConsumeFieldValue(num, typ, b[tn:])
		v := b[tn : tn+m]
		b = b[tn+m:]
		switch typ {
		case protowire.VarintType:
			varint, _ = protowire.ConsumeVarint(v)
			switch num {
			case fieldCode:
				code = uint32(varint) //nolint:gosec // G115: proto truncates a uint32 field so.
			case fieldKind:
				kind = syseventspb.Kind(int32(varint)) //nolint:gosec // G115: proto truncates an enum so.
			case fieldWeight:
				l.weight = uint32(varint) //nolint:gosec // G115: proto truncates a uint32 field so.
			case fieldOmitted:
				omitted = uint32(varint) //nolint:gosec // G115: proto truncates a uint32 field so.
			}
		case protowire.Fixed64Type:
			if num == fieldTypeID {
				typeID, _ = protowire.ConsumeFixed64(v)
			}
		case protowire.BytesType:
			bytesVal, _ = protowire.ConsumeBytes(v)
			switch num {
			case fieldRequest:
				l.request = bytesVal
			case fieldResponse:
				l.response = bytesVal
			case fieldTraceID:
				l.traceID = bytesVal
			case fieldOrigin:
				originB = bytesVal
			case fieldEdge:
				hasEdge = true
			}
		}
	}
	l.origin = origin(originB)
	mt, ok := s.methods[typeID]
	if !ok || typeID == 0 {
		return
	}
	e.method = mt.name
	if kind == syseventspb.Kind_KIND_STREAM || s.skip&Bodies != 0 {
		return
	}
	l.md = mt.desc
	// As the eager decode: a gRPC call carries its request, and its
	// response unless it failed, except what the recorder left out on
	// purpose; an HTTP edge only what its handler handed over.
	grpcCall := !hasEdge
	l.wantRequest = omitted&sysevents.OmittedRequest == 0 && (len(l.request) > 0 || grpcCall)
	l.wantResponse = omitted&sysevents.OmittedResponse == 0 && code == 0 && (len(l.response) > 0 || grpcCall)
}

// origin is b as a string, the recorders' own origins without allocating.
func origin(b []byte) string {
	switch string(b) {
	case "":
		return ""
	case sysevents.OriginREST:
		return sysevents.OriginREST
	case sysevents.OriginAdmin:
		return sysevents.OriginAdmin
	case sysevents.OriginMCP:
		return sysevents.OriginMCP
	case sysevents.OriginRPC:
		return sysevents.OriginRPC
	case sysevents.OriginCLI:
		return sysevents.OriginCLI
	case sysevents.OriginStorage:
		return sysevents.OriginStorage
	case sysevents.OriginBusiness:
		return sysevents.OriginBusiness
	case sysevents.OriginEventbus:
		return sysevents.OriginEventbus
	}
	return string(b)
}

// names interns the strings every batch of a writer repeats — its
// service, instance, environment and version: a handful per deployment,
// each kept once instead of copied out of every batch. The table is
// replaced whole on an addition (a lookup takes no lock and, by
// m[string(b)], allocates nothing) and holds at most maxNames: past that a
// new string is copied, as it was before.
type names struct {
	mu sync.Mutex
	m  atomic.Pointer[map[string]string]
}

const maxNames = 64

func (n *names) intern(b []byte) string {
	if len(b) == 0 {
		return ""
	}
	if m := n.m.Load(); m != nil {
		if s, ok := (*m)[string(b)]; ok {
			return s
		}
	}
	s := string(b)
	n.mu.Lock()
	defer n.mu.Unlock()
	var cur map[string]string
	if m := n.m.Load(); m != nil {
		cur = *m
	}
	if _, ok := cur[s]; ok || len(cur) >= maxNames {
		return s
	}
	next := make(map[string]string, len(cur)+1)
	for k, v := range cur {
		next[k] = v
	}
	next[s] = s
	n.m.Store(&next)
	return s
}

// decodeRaw is the event's SystemEvent without its bodies: the encoded
// event decoded around them (decoding consecutive pieces merges them, as
// decoding the whole would), so the bodies are never copied. A body of the
// wrong wire type is an unknown field, kept as the eager decode keeps it.
func (l *lazyEvent) decodeRaw() *syseventspb.SystemEvent {
	out := new(syseventspb.SystemEvent)
	merge := proto.UnmarshalOptions{Merge: true}
	start := 0
	for at := 0; at < len(l.enc); {
		num, typ, tn := protowire.ConsumeTag(l.enc[at:])
		m := protowire.ConsumeFieldValue(num, typ, l.enc[at+tn:])
		if typ == protowire.BytesType && (num == fieldRequest || num == fieldResponse) {
			if start < at {
				_ = merge.Unmarshal(l.enc[start:at], out) // validated
			}
			start = at + tn + m
		}
		at += tn + m
	}
	if start < len(l.enc) {
		_ = merge.Unmarshal(l.enc[start:], out) // validated
	}
	return out
}

// decodeChain is the event's chain, nil when it has none.
func (l *lazyEvent) decodeChain() {
	for b := l.enc; len(b) > 0; {
		num, typ, tn := protowire.ConsumeTag(b)
		m := protowire.ConsumeFieldValue(num, typ, b[tn:])
		if num == fieldChain && typ == protowire.BytesType {
			v, _ := protowire.ConsumeBytes(b[tn:])
			l.chain = append(l.chain, origin(v))
		}
		b = b[tn+m:]
	}
}

// wireSpec is what validMessage checks of one message type: its fields by
// number (index 0 unused, and a number past the end is unknown).
type wireSpec struct {
	fields []fieldSpec
}

// fieldSpec is one known field: the wire type it decodes from, and what
// decoding it checks beyond the framing.
type fieldSpec struct {
	known bool
	typ   protowire.Type
	// utf8: a string proto.Unmarshal refuses when it is not UTF-8.
	utf8 bool
	// msg: a message (or map entry) whose bytes are decoded in turn.
	msg *wireSpec
	// packed: a repeated scalar that also decodes packed, from bytes of
	// elems.
	packed bool
	elem   protowire.Type
}

// systemEventsSpec is the spec of SystemEvents, built once from the
// generated descriptors.
var systemEventsSpec = sync.OnceValue(func() *wireSpec {
	return specOf((&syseventspb.SystemEvents{}).ProtoReflect().Descriptor(), map[protoreflect.FullName]*wireSpec{})
})

func specOf(md protoreflect.MessageDescriptor, seen map[protoreflect.FullName]*wireSpec) *wireSpec {
	if s, ok := seen[md.FullName()]; ok {
		return s
	}
	s := &wireSpec{}
	seen[md.FullName()] = s
	fds := md.Fields()
	top := 0
	for i := 0; i < fds.Len(); i++ {
		top = max(top, int(fds.Get(i).Number()))
	}
	s.fields = make([]fieldSpec, top+1)
	for i := 0; i < fds.Len(); i++ {
		fd := fds.Get(i)
		f := fieldSpec{known: true, typ: wireType(fd.Kind())}
		switch fd.Kind() {
		case protoreflect.StringKind:
			// proto3 and editions validate by default; stricter than the
			// decoder only costs the eager fallback.
			f.utf8 = fd.ParentFile().Syntax() != protoreflect.Proto2
		case protoreflect.MessageKind, protoreflect.GroupKind:
			f.msg = specOf(fd.Message(), seen)
		case protoreflect.BytesKind:
		default:
			if fd.IsList() {
				f.packed, f.elem = true, f.typ
			}
		}
		s.fields[fd.Number()] = f
	}
	return s
}

// wireType is the wire type a field of kind k decodes from.
func wireType(k protoreflect.Kind) protowire.Type {
	switch k {
	case protoreflect.StringKind, protoreflect.BytesKind, protoreflect.MessageKind:
		return protowire.BytesType
	case protoreflect.GroupKind:
		return protowire.StartGroupType
	case protoreflect.Fixed32Kind, protoreflect.Sfixed32Kind, protoreflect.FloatKind:
		return protowire.Fixed32Type
	case protoreflect.Fixed64Kind, protoreflect.Sfixed64Kind, protoreflect.DoubleKind:
		return protowire.Fixed64Type
	}
	return protowire.VarintType
}

// validMessage reports whether proto.Unmarshal decodes b as the message
// of spec: the framing of every field, known or not; the value of a known
// field of its own wire type (packed, for a repeated scalar), UTF-8 for a
// string, and a message's bytes in turn. A known field of another wire type
// is an unknown field to the decoder, so only its framing counts.
func validMessage(spec *wireSpec, b []byte) bool {
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 || num > protowire.MaxValidNumber || typ == protowire.EndGroupType {
			return false
		}
		b = b[n:]
		var f *fieldSpec
		if int(num) < len(spec.fields) && spec.fields[num].known {
			f = &spec.fields[num]
		}
		switch {
		case f != nil && typ == f.typ && typ == protowire.StartGroupType:
			// No SystemEvents message has a group: refusing one only costs
			// the eager fallback.
			return false
		case f != nil && typ == f.typ && typ == protowire.BytesType:
			var v []byte
			v, n = protowire.ConsumeBytes(b)
			if n >= 0 && (f.utf8 && !utf8.Valid(v) || f.msg != nil && !validMessage(f.msg, v)) {
				return false
			}
		case f != nil && f.packed && typ == protowire.BytesType:
			var v []byte
			v, n = protowire.ConsumeBytes(b)
			if n >= 0 && !validPacked(f.elem, v) {
				return false
			}
		default:
			// A scalar of its own wire type, or a field the decoder keeps
			// as unknown: the framing is the whole check.
			n = protowire.ConsumeFieldValue(num, typ, b)
		}
		if n < 0 {
			return false
		}
		b = b[n:]
	}
	return true
}

// validPacked reports whether b is whole elements of wire type elem.
func validPacked(elem protowire.Type, b []byte) bool {
	for len(b) > 0 {
		var n int
		switch elem {
		case protowire.Fixed32Type:
			_, n = protowire.ConsumeFixed32(b)
		case protowire.Fixed64Type:
			_, n = protowire.ConsumeFixed64(b)
		default:
			_, n = protowire.ConsumeVarint(b)
		}
		if n < 0 {
			return false
		}
		b = b[n:]
	}
	return true
}
