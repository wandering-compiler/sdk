package sysevents

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/wandering-compiler/sdk/go/core/tracectx"
	"github.com/wandering-compiler/sdk/go/internal/callmeta"
	"github.com/wandering-compiler/sdk/go/internal/callmeta/callmetatest"
	"github.com/wandering-compiler/sdk/go/lib/eventbus"
	syseventspb "github.com/wandering-compiler/sdk/go/pb/w17/sysevents"
)

// The metadata an encoded sink's events carry is written from the call's
// md (Recorder.encode → appendEventMD); every other sink's events carry the
// map eventbus.MetadataFromMD builds, as every event did before. The two
// are held to each other here: the same bytes, the same decoded event, and
// never a reserved key.

// mdTrace is one fixed trace (tracectx.New makes a new span id per call).
var mdTrace = tracectx.New("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")

// metaOf is md as a call's typed metadata (nil for nil).
func metaOf(md metadata.MD) *callmeta.Meta {
	if md == nil {
		return nil
	}
	return callmeta.Parse(md)
}

// mdPending is a call record carrying md, built afresh per use (the writer
// builds the event into the record).
func mdPending(md metadata.MD, errText string) *pending {
	p := &pending{
		typeID: 7, kind: syseventspb.Kind_KIND_UNARY, req: wrapperspb.String("hi"), md: metaOf(md),
		start: time.Unix(1700000000, 0), dur: time.Millisecond, origin: OriginStorage, chain: []string{"rest"},
		trace: mdTrace,
	}
	p.respWire, p.respWired = []byte{0x0a, 0x02, 'o', 'k'}, true
	if errText != "" {
		p.err = status.Error(codes.InvalidArgument, errText)
	}
	return p
}

// referenceEncode is the writer as it was: the event with its metadata map,
// encoded; sanitized and encoded again when it does not encode.
func referenceEncode(r *Recorder, p *pending) (*syseventspb.SystemEvent, []byte, bool) {
	var enc eventEncoder
	ev := r.event(p, true)
	b, err := enc.appendEvent(nil, ev)
	if err != nil {
		ev = validUTF8(ev)
		b, err = enc.appendEvent(nil, ev)
	}
	return ev, b, err == nil
}

// checkMDEncoding holds the writer's encoding of a call carrying md to the
// reference one.
func checkMDEncoding(t *testing.T, r *Recorder, md metadata.MD, errText string) {
	t.Helper()
	wantEv, want, wantOK := referenceEncode(r, mdPending(md, errText))
	var enc eventEncoder
	// A dirty encoder (an earlier event's scratch) and an arena already
	// holding a batch's events: the appended bytes are this event's alone.
	_, _ = enc.appendEventMD(nil, &syseventspb.SystemEvent{}, callmeta.Parse(metadata.MD{"x-left-over": {"v"}}))
	arena := []byte("earlier events")
	gotEv, out, direct, ok := r.encode(&enc, arena, mdPending(md, errText), true)
	if ok != wantOK {
		t.Fatalf("md %v: encoded %v, reference %v", md, ok, wantOK)
	}
	if !bytes.Equal(out[:len(arena)], []byte("earlier events")) {
		t.Fatalf("md %v: the arena's earlier bytes changed", md)
	}
	got := out[len(arena):]
	if ok && !bytes.Equal(got, want) {
		t.Fatalf("md %v:\n got %x\nwant %x", md, got, want)
	}
	if direct != nil {
		if len(gotEv.GetMetadata()) != 0 {
			t.Fatalf("md %v: written from md, yet the event carries a map", md)
		}
		gotEv.Metadata = eventbus.MetadataFromMeta(direct) // what the writer sets on a batch written as messages
	}
	if !proto.Equal(gotEv, wantEv) {
		t.Fatalf("md %v: event\n got %v\nwant %v", md, gotEv, wantEv)
	}
	if !ok {
		return
	}
	var dec syseventspb.SystemEvent
	if err := proto.Unmarshal(got, &dec); err != nil {
		t.Fatalf("md %v: %v", md, err)
	}
	var ref syseventspb.SystemEvent
	if err := proto.Unmarshal(want, &ref); err != nil || !proto.Equal(&dec, &ref) {
		t.Fatalf("md %v: decoded\n got %v\nwant %v (%v)", md, &dec, &ref, err)
	}
	for k := range dec.GetMetadata() {
		if eventbus.ReservedMetadataKey(k) {
			t.Fatalf("md %v: reserved key %q in the event", md, k)
		}
	}
}

func mdShapes() map[string]metadata.MD {
	many := metadata.MD{}
	for i := range 40 {
		many[fmt.Sprintf("x-custom-%02d", 39-i)] = []string{fmt.Sprint(i)}
	}
	many["authorization"] = []string{"Bearer s"}
	return map[string]metadata.MD{
		"nil":   nil,
		"empty": {},
		"only reserved": {
			"authorization": {"Bearer s"}, "cookie": {"c=1"}, "w17-tx-id": {"tx"}, "w17-conn-id": {"c"},
			"w17-origins": {"rest"}, "x-api-key": {"k"}, "grpcgateway-cookie": {"c"}, "dpop": {"p"},
			"x-w17-credential": {"cr"}, "x-session-id": {"s"}, "proxy-authorization": {"b"}, "set-cookie": {"x"},
		},
		"gateway stamped": allocMD(),
		"gateway-owned multi": {
			"x-w17-user": {"first", "second"}, "w17-label-org": {"", "late"}, "x-w17-scope-org": {"o1", ""},
		},
		"others last non-blank": {
			"w17-language": {"cs", " ", ""}, "w17-format-locale": {"", ""}, "x-request-id": {"a", "b"},
			"baggage": {" "}, "tracestate": {"t", "\t"},
		},
		"no values":            {"x-foo": {}, "x-w17-user": {}, "x-bar": {"v"}},
		"empty key and value":  {"": {"v"}, "x-empty": {""}},
		"odd names":            {"x-author-id": {"a"}, "x-keyboard-layout": {"cz"}, "x-api_key": {"k"}, "x.token": {"t"}, "x--": {"d"}},
		"upper case":           {"X-W17-User": {"u"}, "Authorization": {"b"}, "W17-Language": {"cs"}, "x-request-id": {"r"}},
		"invalid utf8 value":   {"x-w17-user": {"u"}, "w17-language": {"c\xffs"}},
		"invalid utf8 key":     {"x-\xfe": {"v"}, "x-ok": {"o"}},
		"invalid utf8 dropped": {"authorization": {"\xff"}, "x-ok": {"o"}},
		"many":                 many,
	}
}

func TestEncode_MetadataFromMDIsTheMapsEncoding(t *testing.T) {
	r, _ := allocRecorder()
	for name, md := range mdShapes() {
		t.Run(name, func(t *testing.T) {
			checkMDEncoding(t, r, md, "")
			checkMDEncoding(t, r, md, "bad \xff text") // the event sanitized for another string
		})
	}
}

// Only an encoded sink's events are written from md; a sink that is handed
// messages gets the map, and an event built already is taken as it is.
func TestEncode_DirectOnlyForEncodedSinks(t *testing.T) {
	r, _ := allocRecorder()
	var enc eventEncoder
	md := allocMD()
	if ev, _, direct, _ := r.encode(&enc, nil, mdPending(md, ""), false); direct != nil || len(ev.GetMetadata()) == 0 {
		t.Fatalf("message sink: direct %v, metadata %v", direct, ev.GetMetadata())
	}
	if ev, _, direct, _ := r.encode(&enc, nil, mdPending(md, ""), true); direct == nil || ev.Metadata != nil {
		t.Fatalf("encoded sink: direct %v, metadata %v", direct, ev.GetMetadata())
	}
	built := &syseventspb.SystemEvent{Kind: syseventspb.Kind_KIND_METRICS}
	if ev, _, direct, _ := r.encode(&enc, nil, &pending{ev: built, md: metaOf(md)}, true); ev != built || direct != nil {
		t.Fatal("an event built already was rebuilt")
	}
	if _, err := enc.appendEventMD(nil, &syseventspb.SystemEvent{Metadata: map[string]string{"a": "b"}}, metaOf(md)); err == nil {
		t.Fatal("metadata given twice was encoded")
	}
}

// End to end through a StreamSink: the batch the broker gets decodes to the
// events a message sink gets, metadata included.
func TestEncode_StreamSinkBatchCarriesTheFilteredMetadata(t *testing.T) {
	var d lockedEncodedDispatcher
	r := New(Config{Service: "s", Origin: OriginStorage, Sink: StreamSink{Dispatcher: &d}})
	icpt := r.UnaryServerInterceptor()
	for name, md := range mdShapes() {
		if strings.Contains(name, "invalid") || name == "upper case" {
			continue
		}
		ctx := callmetatest.NewIncomingContext(context.Background(), md)
		_, _ = icpt(ctx, wrapperspb.String(name), &grpcInfo, func(context.Context, any) (any, error) { return wrapperspb.String("ok"), nil })
	}
	closeOK(t, r)
	got := map[string]map[string]string{}
	for _, raw := range d.all() {
		var b syseventspb.SystemEvents
		if err := proto.Unmarshal(raw, &b); err != nil {
			t.Fatal(err)
		}
		for _, ev := range b.GetEvents() {
			var req wrapperspb.StringValue
			if err := proto.Unmarshal(ev.GetRequest(), &req); err != nil {
				t.Fatal(err)
			}
			got[req.GetValue()] = ev.GetMetadata()
		}
	}
	for name, md := range mdShapes() {
		if strings.Contains(name, "invalid") || name == "upper case" {
			continue
		}
		want := eventbus.MetadataFromMD(md)
		g := got[name]
		if len(g) != len(want) {
			t.Fatalf("%s: metadata %v, want %v", name, g, want)
		}
		for k, v := range want {
			if g[k] != v {
				t.Fatalf("%s: metadata %v, want %v", name, g, want)
			}
		}
	}
}

var grpcInfo = grpc.UnaryServerInfo{FullMethod: echoMethod}

type lockedEncodedDispatcher struct {
	mu   sync.Mutex
	raws [][]byte
}

func (d *lockedEncodedDispatcher) Dispatch(_ context.Context, _, _ string, m proto.Message) error {
	b, err := proto.Marshal(m)
	d.mu.Lock()
	d.raws = append(d.raws, b)
	d.mu.Unlock()
	return err
}

func (d *lockedEncodedDispatcher) DispatchEncoded(_ context.Context, _, _ string, raw []byte) error {
	d.mu.Lock()
	d.raws = append(d.raws, append([]byte(nil), raw...))
	d.mu.Unlock()
	return nil
}

func (d *lockedEncodedDispatcher) all() [][]byte {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.raws
}

// FuzzEncode_Metadata: any metadata — reserved, gateway-owned, mixed case,
// empty and repeated values, invalid UTF-8 — encodes to the reference's
// bytes, and no reserved key reaches the event. The input is entries
// separated by 0x00, a key and its values by 0x01.
func FuzzEncode_Metadata(f *testing.F) {
	for _, md := range mdShapes() {
		var b []byte
		for k, vs := range md {
			b = append(b, k...)
			for _, v := range vs {
				b = append(b, 0x01)
				b = append(b, v...)
			}
			b = append(b, 0x00)
		}
		f.Add(b)
	}
	f.Add([]byte("x-w17-user\x01a\x01b\x00Authorization\x01x\x00w17-tx-id\x01t\x00x-y\x01\x01 \x00"))
	r, _ := allocRecorder()
	f.Fuzz(func(t *testing.T, in []byte) {
		md := metadata.MD{}
		lower := map[string]bool{}
		for _, entry := range bytes.Split(in, []byte{0}) {
			if len(entry) == 0 {
				continue
			}
			parts := strings.Split(string(entry), "\x01")
			k := parts[0]
			// Two keys that differ only in case are one key once a context
			// reads them, and two whose invalid UTF-8 is replaced alike are
			// one key once sanitized: which value wins depends on map order
			// there (gRPC's FromIncomingContext, the sanitizer's rekeying),
			// before this change as after it.
			norm := strings.ToLower(strings.ToValidUTF8(k, "\uFFFD"))
			if lower[norm] {
				return
			}
			lower[norm] = true
			md[k] = append(md[k], parts[1:]...)
		}
		checkMDEncoding(t, r, md, "")
	})
}
