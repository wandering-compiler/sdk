package inprocgrpc

import (
	"context"
	"reflect"
	"strings"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"
	"google.golang.org/protobuf/types/known/wrapperspb"

	// Every message type the SDK generates, for the differential test.
	_ "github.com/wandering-compiler/sdk/go/pb/applyfetch"
	_ "github.com/wandering-compiler/sdk/go/pb/applyplan"
	_ "github.com/wandering-compiler/sdk/go/pb/common/distx"
	_ "github.com/wandering-compiler/sdk/go/pb/common/files"
	_ "github.com/wandering-compiler/sdk/go/pb/common/stores"
	_ "github.com/wandering-compiler/sdk/go/pb/consoleapi/auth"
	_ "github.com/wandering-compiler/sdk/go/pb/consoleapi/checkpoints"
	_ "github.com/wandering-compiler/sdk/go/pb/consoleapi/deploy"
	_ "github.com/wandering-compiler/sdk/go/pb/consoleapi/initiatives"
	_ "github.com/wandering-compiler/sdk/go/pb/consoleapi/review"
	_ "github.com/wandering-compiler/sdk/go/pb/consoleapi/rpc"
	_ "github.com/wandering-compiler/sdk/go/pb/consoleapi/support"
	_ "github.com/wandering-compiler/sdk/go/pb/w17"
	_ "github.com/wandering-compiler/sdk/go/pb/w17/db"
	_ "github.com/wandering-compiler/sdk/go/pb/w17/egresscheck"
	_ "github.com/wandering-compiler/sdk/go/pb/w17/grant"
	_ "github.com/wandering-compiler/sdk/go/pb/w17/mysql"
	_ "github.com/wandering-compiler/sdk/go/pb/w17/pg"
	_ "github.com/wandering-compiler/sdk/go/pb/w17/queuedwrite"
	_ "github.com/wandering-compiler/sdk/go/pb/w17/sqlite"
	_ "github.com/wandering-compiler/sdk/go/pb/w17/sysevents"
	_ "github.com/wandering-compiler/sdk/go/pb/w17/time"
	_ "github.com/wandering-compiler/sdk/go/pb/w17compiler"
	_ "github.com/wandering-compiler/sdk/go/pb/w17registry"
	_ "google.golang.org/protobuf/types/known/anypb"
	_ "google.golang.org/protobuf/types/known/apipb"
	_ "google.golang.org/protobuf/types/known/durationpb"
	_ "google.golang.org/protobuf/types/known/fieldmaskpb"
	_ "google.golang.org/protobuf/types/known/sourcecontextpb"
	_ "google.golang.org/protobuf/types/known/typepb"

	secretspb "github.com/wandering-compiler/sdk/go/pb/consoleapi/secrets"
)

// fill sets every field of m — one member of each oneof, two entries of each
// list and map, nested messages to depth 3 — plus an unknown field, so a move
// that dropped or mangled any of it shows in proto.Equal. seed varies the
// values, so two fills of one type differ.
func fill(m protoreflect.Message, depth int, seed int) {
	fds := m.Descriptor().Fields()
	for i := 0; i < fds.Len(); i++ {
		fd := fds.Get(i)
		if od := fd.ContainingOneof(); od != nil && !od.IsSynthetic() && m.WhichOneof(od) != nil {
			continue
		}
		switch {
		case fd.IsList():
			l := m.Mutable(fd).List()
			for j := 0; j < 2; j++ {
				if fd.Message() != nil {
					e := l.NewElement()
					if depth < 3 {
						fill(e.Message(), depth+1, seed+j)
					}
					l.Append(e)
				} else {
					l.Append(scalar(fd, seed+j))
				}
			}
		case fd.IsMap():
			mp := m.Mutable(fd).Map()
			for j := 0; j < 2; j++ {
				k := scalar(fd.MapKey(), seed+j).MapKey()
				if fd.MapValue().Message() != nil {
					v := mp.NewValue()
					if depth < 3 {
						fill(v.Message(), depth+1, seed+j)
					}
					mp.Set(k, v)
				} else {
					mp.Set(k, scalar(fd.MapValue(), seed+j))
				}
			}
		case fd.Message() != nil:
			v := m.NewField(fd)
			if depth < 3 {
				fill(v.Message(), depth+1, seed)
			}
			m.Set(fd, v)
		default:
			m.Set(fd, scalar(fd, seed))
		}
	}
	m.SetUnknown(protowire.AppendVarint(protowire.AppendTag(nil, 536870000, protowire.VarintType), uint64(seed+1)))
}

func scalar(fd protoreflect.FieldDescriptor, seed int) protoreflect.Value {
	n := seed + 1
	switch fd.Kind() {
	case protoreflect.BoolKind:
		return protoreflect.ValueOfBool(true)
	case protoreflect.EnumKind:
		vals := fd.Enum().Values()
		return protoreflect.ValueOfEnum(vals.Get(n % vals.Len()).Number())
	case protoreflect.Int32Kind, protoreflect.Sint32Kind, protoreflect.Sfixed32Kind:
		return protoreflect.ValueOfInt32(int32(n))
	case protoreflect.Int64Kind, protoreflect.Sint64Kind, protoreflect.Sfixed64Kind:
		return protoreflect.ValueOfInt64(int64(n))
	case protoreflect.Uint32Kind, protoreflect.Fixed32Kind:
		return protoreflect.ValueOfUint32(uint32(n))
	case protoreflect.Uint64Kind, protoreflect.Fixed64Kind:
		return protoreflect.ValueOfUint64(uint64(n))
	case protoreflect.FloatKind:
		return protoreflect.ValueOfFloat32(float32(n) + 0.5)
	case protoreflect.DoubleKind:
		return protoreflect.ValueOfFloat64(float64(n) + 0.5)
	case protoreflect.StringKind:
		return protoreflect.ValueOfString(strings.Repeat("s", n))
	case protoreflect.BytesKind:
		return protoreflect.ValueOfBytes([]byte(strings.Repeat("b", n)))
	}
	panic("unhandled kind " + fd.Kind().String())
}

// moveProto must land exactly what a deep copy lands, for every message type
// the SDK links: the same message (proto.Equal, unknown fields included),
// the source left as it was, and two top-level structs that change apart —
// clearing or replacing a field of one leaves the other whole.
func TestMoveProto_MatchesDeepCopyForEveryLinkedType(t *testing.T) {
	moved, copied := 0, 0
	protoregistry.GlobalTypes.RangeMessages(func(mt protoreflect.MessageType) bool {
		name := mt.Descriptor().FullName()
		src := mt.New()
		fill(src, 0, 1)
		want := proto.Clone(src.Interface())

		dst := mt.New()
		fill(dst, 0, 7) // a stale reply: the move must reset it first
		if err := moveProto(dst.Interface(), src.Interface()); err != nil {
			t.Errorf("%s: %v", name, err)
			return true
		}
		if !proto.Equal(dst.Interface(), want) {
			t.Errorf("%s: the moved message differs from a deep copy", name)
		}
		if !proto.Equal(src.Interface(), want) {
			t.Errorf("%s: the move changed its source", name)
		}
		if movePlanOf(reflect.TypeOf(src.Interface())) != nil {
			moved++
		} else {
			copied++
		}

		// Top-level independence, both ways.
		dst.Range(func(fd protoreflect.FieldDescriptor, _ protoreflect.Value) bool {
			dst.Clear(fd)
			return true
		})
		dst.SetUnknown(nil)
		if !proto.Equal(src.Interface(), want) {
			t.Errorf("%s: clearing the destination's fields changed the source", name)
		}
		if err := moveProto(dst.Interface(), src.Interface()); err != nil {
			t.Fatal(err)
		}
		// Replace every top-level field of the source: clear it (lists and
		// maps included — Mutable on one would write into the shared value,
		// which is the nested sharing a move means), then fill it anew.
		src.Range(func(fd protoreflect.FieldDescriptor, _ protoreflect.Value) bool {
			src.Clear(fd)
			return true
		})
		fill(src, 0, 3)
		if !proto.Equal(dst.Interface(), want) {
			t.Errorf("%s: replacing the source's top-level fields changed the destination", name)
		}
		return true
	})
	if moved == 0 {
		t.Fatal("no type took the move path")
	}
	t.Logf("%d types moved, %d deep-copied", moved, copied)
}

// The types a field-by-field move cannot represent are deep-copied: one with
// extensions, a dynamic message. Mismatched and non-message values are errors.
func TestMoveProto_FallbacksAndErrors(t *testing.T) {
	if movePlanOf(reflect.TypeOf(&descriptorpb.FileOptions{})) != nil {
		t.Error("a message with extension fields took the move path")
	}
	if movePlanOf(reflect.TypeOf(&timestamppb.Timestamp{})) == nil {
		t.Error("a plain generated message did not take the move path")
	}

	md := (&timestamppb.Timestamp{}).ProtoReflect().Descriptor()
	src := dynamicpb.NewMessage(md)
	src.Set(md.Fields().ByName("seconds"), protoreflect.ValueOfInt64(42))
	dst := dynamicpb.NewMessage(md)
	if err := moveProto(dst, src); err != nil {
		t.Fatal(err)
	}
	if !proto.Equal(dst, src) {
		t.Error("a dynamic message was not landed")
	}
	src.Set(md.Fields().ByName("seconds"), protoreflect.ValueOfInt64(7))
	if dst.Get(md.Fields().ByName("seconds")).Int() != 42 {
		t.Error("a dynamic message was shared, not deep-copied")
	}

	// Another Go type of the same message lands by a deep copy, both ways —
	// a dynamicpb reply for a generated response (lib/egress), and back.
	gen := &timestamppb.Timestamp{Seconds: 9}
	dyn := dynamicpb.NewMessage(md)
	if err := moveProto(dyn, gen); err != nil {
		t.Fatalf("dynamicpb <- generated: %v", err)
	}
	if !proto.Equal(dyn, gen) {
		t.Error("dynamicpb <- generated: not landed")
	}
	gen.Seconds = 10
	if dyn.Get(md.Fields().ByName("seconds")).Int() != 9 {
		t.Error("dynamicpb <- generated: shared, not copied")
	}
	back := &timestamppb.Timestamp{Seconds: 77}
	if err := moveProto(back, dyn); err != nil {
		t.Fatalf("generated <- dynamicpb: %v", err)
	}
	if back.GetSeconds() != 9 {
		t.Errorf("generated <- dynamicpb: seconds %d", back.GetSeconds())
	}
	if err := moveProto(dynamicpb.NewMessage((&wrapperspb.StringValue{}).ProtoReflect().Descriptor()), gen); err == nil {
		t.Error("a Timestamp landed in a dynamic StringValue")
	}

	if err := moveProto(&timestamppb.Timestamp{}, wrapperspb.String("x")); err == nil {
		t.Error("landing a StringValue in a Timestamp was not refused")
	}
	if err := moveProto(&timestamppb.Timestamp{}, "x"); err == nil {
		t.Error("a non-message source was not refused")
	}
	if err := moveProto("x", &timestamppb.Timestamp{}); err == nil {
		t.Error("a non-message destination was not refused")
	}

	// A nil source is the empty message.
	got := &timestamppb.Timestamp{Seconds: 5}
	if err := moveProto(got, (*timestamppb.Timestamp)(nil)); err != nil || got.GetSeconds() != 0 {
		t.Errorf("a nil source: %v, seconds %d", err, got.GetSeconds())
	}

	// Oneof members move with their wrapper.
	v := &structpb.Value{}
	if err := moveProto(v, structpb.NewStringValue("one")); err != nil || v.GetStringValue() != "one" {
		t.Errorf("oneof: %v, %q", err, v.GetStringValue())
	}
}

func secretRow(i int) *secretspb.SecretKey {
	return &secretspb.SecretKey{Service: "svc", Key: strings.Repeat("k", i%7+1), UpdatedAt: timestamppb.Now(), UpdatedBy: "u", Plain: i%2 == 0, Value: "v"}
}

// The move allocates nothing, whatever the size of the tree it hands over —
// a deep copy of the same 100-row list is about 200 allocations.
func TestMoveProto_AllocCeilings(t *testing.T) {
	get := secretRow(1)
	list := &secretspb.ListSecretKeysResp{}
	for i := 0; i < 100; i++ {
		list.Keys = append(list.Keys, secretRow(i))
	}
	gotGet, gotList := new(secretspb.SecretKey), new(secretspb.ListSecretKeysResp)
	for _, tc := range []struct {
		name     string
		dst, src proto.Message
		ceiling  float64
	}{
		{"get", gotGet, get, 0},
		{"list100", gotList, list, 0},
	} {
		n := testing.AllocsPerRun(100, func() {
			if err := moveProto(tc.dst, tc.src); err != nil {
				t.Fatal(err)
			}
		})
		if n > tc.ceiling {
			t.Errorf("%s: %.0f allocations, ceiling %.0f", tc.name, n, tc.ceiling)
		}
	}
	if !proto.Equal(gotList, list) || &gotList.Keys[0] != &list.Keys[0] {
		t.Error("the list was not moved")
	}
}

// A stream message is cloned once, when it is sent, and the clone is moved
// into the receiver's message: receiving a 100-row list costs no second copy.
func TestStreamRecv_MovesTheSentClone(t *testing.T) {
	list := &secretspb.ListSecretKeysResp{}
	for i := 0; i < 100; i++ {
		list.Keys = append(list.Keys, secretRow(i))
	}
	clone := proto.Clone(list)
	p := &inprocStream{clientCtx: context.Background(), s2c: make(chan protomsg, 1), finished: make(chan struct{})}
	got := new(secretspb.ListSecretKeysResp)
	n := testing.AllocsPerRun(100, func() {
		p.s2c <- clone
		if err := (clientStream{p}).RecvMsg(got); err != nil {
			t.Fatal(err)
		}
	})
	if n > 0 {
		t.Errorf("receiving a 100-row list: %.0f allocations, ceiling 0", n)
	}
	if !proto.Equal(got, list) {
		t.Error("the received list differs from the sent one")
	}

	q := &inprocStream{serverCtx: context.Background(), c2s: make(chan protomsg, 1)}
	gotReq := new(secretspb.ListSecretKeysResp)
	n = testing.AllocsPerRun(100, func() {
		q.c2s <- clone
		if err := (serverStream{q}).RecvMsg(gotReq); err != nil {
			t.Fatal(err)
		}
	})
	if n > 0 {
		t.Errorf("the handler receiving a 100-row list: %.0f allocations, ceiling 0", n)
	}
}

// A unary call's response is moved into the reply, so what a call costs does
// not grow with the size of what it answers: a 100-row list costs what a
// single row costs. (The deep copy this replaced cost one allocation per
// nested message: about 2 per row here, ~208 for the list.)
func TestInvoke_AllocCeilings(t *testing.T) {
	get := secretRow(1)
	list := &secretspb.ListSecretKeysResp{}
	for i := 0; i < 100; i++ {
		list.Keys = append(list.Keys, secretRow(i))
	}
	conn := New()
	// The handlers answer prebuilt messages so that only the bridge's own
	// allocations are counted. (A real handler must not return a message it
	// keeps — the contract in the package doc; the test never changes them.)
	conn.RegisterService(&grpc.ServiceDesc{
		ServiceName: "test.Alloc",
		HandlerType: (*any)(nil),
		Methods: []grpc.MethodDesc{
			{MethodName: "Get", Handler: func(_ any, _ context.Context, dec func(any) error, _ grpc.UnaryServerInterceptor) (any, error) {
				return get, dec(new(emptypb.Empty))
			}},
			{MethodName: "List", Handler: func(_ any, _ context.Context, dec func(any) error, _ grpc.UnaryServerInterceptor) (any, error) {
				return list, dec(new(emptypb.Empty))
			}},
		},
	}, struct{}{})
	ctx, in := context.Background(), new(emptypb.Empty)
	gotGet, gotList := new(secretspb.SecretKey), new(secretspb.ListSecretKeysResp)
	nGet := testing.AllocsPerRun(200, func() {
		if err := conn.Invoke(ctx, "/test.Alloc/Get", in, gotGet); err != nil {
			t.Fatal(err)
		}
	})
	nList := testing.AllocsPerRun(200, func() {
		if err := conn.Invoke(ctx, "/test.Alloc/List", in, gotList); err != nil {
			t.Fatal(err)
		}
	})
	t.Logf("allocations per call: get %.0f, list100 %.0f", nGet, nList)
	// 8 → 7 when the call's transport stream moved into the context node
	// that carries the callee's metadata (TODO #1).
	if nGet > 7 {
		t.Errorf("a call costs %.0f allocations, ceiling 7", nGet)
	}
	if nList > nGet {
		t.Errorf("list100 costs %.0f allocations, get %.0f: the response is copied per row", nList, nGet)
	}
	if !proto.Equal(gotList, list) || !proto.Equal(gotGet, get) {
		t.Error("the replies differ from the responses")
	}
}
