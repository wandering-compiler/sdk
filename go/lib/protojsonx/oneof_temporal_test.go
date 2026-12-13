package protojsonx_test

import (
	"testing"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"

	"github.com/wandering-compiler/sdk/go/lib/protojsonx"
	timepb "github.com/wandering-compiler/sdk/go/pb/w17/time"
)

var temporalValueTypes = []string{"Date", "TimeOfDay", "PlainDateTime", "YearMonth", "MonthDay", "Period", "ZonedDateTime"}
var temporalRangeTypes = []string{"DateRange", "InstantRange", "PlainDateTimeRange", "Int32Range", "Int64Range", "DecimalRange"}

// temporalOneofDesc is a message with one oneof per w17.time type: the
// temporal arm beside a bool arm, so the temporal arm is the only string
// (or object) arm of its oneof.
func temporalOneofDesc(t *testing.T) protoreflect.MessageDescriptor {
	t.Helper()
	opt := descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum()
	var fields []*descriptorpb.FieldDescriptorProto
	var oneofs []*descriptorpb.OneofDescriptorProto
	for i, typ := range append(append([]string{}, temporalValueTypes...), temporalRangeTypes...) {
		idx := int32(i)
		oneofs = append(oneofs, &descriptorpb.OneofDescriptorProto{Name: proto.String("pick_" + typ)})
		fields = append(fields,
			&descriptorpb.FieldDescriptorProto{Name: proto.String("t_" + typ), Number: proto.Int32(2*idx + 1), Label: opt,
				Type: descriptorpb.FieldDescriptorProto_TYPE_MESSAGE.Enum(), TypeName: proto.String(".w17.time." + typ), OneofIndex: proto.Int32(idx)},
			&descriptorpb.FieldDescriptorProto{Name: proto.String("b_" + typ), Number: proto.Int32(2*idx + 2), Label: opt,
				Type: descriptorpb.FieldDescriptorProto_TYPE_BOOL.Enum(), OneofIndex: proto.Int32(idx)},
		)
	}
	fd, err := protodesc.NewFile(&descriptorpb.FileDescriptorProto{
		Name:        proto.String("protojsonx_oneof_temporal_test.proto"),
		Package:     proto.String("pjxtemporal"),
		Syntax:      proto.String("proto3"),
		Dependency:  []string{timepb.File_w17_time_time_proto.Path()},
		MessageType: []*descriptorpb.DescriptorProto{{Name: proto.String("M"), Field: fields, OneofDecl: oneofs}},
	}, protoregistry.GlobalFiles)
	if err != nil {
		t.Fatal(err)
	}
	return fd.Messages().ByName("M")
}

// A w17.time oneof arm is a WKT arm, as the generated codec (jcIsWKT) and
// the gateway schema treat it: a value type is a bare string arm, a range a
// bare object arm — neither carries a discriminator.
func TestTemporalOneofArmClassification(t *testing.T) {
	desc := temporalOneofDesc(t)
	for _, typ := range temporalValueTypes {
		fd := desc.Fields().ByName(protoreflect.Name("t_" + typ))
		if protojsonx.IsDiscriminatorArm(fd) || protojsonx.BareArmJSONKind(fd) != "string" {
			t.Errorf("%s arm: discriminator=%v kind=%q, want a bare string arm", typ, protojsonx.IsDiscriminatorArm(fd), protojsonx.BareArmJSONKind(fd))
		}
	}
	for _, typ := range temporalRangeTypes {
		fd := desc.Fields().ByName(protoreflect.Name("t_" + typ))
		if protojsonx.IsDiscriminatorArm(fd) || protojsonx.BareArmJSONKind(fd) != "" {
			t.Errorf("%s arm: discriminator=%v kind=%q, want a bare object arm", typ, protojsonx.IsDiscriminatorArm(fd), protojsonx.BareArmJSONKind(fd))
		}
	}
}

// A temporal oneof arm makes the round trip: the response collapses to the
// bare string (or range object), and that collapsed value, sent back, decodes
// to the same arm.
func TestTemporalOneofArmRoundTrip(t *testing.T) {
	desc := temporalOneofDesc(t)
	values := map[string]string{
		"Date":               `"2026-12-13"`,
		"TimeOfDay":          `"09:30:00"`,
		"PlainDateTime":      `"2026-12-13T10:00:00"`,
		"YearMonth":          `"2026-12"`,
		"MonthDay":           `"--12-24"`,
		"Period":             `"P1Y2M3W4D"`,
		"ZonedDateTime":      `"2026-12-13T10:00:00+01:00[Europe/Prague]"`,
		"DateRange":          `{"end":"2026-02-01","start":"2026-01-01"}`,
		"InstantRange":       `{"start":"2026-01-01T00:00:00Z"}`,
		"PlainDateTimeRange": `{"end":"2026-01-01T17:30:00","start":"2026-01-01T08:00:00"}`,
		"Int32Range":         `{"end":10,"start":1}`,
		"Int64Range":         `{"end":"9007199254740993"}`,
		"DecimalRange":       `{"end":"10.25","start":"0.5"}`,
	}
	for typ, v := range values {
		collapsed := `{"pick_` + typ + `":` + v + `}`
		expanded, err := protojsonx.ExpandOneofs([]byte(collapsed), desc, nil)
		if err != nil {
			t.Fatalf("%s: expand: %v", typ, err)
		}
		in, err := protojsonx.TemporalIn(expanded, desc)
		if err != nil {
			t.Fatalf("%s: temporal in: %v", typ, err)
		}
		msg := dynamicpb.NewMessage(desc)
		if err := (protojson.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(in, msg); err != nil {
			t.Fatalf("%s: decode %s: %v", typ, in, err)
		}
		if !msg.Has(desc.Fields().ByName(protoreflect.Name("t_" + typ))) {
			t.Errorf("%s: %s decoded to %v, not the temporal arm", typ, collapsed, msg)
			continue
		}
		raw, err := protojson.MarshalOptions{UseProtoNames: true, UseEnumNumbers: true}.Marshal(msg)
		if err != nil {
			t.Fatal(err)
		}
		out, err := protojsonx.TemporalOut(raw, desc)
		if err != nil {
			t.Fatal(err)
		}
		out, err = protojsonx.CollapseOneofs(out, desc, nil)
		if err != nil {
			t.Fatal(err)
		}
		if string(out) != collapsed {
			t.Errorf("%s: response %s, want %s", typ, out, collapsed)
		}
	}
}

// A bare object that is not {start, end}-shaped (e.g. a message arm sent
// without its discriminator) must not become an empty — unbounded — range.
func TestTemporalOneofRangeArmRefusesForeignObject(t *testing.T) {
	desc := temporalOneofDesc(t)
	for _, typ := range temporalRangeTypes {
		for _, v := range []string{`{"name":"x"}`, `{"start":"2026-01-01","name":"x"}`} {
			collapsed := `{"pick_` + typ + `":` + v + `}`
			expanded, err := protojsonx.ExpandOneofs([]byte(collapsed), desc, nil)
			if err != nil {
				t.Fatalf("%s: expand: %v", typ, err)
			}
			msg := dynamicpb.NewMessage(desc)
			_ = (protojson.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(expanded, msg)
			if msg.Has(desc.Fields().ByName(protoreflect.Name("t_" + typ))) {
				t.Errorf("%s: %s routed to the range arm", typ, collapsed)
			}
		}
	}
	// An empty object is still an unbounded range.
	expanded, err := protojsonx.ExpandOneofs([]byte(`{"pick_DateRange":{}}`), desc, nil)
	if err != nil {
		t.Fatal(err)
	}
	msg := dynamicpb.NewMessage(desc)
	if err := (protojson.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(expanded, msg); err != nil {
		t.Fatal(err)
	}
	if !msg.Has(desc.Fields().ByName("t_DateRange")) {
		t.Errorf("empty object: not routed to the range arm (%s)", expanded)
	}
}
