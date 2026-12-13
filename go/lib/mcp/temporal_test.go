package mcp

import (
	"context"
	"encoding/json"
	"reflect"
	"testing"

	"github.com/mark3labs/mcp-go/mcp"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/wandering-compiler/sdk/go/lib/restgw"
	timepb "github.com/wandering-compiler/sdk/go/pb/w17/time"
)

// temporalDesc is a tool request carrying every w17.time value type as a
// singular field, beside google.protobuf.Timestamp, a repeated and a map
// temporal field, a temporal inside a nested message (singular and
// repeated), a temporal oneof arm, and every range type.
func temporalDesc(t *testing.T) protoreflect.MessageDescriptor {
	t.Helper()
	opt := descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum()
	rep := descriptorpb.FieldDescriptorProto_LABEL_REPEATED.Enum()
	msgT := descriptorpb.FieldDescriptorProto_TYPE_MESSAGE.Enum()
	str := descriptorpb.FieldDescriptorProto_TYPE_STRING.Enum()
	n := int32(0)
	field := func(name, typ string, label *descriptorpb.FieldDescriptorProto_Label) *descriptorpb.FieldDescriptorProto {
		n++
		return &descriptorpb.FieldDescriptorProto{Name: proto.String(name), Number: proto.Int32(n), Label: label, Type: msgT, TypeName: proto.String(typ)}
	}
	var fields []*descriptorpb.FieldDescriptorProto
	for _, f := range []struct{ name, typ string }{
		{"date", ".w17.time.Date"},
		{"time_of_day", ".w17.time.TimeOfDay"},
		{"plain_date_time", ".w17.time.PlainDateTime"},
		{"year_month", ".w17.time.YearMonth"},
		{"month_day", ".w17.time.MonthDay"},
		{"period", ".w17.time.Period"},
		{"zoned", ".w17.time.ZonedDateTime"},
		{"at", ".google.protobuf.Timestamp"},
		{"date_range", ".w17.time.DateRange"},
		{"instant_range", ".w17.time.InstantRange"},
		{"plain_range", ".w17.time.PlainDateTimeRange"},
		{"int32_range", ".w17.time.Int32Range"},
		{"int64_range", ".w17.time.Int64Range"},
		{"decimal_range", ".w17.time.DecimalRange"},
		{"inner", ".mcptemporal.Inner"},
	} {
		fields = append(fields, field(f.name, f.typ, opt))
	}
	fields = append(fields,
		field("dates", ".w17.time.Date", rep),
		field("periods", ".w17.time.Period", rep),
		field("inners", ".mcptemporal.Inner", rep),
		field("by_name", ".mcptemporal.Request.ByNameEntry", rep),
	)
	// Two oneofs: a temporal value arm beside a number arm, a range arm
	// beside a string arm. The w17 dialect collapses each to one key, the
	// temporal arm bare (no discriminator), as the generated codec and
	// the gateway schema render it.
	arm := func(f *descriptorpb.FieldDescriptorProto, oneof int32) *descriptorpb.FieldDescriptorProto {
		f.OneofIndex = proto.Int32(oneof)
		return f
	}
	n++
	fields = append(fields,
		arm(field("due_on", ".w17.time.Date", opt), 0),
		arm(&descriptorpb.FieldDescriptorProto{Name: proto.String("due_in_days"), Number: proto.Int32(n + 1), Label: opt, Type: descriptorpb.FieldDescriptorProto_TYPE_INT32.Enum()}, 0),
	)
	n++
	fields = append(fields,
		arm(field("span_dates", ".w17.time.DateRange", opt), 1),
		arm(&descriptorpb.FieldDescriptorProto{Name: proto.String("span_label"), Number: proto.Int32(n + 1), Label: opt, Type: str}, 1),
	)
	file := &descriptorpb.FileDescriptorProto{
		Name:       proto.String("mcp_temporal_test.proto"),
		Package:    proto.String("mcptemporal"),
		Syntax:     proto.String("proto3"),
		Dependency: []string{timepb.File_w17_time_time_proto.Path(), timestamppb.File_google_protobuf_timestamp_proto.Path()},
		MessageType: []*descriptorpb.DescriptorProto{
			{Name: proto.String("Request"), Field: fields,
				OneofDecl: []*descriptorpb.OneofDescriptorProto{{Name: proto.String("due")}, {Name: proto.String("span")}},
				NestedType: []*descriptorpb.DescriptorProto{{
					Name:    proto.String("ByNameEntry"),
					Options: &descriptorpb.MessageOptions{MapEntry: proto.Bool(true)},
					Field: []*descriptorpb.FieldDescriptorProto{
						{Name: proto.String("key"), Number: proto.Int32(1), Label: opt, Type: str},
						{Name: proto.String("value"), Number: proto.Int32(2), Label: opt, Type: msgT, TypeName: proto.String(".w17.time.YearMonth")},
					},
				}}},
			{Name: proto.String("Inner"), Field: []*descriptorpb.FieldDescriptorProto{
				{Name: proto.String("starts"), Number: proto.Int32(1), Label: opt, Type: msgT, TypeName: proto.String(".w17.time.PlainDateTime")},
				{Name: proto.String("slots"), Number: proto.Int32(2), Label: rep, Type: msgT, TypeName: proto.String(".w17.time.TimeOfDay")},
				{Name: proto.String("window"), Number: proto.Int32(3), Label: opt, Type: msgT, TypeName: proto.String(".w17.time.DateRange")},
			}},
		},
	}
	fd, err := protodesc.NewFile(file, protoregistry.GlobalFiles)
	if err != nil {
		t.Fatal(err)
	}
	return fd.Messages().ByName("Request")
}

// temporalArgs is the request in the w17 JSON dialect: every temporal value
// as the string the tool's input schema advertises, each in its canonical
// spelling so the result can be compared with it.
const temporalArgs = `{
	"date": "2026-12-13",
	"time_of_day": "09:30:00.25",
	"plain_date_time": "2026-12-13T10:00:00",
	"year_month": "2026-12",
	"month_day": "--12-24",
	"period": "P1Y2M3W4D",
	"zoned": "2026-12-13T10:00:00+01:00[Europe/Prague]",
	"at": "2026-12-13T09:00:00Z",
	"date_range": {"start": "2026-01-01", "end": "2026-02-01"},
	"instant_range": {"start": "2026-01-01T00:00:00Z"},
	"plain_range": {"start": "2026-01-01T08:00:00", "end": "2026-01-01T17:30:00"},
	"int32_range": {"start": 1, "end": 10},
	"int64_range": {"end": "9007199254740993"},
	"decimal_range": {"start": "0.5", "end": "10.25"},
	"inner": {"starts": "2027-03-01T12:00:00", "slots": ["08:00:00", "00:00:00"], "window": {"end": "2027-04-01"}},
	"dates": ["2026-12-24", "2026-12-31"],
	"periods": ["-P1M", "P0D"],
	"inners": [{"starts": "2027-01-01T00:00:00"}, {"slots": ["23:59:59.999999999"]}],
	"by_name": {"q4": "2026-10"},
	"due": "2027-01-15",
	"span": {"start": "2027-01-01", "end": "2027-02-01"}
}`

// mcpEcho calls the tool through CallUnary with args and returns the decoded
// request the handler saw and the result text it answered with (the handler
// echoes the request).
func mcpEcho(t *testing.T, desc protoreflect.MessageDescriptor, args any) (proto.Message, string) {
	t.Helper()
	s := NewServer("t", "1", nil)
	req := mcp.CallToolRequest{}
	req.Params.Name = "book"
	req.Params.Arguments = args
	var seen proto.Message
	res, err := s.CallUnary(context.Background(), req, dynamicpb.NewMessage(desc),
		func(_ context.Context, m proto.Message) (proto.Message, error) {
			seen = m
			return m, nil
		})
	if err != nil || res == nil || res.IsError || len(res.Content) == 0 {
		t.Fatalf("CallUnary = %+v, %v", res, err)
	}
	text, ok := res.Content[0].(mcp.TextContent)
	if !ok {
		t.Fatalf("result content = %T, want text", res.Content[0])
	}
	return seen, text.Text
}

func jsonValue(t *testing.T, s string) any {
	t.Helper()
	var v any
	if err := json.Unmarshal([]byte(s), &v); err != nil {
		t.Fatalf("not JSON: %v: %s", err, s)
	}
	return v
}

// The w17.time values arrive as strings through MCP exactly as through REST:
// the same proto is decoded, every field set, and the result renders them
// back as the same strings REST answers with.
func TestCallUnary_TemporalStringsMatchREST(t *testing.T) {
	desc := temporalDesc(t)

	rest := dynamicpb.NewMessage(desc)
	if err := restgw.UnmarshalProto([]byte(temporalArgs), rest); err != nil {
		t.Fatalf("REST decode: %v", err)
	}
	restOut, err := restgw.MarshalProto(rest)
	if err != nil {
		t.Fatalf("REST encode: %v", err)
	}

	for name, args := range map[string]any{
		// As the transport hands them over (exactArgumentHooks).
		"raw arguments": json.RawMessage(temporalArgs),
		// As mcp-go decodes them without the hooks.
		"decoded arguments": jsonValue(t, temporalArgs),
	} {
		t.Run(name, func(t *testing.T) {
			got, text := mcpEcho(t, desc, args)
			if !proto.Equal(got, rest) {
				t.Fatalf("MCP decoded\n  %v\nREST decoded\n  %v", got, rest)
			}
			fields := desc.Fields()
			for i := 0; i < fields.Len(); i++ {
				fd := fields.Get(i)
				if fd.Name() == "due_in_days" || fd.Name() == "span_label" {
					continue
				}
				if !got.ProtoReflect().Has(fd) {
					t.Errorf("%s was not decoded", fd.Name())
				}
			}
			if !reflect.DeepEqual(jsonValue(t, text), jsonValue(t, string(restOut))) {
				t.Errorf("MCP result\n  %s\nREST response\n  %s", text, restOut)
			}
			// Strings out, as they came in.
			if !reflect.DeepEqual(jsonValue(t, text), jsonValue(t, temporalArgs)) {
				t.Errorf("MCP result does not render the values as their strings:\n  %s", text)
			}
		})
	}
}

// Spot checks of the decoded values, so the parity above is not two
// surfaces agreeing on the wrong proto.
func TestCallUnary_TemporalDecodedValues(t *testing.T) {
	desc := temporalDesc(t)
	got, _ := mcpEcho(t, desc, json.RawMessage(temporalArgs))
	m := got.ProtoReflect()
	get := func(name string) proto.Message {
		return m.Get(desc.Fields().ByName(protoreflect.Name(name))).Message().Interface()
	}
	unwrap := func(pm proto.Message, into proto.Message) proto.Message {
		b, err := proto.Marshal(pm)
		if err != nil {
			t.Fatal(err)
		}
		if err := proto.Unmarshal(b, into); err != nil {
			t.Fatal(err)
		}
		return into
	}
	for _, c := range []struct {
		field string
		want  proto.Message
	}{
		{"date", &timepb.Date{Year: 2026, Month: 12, Day: 13}},
		{"time_of_day", &timepb.TimeOfDay{Hours: 9, Minutes: 30, Nanos: 250000000}},
		{"plain_date_time", &timepb.PlainDateTime{Year: 2026, Month: 12, Day: 13, Hours: 10}},
		{"year_month", &timepb.YearMonth{Year: 2026, Month: 12}},
		{"month_day", &timepb.MonthDay{Month: 12, Day: 24}},
		{"period", &timepb.Period{Years: 1, Months: 2, Weeks: 3, Days: 4}},
		{"zoned", &timepb.ZonedDateTime{Instant: &timestamppb.Timestamp{Seconds: 1797152400}, TimeZone: "Europe/Prague"}},
		{"date_range", &timepb.DateRange{Start: &timepb.Date{Year: 2026, Month: 1, Day: 1}, End: &timepb.Date{Year: 2026, Month: 2, Day: 1}}},
		{"int64_range", &timepb.Int64Range{End: proto.Int64(9007199254740993)}},
	} {
		have := unwrap(get(c.field), c.want.ProtoReflect().New().Interface())
		if !proto.Equal(have, c.want) {
			t.Errorf("%s = %v, want %v", c.field, have, c.want)
		}
	}
	inners := m.Get(desc.Fields().ByName("inners")).List()
	slot := unwrap(inners.Get(1).Message().Interface(), dynamicpb.NewMessage(desc.ParentFile().Messages().ByName("Inner")))
	slots := slot.ProtoReflect().Get(slot.ProtoReflect().Descriptor().Fields().ByName("slots")).List()
	if slots.Len() != 1 || !proto.Equal(unwrap(slots.Get(0).Message().Interface(), &timepb.TimeOfDay{}), &timepb.TimeOfDay{Hours: 23, Minutes: 59, Seconds: 59, Nanos: 999999999}) {
		t.Errorf("inners[1].slots = %v", slots)
	}
}

// A string that is not a valid value is refused as INVALID_ARGUMENT before
// the handler runs, as REST answers 400 — wherever the field sits.
func TestCallUnary_TemporalBadStringRefused(t *testing.T) {
	desc := temporalDesc(t)
	for _, args := range []string{
		`{"date": "2026-02-30"}`,
		`{"period": "PT1H"}`,
		`{"zoned": "2026-12-13T10:00:00+05:00[Europe/Prague]"}`,
		`{"dates": ["2026-12-24", "24.12.2026"]}`,
		`{"inner": {"slots": ["25:00"]}}`,
		`{"date_range": {"start": "2026-13-01"}}`,
		`{"date_range": "2026-01-01/2026-02-01"}`,
		`{"due": "tomorrow"}`,
		`{"span": {"start": "2027-02-30"}}`,
	} {
		if err := restgw.UnmarshalProto([]byte(args), dynamicpb.NewMessage(desc)); err == nil {
			t.Fatalf("REST accepted %s", args)
		}
		s := NewServer("t", "1", nil)
		req := mcp.CallToolRequest{}
		req.Params.Name = "book"
		req.Params.Arguments = json.RawMessage(args)
		invoked := false
		_, err := s.CallUnary(context.Background(), req, dynamicpb.NewMessage(desc),
			func(_ context.Context, m proto.Message) (proto.Message, error) {
				invoked = true
				return m, nil
			})
		if status.Code(err) != codes.InvalidArgument || invoked {
			t.Errorf("%s: err = %v, invoked = %v; want INVALID_ARGUMENT before the handler", args, err, invoked)
		}
	}
}

// A client that sends protojson's object form (the message's fields) is
// still read, as on REST.
func TestCallUnary_TemporalObjectFormStillAccepted(t *testing.T) {
	desc := temporalDesc(t)
	got, text := mcpEcho(t, desc, json.RawMessage(`{"date": {"year": 2026, "month": 12, "day": 13}}`))
	want := dynamicpb.NewMessage(desc)
	if err := restgw.UnmarshalProto([]byte(`{"date": "2026-12-13"}`), want); err != nil {
		t.Fatal(err)
	}
	if !proto.Equal(got, want) {
		t.Fatalf("decoded %v, want %v", got, want)
	}
	if text != `{"date":"2026-12-13"}` {
		t.Errorf("result %s", text)
	}
}
