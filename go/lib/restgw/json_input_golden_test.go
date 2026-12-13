package restgw

// The JSON request-body input forms the REST gateway accepts, pinned.
//
// The gateway decodes a request body in several passes (DecodeRequest →
// UnmarshalProto: the collapsed-oneof expansion, the rest_alias restore,
// quoted enum numbers, the w17.time strings, then protojson with
// DiscardUnknown). What that chain happens to accept is the contract
// external clients rely on, written down nowhere else. A single-pass
// decoder (0.4) must accept exactly this set, so every accepted form and
// every refusal is recorded in testdata/json_input_golden.txt, and the
// test fails when one changes.
//
// After a deliberate change of what is accepted, rewrite the golden:
//
//	go test ./lib/restgw/ -run TestJSONInputGolden -update-json-input
//
// and review the diff: every changed line is a change external clients see.

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"
	_ "google.golang.org/protobuf/types/known/durationpb"
	_ "google.golang.org/protobuf/types/known/structpb"
	_ "google.golang.org/protobuf/types/known/timestamppb"
	_ "google.golang.org/protobuf/types/known/wrapperspb"

	w17pb "github.com/wandering-compiler/sdk/go/pb/w17"
	_ "github.com/wandering-compiler/sdk/go/pb/w17/time"
)

var updateJSONInput = flag.Bool("update-json-input", false, "rewrite testdata/json_input_golden.txt from the current decoder")

const jsonInputGoldenPath = "testdata/json_input_golden.txt"

var (
	jsonInputFileOnce sync.Once
	jsonInputFile     protoreflect.FileDescriptor
	errJSONInputFile  error
)

// jsonInputReq builds the test file. Its jsoningolden.Req carries one field
// of every shape a request body can carry — scalars of each JSON kind, an enum, a repeated, a map, a
// nested message, the well-known types, the w17.time values, a rest_alias
// and a genuine oneof with bare and discriminated arms.
func jsonInputReq(t testing.TB) protoreflect.FileDescriptor {
	t.Helper()
	jsonInputFileOnce.Do(func() {
		opt := descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum()
		rep := descriptorpb.FieldDescriptorProto_LABEL_REPEATED.Enum()
		ty := func(t descriptorpb.FieldDescriptorProto_Type) *descriptorpb.FieldDescriptorProto_Type {
			return t.Enum()
		}
		f := func(name string, num int32, typ descriptorpb.FieldDescriptorProto_Type, typeName string) *descriptorpb.FieldDescriptorProto {
			fd := &descriptorpb.FieldDescriptorProto{Name: proto.String(name), Number: proto.Int32(num), Type: ty(typ), Label: opt}
			if typeName != "" {
				fd.TypeName = proto.String(typeName)
			}
			return fd
		}
		repeated := func(fd *descriptorpb.FieldDescriptorProto) *descriptorpb.FieldDescriptorProto {
			fd.Label = rep
			return fd
		}
		inOneof := func(fd *descriptorpb.FieldDescriptorProto) *descriptorpb.FieldDescriptorProto {
			fd.OneofIndex = proto.Int32(0)
			return fd
		}
		inOneof2 := func(fd *descriptorpb.FieldDescriptorProto) *descriptorpb.FieldDescriptorProto {
			fd.OneofIndex = proto.Int32(1)
			return fd
		}
		aliased := f("aliased_field", 20, descriptorpb.FieldDescriptorProto_TYPE_STRING, "")
		aliased.Options = &descriptorpb.FieldOptions{}
		proto.SetExtension(aliased.Options, w17pb.E_Field, &w17pb.Field{RestAlias: "displayLabel"})
		const (
			str = descriptorpb.FieldDescriptorProto_TYPE_STRING
			msg = descriptorpb.FieldDescriptorProto_TYPE_MESSAGE
		)
		file := &descriptorpb.FileDescriptorProto{
			Name:    proto.String("jsoningolden/req.proto"),
			Package: proto.String("jsoningolden"),
			Syntax:  proto.String("proto3"),
			Dependency: []string{
				"w17/field.proto", "w17/time/time.proto",
				"google/protobuf/timestamp.proto", "google/protobuf/duration.proto",
				"google/protobuf/wrappers.proto", "google/protobuf/struct.proto",
			},
			EnumType: []*descriptorpb.EnumDescriptorProto{{
				Name: proto.String("Kind"),
				Value: []*descriptorpb.EnumValueDescriptorProto{
					{Name: proto.String("KIND_UNSPECIFIED"), Number: proto.Int32(0)},
					{Name: proto.String("KIND_ALPHA"), Number: proto.Int32(1)},
					{Name: proto.String("KIND_BETA"), Number: proto.Int32(2)},
				},
			}},
			MessageType: []*descriptorpb.DescriptorProto{
				// Plain has no rest_alias, oneof, enum or w17.time anywhere
				// below it, so UnmarshalProto hands its body to protojson
				// untouched — the path most messages take, pinned apart
				// because the rewrite passes re-encode the body (and so
				// drop duplicate keys) only for messages that need them.
				{Name: proto.String("Plain"), Field: []*descriptorpb.FieldDescriptorProto{
					f("user_name", 1, str, ""),
					f("count", 2, descriptorpb.FieldDescriptorProto_TYPE_INT32, ""),
					f("big", 3, descriptorpb.FieldDescriptorProto_TYPE_INT64, ""),
				}},
				{Name: proto.String("Child"), Field: []*descriptorpb.FieldDescriptorProto{
					f("child_note", 1, str, ""),
					f("child_n", 2, descriptorpb.FieldDescriptorProto_TYPE_INT32, ""),
				}},
				{
					Name: proto.String("Req"),
					Field: []*descriptorpb.FieldDescriptorProto{
						f("user_name", 1, str, ""),
						f("count", 2, descriptorpb.FieldDescriptorProto_TYPE_INT32, ""),
						f("big", 3, descriptorpb.FieldDescriptorProto_TYPE_INT64, ""),
						f("ubig", 4, descriptorpb.FieldDescriptorProto_TYPE_UINT64, ""),
						f("flag", 5, descriptorpb.FieldDescriptorProto_TYPE_BOOL, ""),
						f("data", 6, descriptorpb.FieldDescriptorProto_TYPE_BYTES, ""),
						f("kind", 7, descriptorpb.FieldDescriptorProto_TYPE_ENUM, ".jsoningolden.Kind"),
						repeated(f("tags", 8, str, "")),
						repeated(f("attrs", 9, msg, ".jsoningolden.Req.AttrsEntry")),
						f("child", 10, msg, ".jsoningolden.Child"),
						f("at", 11, msg, ".google.protobuf.Timestamp"),
						f("dur", 12, msg, ".google.protobuf.Duration"),
						f("maybe", 13, msg, ".google.protobuf.Int32Value"),
						f("meta", 14, msg, ".google.protobuf.Struct"),
						f("day", 15, msg, ".w17.time.Date"),
						f("tod", 16, msg, ".w17.time.TimeOfDay"),
						f("pdt", 17, msg, ".w17.time.PlainDateTime"),
						f("zdt", 18, msg, ".w17.time.ZonedDateTime"),
						f("span", 19, msg, ".w17.time.DateRange"),
						aliased,
						inOneof(f("text", 21, str, "")),
						inOneof(f("num", 22, descriptorpb.FieldDescriptorProto_TYPE_INT32, "")),
						inOneof(f("arm", 23, msg, ".jsoningolden.Child")),
						inOneof(f("yes", 24, descriptorpb.FieldDescriptorProto_TYPE_BOOL, "")),
						repeated(f("kinds", 25, descriptorpb.FieldDescriptorProto_TYPE_ENUM, ".jsoningolden.Kind")),
						repeated(f("children", 26, msg, ".jsoningolden.Child")),
						f("ratio", 27, descriptorpb.FieldDescriptorProto_TYPE_DOUBLE, ""),
						repeated(f("child_by_key", 28, msg, ".jsoningolden.Req.ChildByKeyEntry")),
						inOneof2(f("long_text", 29, str, "")),
						inOneof2(f("child_arm", 30, msg, ".jsoningolden.Child")),
					},
					OneofDecl: []*descriptorpb.OneofDescriptorProto{{Name: proto.String("choice")}, {Name: proto.String("pick_one")}},
					NestedType: []*descriptorpb.DescriptorProto{{
						Name:    proto.String("AttrsEntry"),
						Options: &descriptorpb.MessageOptions{MapEntry: proto.Bool(true)},
						Field: []*descriptorpb.FieldDescriptorProto{
							f("key", 1, str, ""),
							f("value", 2, str, ""),
						},
					}, {
						Name:    proto.String("ChildByKeyEntry"),
						Options: &descriptorpb.MessageOptions{MapEntry: proto.Bool(true)},
						Field: []*descriptorpb.FieldDescriptorProto{
							f("key", 1, str, ""),
							f("value", 2, msg, ".jsoningolden.Child"),
						},
					}},
				},
			},
		}
		jsonInputFile, errJSONInputFile = protodesc.NewFile(file, protoregistry.GlobalFiles)
	})
	if errJSONInputFile != nil {
		t.Fatalf("descriptor: %v", errJSONInputFile)
	}
	return jsonInputFile
}

// jsonInputCase is one request body. contentType defaults to JSON; msg
// names the message decoded into, Req by default.
type jsonInputCase struct {
	name, body, contentType, msg string
}

// jsonInputCases: the forms a client can send. Grouped by what they probe;
// the golden records the decoder's answer for each.
var jsonInputCases = []jsonInputCase{
	// Body shape.
	{name: "body/empty", body: ``},
	{name: "body/whitespace", body: "  \n"},
	{name: "body/null", body: `null`},
	{name: "body/empty-object", body: `{}`},
	{name: "body/array", body: `[]`},
	{name: "body/string", body: `"x"`},
	{name: "body/number", body: `1`},
	{name: "body/malformed", body: `{"user_name":`},
	{name: "body/trailing-data", body: `{"user_name":"a"} {"user_name":"b"}`},
	{name: "body/trailing-garbage", body: `{"user_name":"a"}x`},

	// Field names.
	{name: "name/proto-snake", body: `{"user_name":"ann"}`},
	{name: "name/lower-camel", body: `{"userName":"ann"}`},
	{name: "name/upper-camel", body: `{"UserName":"ann"}`},
	{name: "name/case-variant", body: `{"USER_NAME":"ann"}`},
	{name: "name/snake-and-camel-same-field", body: `{"user_name":"a","userName":"b"}`},
	{name: "name/duplicate-key", body: `{"user_name":"a","user_name":"b"}`},
	{name: "name/nested-lower-camel", body: `{"child":{"childNote":"n","childN":3}}`},
	{name: "name/rest-alias", body: `{"displayLabel":"L"}`},
	{name: "name/rest-alias-proto-name", body: `{"aliased_field":"L"}`},
	{name: "name/rest-alias-camel", body: `{"aliasedField":"L"}`},
	{name: "name/rest-alias-and-proto-name", body: `{"displayLabel":"a","aliased_field":"b"}`},

	// Unknown fields.
	{name: "unknown/top-level", body: `{"nope":1,"user_name":"a"}`},
	{name: "unknown/nested", body: `{"child":{"nope":true,"child_note":"n"}}`},
	{name: "unknown/object-value", body: `{"nope":{"deep":[1,2]}}`},
	{name: "unknown/typo", body: `{"user_nam":"a"}`},
	{name: "unknown/upper-camel", body: `{"CheckInDay":"x"}`},
	{name: "unknown/upper-case", body: `{"COUNT":1}`},
	{name: "unknown/in-list-element", body: `{"children":[{"child_note":"a"},{"chlid_note":"b"}]}`},
	{name: "unknown/in-map-value", body: `{"child_by_key":{"k":{"nope":1}}}`},
	{name: "unknown/in-oneof-arm", body: `{"pick_one":{"w17_discriminator":"child_arm","nope":1}}`},
	{name: "unknown/discriminator-outside-an-arm", body: `{"child":{"w17_discriminator":"child","child_note":"n"}}`},
	{name: "unknown/struct-contents-are-data", body: `{"meta":{"anything":{"Goes":[1]}}}`},
	{name: "unknown/map-keys-are-data", body: `{"attrs":{"Nope":"v"}}`},
	{name: "duplicate/nested", body: `{"child":{"child_n":1,"child_n":2}}`},
	{name: "duplicate/map-key", body: `{"attrs":{"k":"a","k":"b"}}`},
	{name: "duplicate/struct-key", body: `{"meta":{"a":1,"a":2}}`},
	{name: "duplicate/oneof-key", body: `{"choice":"a","choice":"b"}`},
	{name: "duplicate/collapsed-and-flat-same-arm", body: `{"choice":"hi","text":"ho"}`},
	{name: "duplicate/discriminator", body: `{"choice":{"w17_discriminator":"arm","w17_discriminator":"arm"}}`},

	// null.
	{name: "null/scalar", body: `{"user_name":null,"count":null}`},
	{name: "null/message", body: `{"child":null}`},
	{name: "null/repeated", body: `{"tags":null}`},
	{name: "null/map", body: `{"attrs":null}`},
	{name: "null/enum", body: `{"kind":null}`},
	{name: "null/wrapper", body: `{"maybe":null}`},
	{name: "null/struct", body: `{"meta":null}`},
	{name: "null/temporal", body: `{"day":null}`},
	{name: "null/repeated-element", body: `{"tags":["a",null]}`},

	// Integers.
	{name: "int32/number", body: `{"count":7}`},
	{name: "int32/string", body: `{"count":"7"}`},
	{name: "int32/float-integral", body: `{"count":7.0}`},
	{name: "int32/exponent", body: `{"count":7e2}`},
	{name: "int32/fraction", body: `{"count":7.5}`},
	{name: "int32/overflow", body: `{"count":2147483648}`},
	{name: "int64/string", body: `{"big":"9007199254740993"}`},
	{name: "int64/number", body: `{"big":9007199254740993}`},
	{name: "int64/negative-string", body: `{"big":"-5"}`},
	{name: "uint64/string", body: `{"ubig":"18446744073709551615"}`},
	{name: "uint64/number", body: `{"ubig":18446744073709551615}`},
	{name: "uint64/negative", body: `{"ubig":"-1"}`},

	// Floats.
	{name: "double/number", body: `{"ratio":0.5}`},
	{name: "double/string", body: `{"ratio":"0.5"}`},
	{name: "double/nan", body: `{"ratio":"NaN"}`},
	{name: "double/infinity", body: `{"ratio":"-Infinity"}`},

	// Booleans.
	{name: "bool/true", body: `{"flag":true}`},
	{name: "bool/string", body: `{"flag":"true"}`},
	{name: "bool/number", body: `{"flag":1}`},

	// Bytes.
	{name: "bytes/base64-std", body: `{"data":"aGk/Pw=="}`},
	{name: "bytes/base64-std-unpadded", body: `{"data":"aGk/Pw"}`},
	{name: "bytes/base64-url", body: `{"data":"aGk_Pw=="}`},
	{name: "bytes/not-base64", body: `{"data":"!!"}`},

	// Strings.
	{name: "string/number", body: `{"user_name":5}`},
	{name: "string/unicode-escape", body: `{"user_name":"\u00e9"}`},

	// Enums.
	{name: "enum/number", body: `{"kind":1}`},
	{name: "enum/number-string", body: `{"kind":"2"}`},
	{name: "enum/full-name", body: `{"kind":"KIND_BETA"}`},
	{name: "enum/short-name", body: `{"kind":"BETA"}`},
	{name: "enum/lower-case-name", body: `{"kind":"kind_beta"}`},
	{name: "enum/unknown-name", body: `{"kind":"KIND_GAMMA"}`},
	{name: "enum/unknown-number", body: `{"kind":9}`},
	{name: "enum/unknown-number-string", body: `{"kind":"9"}`},
	{name: "enum/repeated-mixed", body: `{"kinds":[1,"KIND_BETA","2","KIND_GAMMA"]}`},
	{name: "enum/empty-string", body: `{"kind":""}`},
	{name: "enum/number-string-out-of-range", body: `{"kind":"99999999999"}`},
	{name: "enum/repeated-all-known", body: `{"kinds":[1,"KIND_BETA","2"]}`},
	{name: "enum/form-short-name", body: `kind=ALPHA`, contentType: "application/x-www-form-urlencoded"},

	// Repeated and maps.
	{name: "repeated/list", body: `{"tags":["a","b"]}`},
	{name: "repeated/single-value", body: `{"tags":"a"}`},
	{name: "repeated/messages", body: `{"children":[{"child_note":"a"},{"child_note":"b"}]}`},
	{name: "map/object", body: `{"attrs":{"k":"v","x":"y"}}`},
	{name: "map/non-string-value", body: `{"attrs":{"k":1}}`},
	{name: "map/list", body: `{"attrs":[{"key":"k","value":"v"}]}`},

	// Well-known types.
	{name: "timestamp/utc-z", body: `{"at":"2026-12-13T10:00:00Z"}`},
	{name: "timestamp/offset", body: `{"at":"2026-12-13T10:00:00+01:00"}`},
	{name: "timestamp/fraction", body: `{"at":"2026-12-13T10:00:00.123456789Z"}`},
	{name: "timestamp/lower-t-z", body: `{"at":"2026-12-13t10:00:00z"}`},
	{name: "timestamp/no-zone", body: `{"at":"2026-12-13T10:00:00"}`},
	{name: "timestamp/date-only", body: `{"at":"2026-12-13"}`},
	{name: "timestamp/epoch-number", body: `{"at":1765620000}`},
	{name: "timestamp/object", body: `{"at":{"seconds":"1765620000"}}`},
	{name: "duration/seconds", body: `{"dur":"1.5s"}`},
	{name: "duration/go-form", body: `{"dur":"1m30s"}`},
	{name: "duration/number", body: `{"dur":90}`},
	{name: "wrapper/number", body: `{"maybe":5}`},
	{name: "wrapper/string", body: `{"maybe":"5"}`},
	{name: "wrapper/object", body: `{"maybe":{"value":5}}`},
	{name: "struct/object", body: `{"meta":{"a":1,"b":[true,null],"c":{"d":"e"}}}`},
	{name: "struct/non-object", body: `{"meta":[1]}`},

	// w17.time values.
	{name: "date/string", body: `{"day":"2026-12-13"}`},
	{name: "date/invalid", body: `{"day":"2026-02-30"}`},
	{name: "date/datetime-string", body: `{"day":"2026-12-13T10:00:00Z"}`},
	{name: "date/object-proto-names", body: `{"day":{"year":2026,"month":12,"day":13}}`},
	{name: "date/number", body: `{"day":20261213}`},
	{name: "time-of-day/hh-mm-ss", body: `{"tod":"10:30:00"}`},
	{name: "time-of-day/hh-mm", body: `{"tod":"10:30"}`},
	{name: "time-of-day/fraction", body: `{"tod":"10:30:00.250"}`},
	{name: "plain-datetime/string", body: `{"pdt":"2026-12-13T10:30:00"}`},
	{name: "plain-datetime/with-offset", body: `{"pdt":"2026-12-13T10:30:00Z"}`},
	{name: "zoned/offset-and-zone", body: `{"zdt":"2026-12-13T10:00:00+01:00[Europe/Prague]"}`},
	{name: "zoned/zone-only", body: `{"zdt":"2026-12-13T10:00:00[Europe/Prague]"}`},
	{name: "zoned/offset-only", body: `{"zdt":"2026-12-13T10:00:00+01:00"}`},
	{name: "date-range/strings", body: `{"span":{"start":"2026-01-01","end":"2026-02-01"}}`},
	{name: "date-range/open-end", body: `{"span":{"start":"2026-01-01"}}`},
	{name: "date-range/string", body: `{"span":"2026-01-01/2026-02-01"}`},
	{name: "temporal/lower-camel-key", body: `{"child":{},"day":"2026-12-13","span":{"start":"2026-01-01"}}`},

	// Oneof: the collapsed (w17) form and protojson's flat form.
	{name: "oneof/flat-scalar", body: `{"text":"hi"}`},
	{name: "oneof/flat-message", body: `{"arm":{"child_note":"n"}}`},
	{name: "oneof/flat-two-arms", body: `{"text":"hi","num":3}`},
	{name: "oneof/collapsed-string", body: `{"choice":"hi"}`},
	{name: "oneof/collapsed-number", body: `{"choice":3}`},
	{name: "oneof/collapsed-bool", body: `{"choice":true}`},
	{name: "oneof/collapsed-message", body: `{"choice":{"w17_discriminator":"arm","child_note":"n"}}`},
	{name: "oneof/collapsed-message-no-discriminator", body: `{"choice":{"child_note":"n"}}`},
	{name: "oneof/collapsed-unknown-discriminator", body: `{"choice":{"w17_discriminator":"nope","child_note":"n"}}`},
	{name: "oneof/collapsed-and-flat", body: `{"choice":"hi","num":3}`},
	{name: "oneof/collapsed-null", body: `{"choice":null}`},
	{name: "oneof/collapsed-empty-object", body: `{"choice":{}}`},
	{name: "oneof/collapsed-list", body: `{"choice":[1]}`},
	{name: "oneof/collapsed-discriminator-not-string", body: `{"choice":{"w17_discriminator":1}}`},
	{name: "oneof/collapsed-discriminator-scalar-arm", body: `{"choice":{"w17_discriminator":"text"}}`},
	{name: "oneof/collapsed-no-number-arm", body: `{"pick_one":3}`},

	// lowerCamel at every depth (proto names only since 0.3).
	{name: "camel/repeated-message-element", body: `{"children":[{"child_note":"a"},{"childNote":"b"}]}`},
	{name: "camel/map-value-message", body: `{"child_by_key":{"k":{"childN":1}}}`},
	{name: "camel/map-value-message-snake", body: `{"child_by_key":{"k":{"child_n":1}}}`},
	{name: "camel/map-key-is-data", body: `{"attrs":{"camelKey":"v"},"child_by_key":{"camelKey":{"child_n":1}}}`},
	{name: "camel/oneof-flat-member", body: `{"longText":"x"}`},
	{name: "camel/oneof-flat-member-snake", body: `{"long_text":"x"}`},
	{name: "camel/oneof-collapsed-key", body: `{"pickOne":"x"}`},
	{name: "camel/oneof-collapsed-key-snake", body: `{"pick_one":"x"}`},
	{name: "camel/oneof-collapsed-arm-field", body: `{"pick_one":{"w17_discriminator":"child_arm","childNote":"n"}}`},
	{name: "camel/oneof-collapsed-arm-snake", body: `{"pick_one":{"w17_discriminator":"child_arm","child_note":"n"}}`},
	{name: "camel/oneof-discriminator-camel", body: `{"pick_one":{"w17_discriminator":"childArm","child_note":"n"}}`},
	{name: "camel/temporal-object-field", body: `{"zdt":{"instant":"2026-12-13T09:00:00Z","timeZone":"Europe/Prague"}}`},
	{name: "camel/struct-keys-are-data", body: `{"meta":{"camelKey":1}}`},
	{name: "camel/unknown-and-camel", body: `{"nopeField":1,"userName":"a"}`},
	{name: "camel/unknown-camel-shaped", body: `{"nopeField":1}`},

	// A message with nothing to rewrite goes straight to protojson.
	{name: "plain/proto-snake", body: `{"user_name":"ann"}`, msg: "Plain"},
	{name: "plain/lower-camel", body: `{"userName":"ann"}`, msg: "Plain"},
	{name: "plain/snake-and-camel-same-field", body: `{"user_name":"a","userName":"b"}`, msg: "Plain"},
	{name: "plain/duplicate-key", body: `{"user_name":"a","user_name":"b"}`, msg: "Plain"},
	{name: "plain/unknown-field", body: `{"nope":1,"count":"7"}`, msg: "Plain"},
	{name: "plain/unknown-upper-case", body: `{"USER_NAME":"a"}`, msg: "Plain"},
	{name: "plain/int64-number", body: `{"big":9007199254740993}`, msg: "Plain"},
	{name: "plain/trailing-data", body: `{"count":1} {}`, msg: "Plain"},

	// HTML form bodies take the same JSON path.
	{name: "form/fields", body: `user_name=ann&count=7&kind=KIND_ALPHA&tags=a&tags=b`, contentType: "application/x-www-form-urlencoded"},
	{name: "form/bool", body: `flag=true`, contentType: "application/x-www-form-urlencoded"},
	{name: "form/lower-camel", body: `userName=ann`, contentType: "application/x-www-form-urlencoded"},
	{name: "form/unknown", body: `user_name=ann&nope=1`, contentType: "application/x-www-form-urlencoded"},
	{name: "form/provider-extra-fields", body: `user_name=ann&id_token=x.y.z&user=%7B%7D`, contentType: "application/x-www-form-urlencoded"},
	{name: "form/upper-case-unknown", body: `USER_NAME=ann`, contentType: "application/x-www-form-urlencoded"},
}

// decodeJSONInput runs body through DecodeRequest as a generated handler
// does and renders the outcome: "ok <canonical proto-name JSON>" or
// "refused <error>".
func decodeJSONInput(t *testing.T, fd protoreflect.FileDescriptor, c jsonInputCase) string {
	t.Helper()
	name := c.msg
	if name == "" {
		name = "Req"
	}
	desc := fd.Messages().ByName(protoreflect.Name(name))
	ct := c.contentType
	if ct == "" {
		ct = "application/json"
	}
	r := httptest.NewRequest("POST", "/x", strings.NewReader(c.body))
	r.Header.Set("Content-Type", ct)
	m := dynamicpb.NewMessage(desc)
	if err := DecodeRequest(r, m); err != nil {
		// protobuf-go randomises the space after "proto:" in its errors.
		return "refused " + strings.ReplaceAll(err.Error(), " ", " ")
	}
	raw, err := protojson.MarshalOptions{UseProtoNames: true}.Marshal(m)
	if err != nil {
		t.Fatalf("%s: re-encode: %v", c.name, err)
	}
	// protojson also randomises whitespace: canonicalise through
	// encoding/json (sorted keys, no spaces).
	var v any
	if err := json.Unmarshal(raw, &v); err != nil {
		t.Fatalf("%s: canonicalise: %v", c.name, err)
	}
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		t.Fatalf("%s: canonicalise: %v", c.name, err)
	}
	return "ok " + strings.TrimSpace(buf.String())
}

func TestJSONInputGolden(t *testing.T) {
	fd := jsonInputReq(t)
	var got strings.Builder
	got.WriteString("# The JSON request-body input forms restgw.DecodeRequest accepts.\n")
	got.WriteString("# Generated by TestJSONInputGolden (-update-json-input); every line is a\n")
	got.WriteString("# contract with external clients. Format: <case>\\t<body>\\t<outcome>.\n")
	seen := map[string]bool{}
	for _, c := range jsonInputCases {
		if seen[c.name] {
			t.Fatalf("duplicate case %q", c.name)
		}
		seen[c.name] = true
		body := strings.NewReplacer("\n", `\n`, "\t", `\t`).Replace(c.body)
		fmt.Fprintf(&got, "%s\t%s\t%s\n", c.name, body, decodeJSONInput(t, fd, c))
	}
	path := filepath.FromSlash(jsonInputGoldenPath)
	if *updateJSONInput {
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(got.String()), 0o644); err != nil {
			t.Fatal(err)
		}
		return
	}
	want, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read golden (run with -update-json-input to create it): %v", err)
	}
	if string(want) == got.String() {
		return
	}
	wantLines := strings.Split(string(want), "\n")
	gotLines := strings.Split(got.String(), "\n")
	for i := 0; i < len(wantLines) || i < len(gotLines); i++ {
		var w, g string
		if i < len(wantLines) {
			w = wantLines[i]
		}
		if i < len(gotLines) {
			g = gotLines[i]
		}
		if w != g {
			t.Errorf("line %d changed — an accepted JSON input form moved:\n  golden: %s\n  now:    %s", i+1, w, g)
		}
	}
	t.Log("if the change is deliberate, rerun with -update-json-input and review the diff")
}
