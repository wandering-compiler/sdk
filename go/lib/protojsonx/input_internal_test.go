package protojsonx

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"strconv"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
	_ "google.golang.org/protobuf/types/known/structpb"
)

// CheckInput is held to refCheck, a reference implementation of the same
// rules over a token tree that keeps every key in order (duplicates too):
// slow and allocating, written to be read. The streaming walk must give the
// same first refusal — code and field — on every body.

func inputDesc(t testing.TB, msg string) protoreflect.MessageDescriptor {
	t.Helper()
	opt := descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum()
	rep := descriptorpb.FieldDescriptorProto_LABEL_REPEATED.Enum()
	f := func(name string, num int32, typ descriptorpb.FieldDescriptorProto_Type, typeName string) *descriptorpb.FieldDescriptorProto {
		fd := &descriptorpb.FieldDescriptorProto{Name: proto.String(name), Number: proto.Int32(num), Type: typ.Enum(), Label: opt}
		if typeName != "" {
			fd.TypeName = proto.String(typeName)
		}
		return fd
	}
	list := func(fd *descriptorpb.FieldDescriptorProto) *descriptorpb.FieldDescriptorProto {
		fd.Label = rep
		return fd
	}
	arm := func(fd *descriptorpb.FieldDescriptorProto, i int32) *descriptorpb.FieldDescriptorProto {
		fd.OneofIndex = proto.Int32(i)
		return fd
	}
	const (
		str   = descriptorpb.FieldDescriptorProto_TYPE_STRING
		i32   = descriptorpb.FieldDescriptorProto_TYPE_INT32
		boolT = descriptorpb.FieldDescriptorProto_TYPE_BOOL
		enumT = descriptorpb.FieldDescriptorProto_TYPE_ENUM
		msgT  = descriptorpb.FieldDescriptorProto_TYPE_MESSAGE
	)
	custom := f("plain", 9, str, "")
	custom.JsonName = proto.String("renamed")
	entry := func(name, valType string, typ descriptorpb.FieldDescriptorProto_Type) *descriptorpb.DescriptorProto {
		return &descriptorpb.DescriptorProto{
			Name:    proto.String(name),
			Options: &descriptorpb.MessageOptions{MapEntry: proto.Bool(true)},
			Field:   []*descriptorpb.FieldDescriptorProto{f("key", 1, str, ""), f("value", 2, typ, valType)},
		}
	}
	file := &descriptorpb.FileDescriptorProto{
		Name:       proto.String("inputtest/input.proto"),
		Package:    proto.String("inputtest"),
		Syntax:     proto.String("proto3"),
		Dependency: []string{"google/protobuf/struct.proto"},
		EnumType: []*descriptorpb.EnumDescriptorProto{{
			Name: proto.String("Color"),
			Value: []*descriptorpb.EnumValueDescriptorProto{
				{Name: proto.String("COLOR_UNSPECIFIED"), Number: proto.Int32(0)},
				{Name: proto.String("COLOR_RED"), Number: proto.Int32(1)},
			},
		}},
		MessageType: []*descriptorpb.DescriptorProto{
			{Name: proto.String("Leaf"), Field: []*descriptorpb.FieldDescriptorProto{
				f("leaf_note", 1, str, ""), f("leaf_2", 2, i32, ""), f("leaf_color", 3, enumT, ".inputtest.Color"),
			}},
			{Name: proto.String("Node"), Field: []*descriptorpb.FieldDescriptorProto{
				f("node_name", 1, str, ""), list(f("sub_nodes", 2, msgT, ".inputtest.Node")),
			}},
			{
				// A recursive collapsed oneof (a filter tree).
				Name: proto.String("Expr"),
				Field: []*descriptorpb.FieldDescriptorProto{
					f("label", 1, str, ""),
					arm(f("not", 2, msgT, ".inputtest.Expr"), 0),
					arm(f("leaf", 3, msgT, ".inputtest.Leaf"), 0),
				},
				OneofDecl: []*descriptorpb.OneofDescriptorProto{{Name: proto.String("kind")}},
			},
			{
				Name: proto.String("Root"),
				Field: []*descriptorpb.FieldDescriptorProto{
					f("user_name", 1, str, ""),
					f("leaf", 2, msgT, ".inputtest.Leaf"),
					list(f("leaf_list", 3, msgT, ".inputtest.Leaf")),
					list(f("leaf_map", 4, msgT, ".inputtest.Root.LeafMapEntry")),
					list(f("str_map", 5, msgT, ".inputtest.Root.StrMapEntry")),
					f("meta", 6, msgT, ".google.protobuf.Struct"),
					f("tree_node", 7, msgT, ".inputtest.Node"),
					list(f("tags", 8, str, "")),
					custom,
					arm(f("arm_text", 10, str, ""), 0),
					arm(f("arm_leaf", 11, msgT, ".inputtest.Leaf"), 0),
					arm(f("arm_node", 12, msgT, ".inputtest.Node"), 0),
					f("color", 13, enumT, ".inputtest.Color"),
					list(f("colors", 14, enumT, ".inputtest.Color")),
					list(f("color_map", 15, msgT, ".inputtest.Root.ColorMapEntry")),
					arm(f("pick_num", 16, i32, ""), 1),
					arm(f("pick_flag", 17, boolT, ""), 1),
					arm(f("pick_color", 18, enumT, ".inputtest.Color"), 1),
					arm(f("pick_meta", 19, msgT, ".google.protobuf.Struct"), 1),
				},
				OneofDecl: []*descriptorpb.OneofDescriptorProto{{Name: proto.String("the_choice")}, {Name: proto.String("pick")}},
				NestedType: []*descriptorpb.DescriptorProto{
					entry("LeafMapEntry", ".inputtest.Leaf", msgT), entry("StrMapEntry", "", str),
					entry("ColorMapEntry", ".inputtest.Color", enumT),
				},
			},
		},
	}
	fd, err := protodesc.NewFile(file, protoregistry.GlobalFiles)
	if err != nil {
		t.Fatalf("descriptor: %v", err)
	}
	return fd.Messages().ByName(protoreflect.Name(msg))
}

// inputAlias names user_name "displayName" on the wire.
func inputAlias(fd protoreflect.FieldDescriptor) string {
	if fd.Name() == "user_name" {
		return "displayName"
	}
	return ""
}

// ---- the reference ----

type ordered struct {
	keys []string
	vals []any
}

func refParse(dec *json.Decoder) (any, error) {
	tok, err := dec.Token()
	if err != nil {
		return nil, err
	}
	switch tok {
	case json.Delim('{'):
		o := &ordered{}
		for dec.More() {
			k, err := dec.Token()
			if err != nil {
				return nil, err
			}
			v, err := refParse(dec)
			if err != nil {
				return nil, err
			}
			o.keys, o.vals = append(o.keys, k.(string)), append(o.vals, v)
		}
		_, err := dec.Token()
		return o, err
	case json.Delim('['):
		var l []any
		for dec.More() {
			v, err := refParse(dec)
			if err != nil {
				return nil, err
			}
			l = append(l, v)
		}
		_, err := dec.Token()
		return l, err
	}
	return tok, nil
}

type refErr struct{ code, field string }

func refCheck(raw []byte, desc protoreflect.MessageDescriptor, aliasOf AliasFunc) *refErr {
	if !json.Valid(raw) { // also what the decoder's nesting limit refuses
		return nil
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	v, err := refParse(dec)
	if err != nil {
		return nil
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return nil
	}
	o, ok := v.(*ordered)
	if !ok {
		return nil
	}
	return refMessage(o, desc, aliasOf, false)
}

func refData(v any) *refErr {
	switch x := v.(type) {
	case *ordered:
		seen := map[string]bool{}
		for i, k := range x.keys {
			if seen[k] {
				return &refErr{CodeDuplicateField, k}
			}
			seen[k] = true
			if e := refData(x.vals[i]); e != nil {
				return e
			}
		}
	case []any:
		for _, e := range x {
			if r := refData(e); r != nil {
				return r
			}
		}
	}
	return nil
}

func refMessage(o *ordered, desc protoreflect.MessageDescriptor, aliasOf AliasFunc, armDisc bool) *refErr {
	if isDataWKT(desc) {
		return refData(o)
	}
	fields := desc.Fields()
	seen := map[int]bool{}
	oneofSeen := map[int]bool{}
	discSeen := false
	for i, k := range o.keys {
		v := o.vals[i]
		fd := fields.ByName(protoreflect.Name(k))
		if fd == nil && aliasOf != nil {
			for j := 0; j < fields.Len(); j++ {
				if aliasOf(fields.Get(j)) == k {
					fd = fields.Get(j)
					break
				}
			}
		}
		if fd != nil {
			if seen[fd.Index()] {
				return &refErr{CodeDuplicateField, string(fd.Name())}
			}
			seen[fd.Index()] = true
			if e := refField(v, fd, k, aliasOf); e != nil {
				return e
			}
			continue
		}
		if od := desc.Oneofs().ByName(protoreflect.Name(k)); od != nil && !od.IsSynthetic() {
			if oneofSeen[od.Index()] {
				return &refErr{CodeDuplicateField, k}
			}
			oneofSeen[od.Index()] = true
			if v == nil {
				continue
			}
			arm, err := refArm(od, k, v)
			if err != nil {
				return err
			}
			if seen[arm.Index()] {
				return &refErr{CodeDuplicateField, string(arm.Name())}
			}
			seen[arm.Index()] = true
			if obj, ok := v.(*ordered); ok && arm.Message() != nil {
				if e := refMessage(obj, arm.Message(), aliasOf, IsDiscriminatorArm(arm)); e != nil {
					return e
				}
				continue
			}
			if e := refData(v); e != nil {
				return e
			}
			continue
		}
		if armDisc && k == DiscriminatorKey {
			if discSeen {
				return &refErr{CodeDuplicateField, k}
			}
			discSeen = true
			continue
		}
		if fields.ByJSONName(k) != nil {
			return &refErr{"USE_PROTO_NAME", k}
		}
		for j := 0; j < desc.Oneofs().Len(); j++ {
			if od := desc.Oneofs().Get(j); !od.IsSynthetic() && snakeToCamel(string(od.Name())) == k {
				return &refErr{"USE_PROTO_NAME", k}
			}
		}
		return &refErr{CodeUnknownField, k}
	}
	return nil
}

func refArm(od protoreflect.OneofDescriptor, key string, v any) (protoreflect.FieldDescriptor, *refErr) {
	flds := od.Fields()
	bad := &refErr{CodeInvalidValue, key}
	switch x := v.(type) {
	case *ordered:
		has, disc, isStr := false, "", false
		for i, k := range x.keys {
			if k == DiscriminatorKey {
				has = true
				disc, isStr = x.vals[i].(string)
			}
		}
		if has {
			if !isStr {
				return nil, bad
			}
			arm := flds.ByName(protoreflect.Name(disc))
			if arm == nil {
				if flds.ByJSONName(disc) != nil {
					return nil, &refErr{"USE_PROTO_NAME", disc}
				}
				return nil, bad
			}
			if !IsDiscriminatorArm(arm) {
				return nil, bad
			}
			return arm, nil
		}
		if arm := objectArm(flds); arm != nil {
			return arm, nil
		}
		return nil, bad
	case []any:
		if arm := objectArm(flds); arm != nil {
			return arm, nil
		}
		return nil, bad
	case string:
		if arm := enumArmNaming(flds, x); arm != nil {
			return arm, nil
		}
		if arm := bareArm(flds, "string"); arm != nil {
			return arm, nil
		}
		return nil, bad
	case bool:
		if arm := bareArm(flds, "boolean"); arm != nil {
			return arm, nil
		}
		return nil, bad
	case json.Number:
		if arm := bareArm(flds, "number"); arm != nil {
			return arm, nil
		}
		return nil, bad
	}
	return nil, bad
}

func refField(v any, fd protoreflect.FieldDescriptor, key string, aliasOf AliasFunc) *refErr {
	switch {
	case fd.IsMap():
		o, ok := v.(*ordered)
		if !ok {
			return refData(v)
		}
		seen := map[string]bool{}
		for i, mk := range o.keys {
			if seen[mk] {
				return &refErr{CodeDuplicateField, key}
			}
			seen[mk] = true
			if e := refValue(o.vals[i], fd.MapValue(), key, aliasOf); e != nil {
				return e
			}
		}
		return nil
	case fd.IsList():
		l, ok := v.([]any)
		if !ok {
			return refData(v)
		}
		for _, e := range l {
			if r := refValue(e, fd, key, aliasOf); r != nil {
				return r
			}
		}
		return nil
	}
	return refValue(v, fd, key, aliasOf)
}

func refValue(v any, fd protoreflect.FieldDescriptor, key string, aliasOf AliasFunc) *refErr {
	switch fd.Kind() {
	case protoreflect.MessageKind, protoreflect.GroupKind:
		if o, ok := v.(*ordered); ok {
			return refMessage(o, fd.Message(), aliasOf, false)
		}
	case protoreflect.EnumKind:
		if s, ok := v.(string); ok {
			if fd.Enum().Values().ByName(protoreflect.Name(s)) == nil {
				if _, err := strconv.ParseInt(s, 10, 32); err != nil {
					return &refErr{CodeInvalidValue, key}
				}
			}
			return nil
		}
	}
	return refData(v)
}

// ---- the comparison ----

func verdictOf(err error) *refErr {
	var ie *InputError
	var je *JSONNameError
	switch {
	case err == nil:
		return nil
	case errors.As(err, &ie):
		return &refErr{ie.Code, ie.Field}
	case errors.As(err, &je):
		return &refErr{"USE_PROTO_NAME", je.Key}
	}
	return &refErr{"?", err.Error()}
}

func checkAgainstRef(t *testing.T, desc protoreflect.MessageDescriptor, aliasOf AliasFunc, body string) {
	t.Helper()
	got := verdictOf(CheckInput([]byte(body), desc, aliasOf))
	want := refCheck([]byte(body), desc, aliasOf)
	if (got == nil) != (want == nil) || (got != nil && *got != *want) {
		t.Fatalf("body %.300q:\n CheckInput %+v\n reference  %+v", body, got, want)
	}
}

var inputBodies = []string{
	`{}`, `[]`, `"x"`, `1`, `null`, ``, `{`, `{"a":`, `{"nope":`, `{"nope":1`, `{"nope":1}x`, `{"user_name":"a"} {}`,
	`{"user_name":"A"}`, `{"userName":"a"}`, `{"UserName":"a"}`, `{"USER_NAME":"a"}`, `{"nope":1}`, `{"user_name":"a","nope":1}`,
	`{"displayName":"a"}`, `{"displayName":"a","user_name":"b"}`, `{"user_name":"a","displayName":"b"}`,
	`{"user_name":"a","user_name":"b"}`, `{"user_name":null,"user_name":null}`,
	`{"leaf":{"leafNote":"n"}}`, `{"leaf":{"leaf2":1}}`, `{"leaf":{"leaf_2":1}}`, `{"leaf":{"nope":1}}`, `{"leaf":[{"nope":1}]}`,
	`{"leaf":{"leaf_note":"a","leaf_note":"b"}}`, `{"leaf":null}`, `{"leaf":"x"}`,
	`{"leaf_list":[{"leaf_note":"x"},{"nope":"y"}]}`, `{"leaf_list":[1,"a",null,[{"a":1,"a":2}],{"leaf2":3}]}`,
	`{"leaf_map":{"k":{"leaf_note":"v"},"j":{"nope":1}}}`, `{"leaf_map":{"k":{},"k":{}}}`, `{"leaf_map":{"nope":{"leaf_note":"keys are data"}}}`,
	`{"str_map":{"userName":"v","USER":"w"}}`, `{"str_map":{"a":"1","a":"2"}}`,
	`{"meta":{"anything":1,"Goes":{"x":[1,{"y":2}]}}}`, `{"meta":{"a":1,"a":2}}`, `{"meta":{"a":{"b":1,"b":2}}}`, `{"meta":[{"z":1,"z":1}]}`,
	`{"tree_node":{"sub_nodes":[{"sub_nodes":[{"node_name":"deep"}]}]}}`, `{"tree_node":{"sub_nodes":[{"sub_nodes":[{"nodeName":"deep"}]}]}}`,
	`{"plain":"x"}`, `{"renamed":"x"}`,
	`{"color":"COLOR_RED"}`, `{"color":"RED"}`, `{"color":"color_red"}`, `{"color":"1"}`, `{"color":"9"}`, `{"color":"-3"}`, `{"color":"1.5"}`,
	`{"color":"99999999999"}`, `{"color":1}`, `{"color":null}`, `{"color":true}`, `{"colors":[1,"COLOR_RED","2","COLOR_BLUE"]}`,
	`{"color_map":{"a":"COLOR_RED","b":"nope"}}`, `{"color_map":{"a":2}}`, `{"leaf":{"leaf_color":"COLOR_Red"}}`,
	`{"the_choice":"text"}`, `{"the_choice":{"w17_discriminator":"arm_leaf","leaf_note":"x"}}`,
	`{"the_choice":{"leaf_note":"x","w17_discriminator":"arm_leaf"}}`, `{"the_choice":{"w17_discriminator":"arm_leaf","nope":"x"}}`,
	`{"the_choice":{"w17_discriminator":"arm_leaf","w17_discriminator":"arm_leaf"}}`,
	`{"the_choice":{"w17_discriminator":"armLeaf","leaf_note":"x"}}`, `{"the_choice":{"w17_discriminator":"nope","leaf_note":"x"}}`,
	`{"the_choice":{"w17_discriminator":"arm_text"}}`, `{"the_choice":{"w17_discriminator":7}}`,
	`{"the_choice":{"leaf_note":"x"}}`, `{"the_choice":{}}`, `{"the_choice":[1]}`, `{"the_choice":3}`, `{"the_choice":true}`, `{"the_choice":null}`,
	`{"theChoice":"text"}`, `{"the_choice":"a","the_choice":"b"}`, `{"the_choice":"a","arm_text":"b"}`, `{"arm_text":"b","the_choice":"a"}`,
	`{"the_choice":{"w17_discriminator":"arm_node","sub_nodes":[{"nope":1}]}}`, `{"arm_leaf":{"leaf_note":"x"}}`, `{"armLeaf":{}}`,
	`{"pick":3}`, `{"pick":true}`, `{"pick":"COLOR_RED"}`, `{"pick":"x"}`, `{"pick":{"a":1}}`, `{"pick":{"a":1,"a":2}}`, `{"pick":[1]}`,
	`{"pick":{"w17_discriminator":"pick_meta"}}`, `{"pick":null}`,
	`{"user\u004eame":"x"}`, `{"user_n\u0061me":"x"}`, `{"user_n\u0061me":"x","user_name":"y"}`, `{"usér":"x"}`,
	`{ "leaf" : { "leaf_note" : "a\"b\\" } , "tags" : [ "x" , "Y" ] }`, `{"tags":["leafNote"],"user_name":"userName"}`,
	"{\"user_name\":\"a\tb\"}", `{"user_name":1e5,"leaf":{"leaf_2":-0.5E-3},"tags":[true,false,null]}`,
	`{"meta":{` + strings.Repeat(`"k":1,`, 3) + `"z":1}}`,
	`{"str_map":{` + func() string {
		var b strings.Builder
		for i := 0; i < 40; i++ {
			fmt.Fprintf(&b, `"k%d":"v",`, i)
		}
		return b.String()
	}() + `"k7":"dup"}}`,
	`{"tree_node":` + strings.Repeat(`{"sub_nodes":[`, 6000) + `{"nope":1}` + strings.Repeat(`]}`, 6000) + `}`,
	`{"tree_node":` + strings.Repeat(`{"sub_nodes":[`, 4000) + `{"nope":1}` + strings.Repeat(`]}`, 4000) + `}`,
}

func TestCheckInput_MatchesReference(t *testing.T) {
	desc := inputDesc(t, "Root")
	for _, alias := range []AliasFunc{nil, inputAlias} {
		for _, body := range inputBodies {
			checkAgainstRef(t, desc, alias, body)
		}
	}
}

// Random bodies over the Root vocabulary — proto names, JSON names, aliases,
// unknown keys, enum names right and wrong, oneof shapes, repeated keys —
// held to the reference, and truncated, which is not JSON and passes.
func TestCheckInput_RandomMatchesReference(t *testing.T) {
	desc := inputDesc(t, "Root")
	keys := []string{"user_name", "userName", "displayName", "leaf", "leaf_list", "leaf_map", "str_map", "color_map",
		"meta", "tree_node", "tags", "plain", "renamed", "the_choice", "theChoice", "pick", "arm_leaf", "arm_text",
		"leaf_note", "leafNote", "leaf_2", "leaf_color", "node_name", "sub_nodes", "w17_discriminator", "color", "colors", "x"}
	strs := []string{`"COLOR_RED"`, `"RED"`, `"1"`, `"arm_leaf"`, `"armLeaf"`, `"arm_node"`, `"arm_text"`, `"s"`, `"A\"b"`}
	r := rand.New(rand.NewPCG(1, 2))
	var value func(b *strings.Builder, depth int)
	object := func(b *strings.Builder, depth int) {
		b.WriteByte('{')
		for i, n := 0, r.IntN(4); i < n; i++ {
			if i > 0 {
				b.WriteByte(',')
			}
			b.WriteString(`"` + keys[r.IntN(len(keys))] + `":`)
			value(b, depth+1)
		}
		b.WriteByte('}')
	}
	value = func(b *strings.Builder, depth int) {
		switch c := r.IntN(9); {
		case depth > 4 || c == 0:
			b.WriteString([]string{`1`, `null`, `true`, `-2.5e3`}[r.IntN(4)])
		case c < 3:
			b.WriteString(strs[r.IntN(len(strs))])
		case c < 5:
			b.WriteByte('[')
			for i, n := 0, r.IntN(3); i < n; i++ {
				if i > 0 {
					b.WriteByte(',')
				}
				value(b, depth+1)
			}
			b.WriteByte(']')
		default:
			object(b, depth)
		}
	}
	counts := map[string]int{}
	for i := 0; i < 30000; i++ {
		var b strings.Builder
		object(&b, 0)
		body := b.String()
		if v := refCheck([]byte(body), desc, inputAlias); v != nil {
			counts[v.code]++
		} else {
			counts["ok"]++
		}
		checkAgainstRef(t, desc, inputAlias, body)
		checkAgainstRef(t, desc, nil, body)
		cut := body[:r.IntN(len(body))]
		if err := CheckInput([]byte(cut), desc, nil); err != nil {
			t.Fatalf("a truncated body (not JSON) was refused: %q: %v", cut, err)
		}
	}
	for _, c := range []string{"ok", CodeUnknownField, CodeInvalidValue, CodeDuplicateField, "USE_PROTO_NAME"} {
		if counts[c] < 200 {
			t.Fatalf("only %d random bodies came out %s (%v): the generator is too tame", counts[c], c, counts)
		}
	}
}

func FuzzCheckInput(f *testing.F) {
	for _, body := range inputBodies {
		if len(body) < 1000 {
			f.Add(body)
		}
	}
	desc := inputDesc(f, "Root")
	f.Fuzz(func(t *testing.T, body string) {
		checkAgainstRef(t, desc, inputAlias, body)
	})
}

// The refusals carry what a client acts on.
func TestCheckInput_Refusals(t *testing.T) {
	desc := inputDesc(t, "Root")
	for _, tc := range []struct {
		body, code, field, param, value, msg string
	}{
		{`{"nope":1}`, CodeUnknownField, "nope", "", "", `unknown field "nope"`},
		{`{"leaf":{"Leaf_note":1}}`, CodeUnknownField, "Leaf_note", "", "", `unknown field "Leaf_note"`},
		{`{"color":"RED"}`, CodeInvalidValue, "color", "enum", "inputtest.Color", `field "color": "RED" is not a value of inputtest.Color`},
		{`{"the_choice":{"leaf_note":"x"}}`, CodeInvalidValue, "the_choice", "oneof", "the_choice", `oneof "the_choice": an object without w17_discriminator is no arm`},
		{`{"the_choice":{"w17_discriminator":"nope"}}`, CodeInvalidValue, "the_choice", "oneof", "the_choice", `oneof "the_choice": w17_discriminator "nope" names no arm`},
		{`{"user_name":"a","user_name":"b"}`, CodeDuplicateField, "user_name", "", "", `field "user_name" given twice`},
		{`{"displayName":"a","user_name":"b"}`, CodeDuplicateField, "user_name", "", "", `field "user_name" given twice: as its rest_alias "displayName" and its proto name "user_name"`},
		{`{"str_map":{"a":"1","a":"2"}}`, CodeDuplicateField, "str_map", "map_key", "a", `field "str_map": map key "a" given twice`},
	} {
		err := CheckInput([]byte(tc.body), desc, inputAlias)
		var ie *InputError
		if !errors.As(err, &ie) || ie.Code != tc.code || ie.Field != tc.field || err.Error() != tc.msg {
			t.Errorf("%s: %v (%+v), want %s %s %q", tc.body, err, ie, tc.code, tc.field, tc.msg)
			continue
		}
		if tc.param != "" && ie.Params[tc.param] != tc.value {
			t.Errorf("%s: params %v, want %s=%s", tc.body, ie.Params, tc.param, tc.value)
		}
	}
	var je *JSONNameError
	if err := CheckInput([]byte(`{"leaf":{"leafNote":1}}`), desc, nil); !errors.As(err, &je) || je.Want != "leaf_note" {
		t.Errorf("lowerCamel: %v", err)
	}
	// A form (CheckFormInput) drops a key that names nothing — an OAuth
	// provider posts fields of its own — and refuses the rest as JSON does.
	if err := CheckFormInput([]byte(`{"user_name":"a","id_token":"x","user":"{}"}`), desc, nil); err != nil {
		t.Errorf("form with a provider's own fields: %v", err)
	}
	if err := CheckFormInput([]byte(`{"color":"RED"}`), desc, nil); verdictOf(err) == nil || verdictOf(err).code != CodeInvalidValue {
		t.Errorf("form with an enum name that is no value: %v", err)
	}
	if err := CheckFormInput([]byte(`{"userName":"a"}`), desc, nil); !errors.As(err, &je) {
		t.Errorf("form with a lowerCamel key: %v", err)
	}
	// A refusal in a body that is not JSON gives way to the decoder.
	if err := CheckInput([]byte(`{"nope":1,`), desc, nil); err != nil {
		t.Errorf("not JSON: %v", err)
	}
}

// The common answer allocates nothing.
func TestCheckInput_NoAllocs(t *testing.T) {
	desc := inputDesc(t, "Root")
	body := []byte(`{"user_name":"Ann","leaf":{"leaf_note":"Hello","leaf_2":3,"leaf_color":"COLOR_RED"},"leaf_list":[{"leaf_note":"X"}],` +
		`"leaf_map":{"K":{"leaf_note":"V"},"L":{}},"meta":{"Any":"Thing","n":[1,{"m":2}]},"tags":["A","b"],"colors":[1,"2","COLOR_RED"],` +
		`"the_choice":{"leaf_note":"Y","w17_discriminator":"arm_leaf"},"pick":"COLOR_RED","str_map":{"a":"b","c":"d"}}`)
	if err := CheckInput(body, desc, inputAlias); err != nil {
		t.Fatal(err)
	}
	if n := testing.AllocsPerRun(100, func() {
		if err := CheckInput(body, desc, inputAlias); err != nil {
			t.Fatal(err)
		}
	}); n != 0 {
		t.Errorf("CheckInput allocates %v times per body, want 0", n)
	}
}

// A collapsed arm nested in an arm, its discriminator last: each level is
// pre-read for the discriminator before it is walked. The pre-reads step
// over each byte a bounded number of times, not once per enclosing level.
func TestCheckInput_NestedArmsLinear(t *testing.T) {
	desc := inputDesc(t, "Expr")
	nested := func(depth int, pad string) []byte {
		var b strings.Builder
		b.WriteString(`{"kind":`)
		for i := 0; i < depth; i++ {
			b.WriteString(`{"label":"` + pad + `","kind":`)
		}
		b.WriteString(`{"leaf_note":"x","w17_discriminator":"leaf"}`)
		for i := 0; i < depth; i++ {
			b.WriteString(`,"w17_discriminator":"not"}`)
		}
		b.WriteString(`}`)
		return []byte(b.String())
	}
	for _, depth := range []int{1, 50, 2000} {
		body := nested(depth, strings.Repeat("p", 200))
		if !json.Valid(body) {
			t.Fatalf("depth %d: test body is not JSON", depth)
		}
		s := inputScan{buf: body}
		s.ws()
		s.message(desc, false)
		if s.err != nil || s.bad {
			t.Fatalf("depth %d: %v (bad %v)", depth, s.err, s.bad)
		}
		if limit := 8*len(body) + 8192; s.stepped > limit {
			t.Errorf("depth %d: skipValue stepped over %d bytes of a %d-byte body, want at most %d", depth, s.stepped, len(body), limit)
		}
	}
}

// CheckDuplicateKeys is the one rule for a body a Go map sees first.
func TestCheckDuplicateKeys(t *testing.T) {
	for body, dup := range map[string]bool{
		`{"username":"a","username":"b"}`: true,
		`{"a":{"x":1,"x":2}}`:             true,
		`[{"k":1},{"k":1,"k":2}]`:         true,
		`{"username":"a","password":"b"}`: false,
		`{"a":[{"x":1},{"x":2}]}`:         false,
		`{"a":1,"a":2`:                    false, // not JSON: the decoder's
		``:                                false,
	} {
		err := CheckDuplicateKeys([]byte(body))
		var ie *InputError
		if got := errors.As(err, &ie) && ie.Code == CodeDuplicateField; got != dup {
			t.Errorf("%s: %v, want duplicate=%v", body, err, dup)
		}
	}
}
