package protojsonx

import (
	"bytes"
	"encoding/json"
	"errors"
	"math/rand/v2"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
	_ "google.golang.org/protobuf/types/known/structpb"
)

// The streaming walk (scanForJSONNames) must find a refusable key exactly
// where the tree walk (checkNames) does; CheckProtoNames then answers with
// the tree's error. These tests hold the stream to the tree as an oracle.

func treeVerdict(raw []byte, desc protoreflect.MessageDescriptor, aliasOf AliasFunc) error {
	node, err := DecodeTree(raw)
	if err != nil {
		return nil
	}
	return checkNames(node, desc, aliasOf)
}

func scanDesc(t testing.TB, msg string) protoreflect.MessageDescriptor {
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
		str  = descriptorpb.FieldDescriptorProto_TYPE_STRING
		i32  = descriptorpb.FieldDescriptorProto_TYPE_INT32
		msg_ = descriptorpb.FieldDescriptorProto_TYPE_MESSAGE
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
		Name:       proto.String("scantest/scan.proto"),
		Package:    proto.String("scantest"),
		Syntax:     proto.String("proto3"),
		Dependency: []string{"google/protobuf/struct.proto"},
		MessageType: []*descriptorpb.DescriptorProto{
			{Name: proto.String("Leaf"), Field: []*descriptorpb.FieldDescriptorProto{
				f("leaf_note", 1, str, ""), f("leaf_2", 2, i32, ""),
			}},
			{Name: proto.String("Node"), Field: []*descriptorpb.FieldDescriptorProto{
				f("node_name", 1, str, ""), list(f("sub_nodes", 2, msg_, ".scantest.Node")),
			}},
			{Name: proto.String("Lower"), Field: []*descriptorpb.FieldDescriptorProto{
				f("lower_one", 1, str, ""), f("lower_two", 2, msg_, ".scantest.Leaf"),
			}},
			{
				Name: proto.String("Root"),
				Field: []*descriptorpb.FieldDescriptorProto{
					f("user_name", 1, str, ""),
					f("leaf", 2, msg_, ".scantest.Leaf"),
					list(f("leaf_list", 3, msg_, ".scantest.Leaf")),
					list(f("leaf_map", 4, msg_, ".scantest.Root.LeafMapEntry")),
					list(f("str_map", 5, msg_, ".scantest.Root.StrMapEntry")),
					f("meta", 6, msg_, ".google.protobuf.Struct"),
					f("tree_node", 7, msg_, ".scantest.Node"),
					list(f("tags", 8, str, "")),
					custom,
					arm(f("arm_text", 10, str, ""), 0),
					arm(f("arm_leaf", 11, msg_, ".scantest.Leaf"), 0),
					arm(f("arm_node", 12, msg_, ".scantest.Node"), 0),
				},
				OneofDecl:  []*descriptorpb.OneofDescriptorProto{{Name: proto.String("the_choice")}},
				NestedType: []*descriptorpb.DescriptorProto{entry("LeafMapEntry", ".scantest.Leaf", msg_), entry("StrMapEntry", "", str)},
			},
		},
	}
	fd, err := protodesc.NewFile(file, protoregistry.GlobalFiles)
	if err != nil {
		t.Fatalf("descriptor: %v", err)
	}
	return fd.Messages().ByName(protoreflect.Name(msg))
}

// scanAlias names user_name "displayName" on the wire.
func scanAlias(fd protoreflect.FieldDescriptor) string {
	if fd.Name() == "user_name" {
		return "displayName"
	}
	return ""
}

var scanBodies = []string{
	`{}`, `[]`, `"x"`, `1`, `null`, ``, `{`, `{"a":`, `{"userName":`, `{"userName":1`, `{"userName":1}x`,
	`{"userName":1} {"user_name":2}`, `{"user_name":"A"}`, `{"userName":"a"}`, `{"UserName":"a"}`,
	`{"displayName":"a"}`, `{"user_name":"a","userName":"b"}`, `{"userName":"a","user_name":"b"}`,
	`{"leaf":{"leafNote":"n"}}`, `{"leaf":{"leaf2":1}}`, `{"leaf":{"leaf_2":1}}`, `{"leaf":[{"leafNote":1}]}`,
	`{"leaf_list":[{"leaf_note":"x"},{"leafNote":"y"}]}`, `{"leaf_list":[1,"a",null,[{"leafNote":1}],{"leaf2":3}]}`,
	`{"leaf_list":{"leafNote":1}}`, `{"leafList":[]}`, `{"leaf_map":{"leafNote":{"leaf_note":"k is data"}}}`,
	`{"leaf_map":{"k":{"leafNote":"v"}}}`, `{"leaf_map":{"k":"x","j":[{"leafNote":1}]}}`, `{"str_map":{"userName":"v"}}`,
	`{"meta":{"userName":1,"leafNote":{"leafNote":2}}}`, `{"tree_node":{"sub_nodes":[{"sub_nodes":[{"nodeName":"deep"}]}]}}`,
	`{"tree_node":{"sub_nodes":[{"sub_nodes":[{"node_name":"deep"}]}]}}`, `{"plain":"x"}`, `{"renamed":"x"}`,
	`{"the_choice":{"w17_discriminator":"arm_leaf","leafNote":"x"}}`, `{"the_choice":{"leafNote":"x","w17_discriminator":"arm_leaf"}}`,
	`{"the_choice":{"leafNote":"x","w17_discriminator":"arm_leaf","w17_discriminator":"arm_text"}}`,
	`{"the_choice":{"leafNote":"x","w17_discriminator":"arm_text","w17_discriminator":"arm_leaf"}}`,
	`{"the_choice":{"leafNote":"x","w17_discriminator":"arm_leaf","w17_discriminator":7}}`,
	`{"the_choice":{"w17_discriminator":"armLeaf","leaf_note":"x"}}`, `{"the_choice":{"w17_discriminator":"nope","leafNote":"x"}}`,
	`{"the_choice":{"leafNote":"x"}}`, `{"the_choice":"text"}`, `{"theChoice":"text"}`, `{"theChoice":{"w17_discriminator":"arm_text"}}`,
	`{"the_choice":{"w17_discriminator":"arm_node","sub_nodes":[{"nodeName":"x"}]}}`, `{"arm_leaf":{"leafNote":"x"}}`,
	`{"armLeaf":{}}`, `{"userName":"x"}`, `{"userName":"x"}`, `{"leaf":{"leaf2":1}}`, `{"usér":"x","userName":1}`,
	`{ "leaf" : { "leafNote" : "a\"b\\" } , "tags" : [ "x" , "Y" ] }`, `{"tags":["leafNote"],"user_name":"userName"}`,
	"{\"user_name\":\"a\tb\",\"userName\":1}", `{"user_name":1e5,"leaf":{"leaf_2":-0.5E-3},"tags":[true,false,null]}`,
	`{"leaf":{"leaf_note":"x"},"leaf":{"leafNote":"y"}}`, `{"leaf":{"leafNote":"y"},"leaf":{"leaf_note":"x"}}`,
	`{"b":{"leafNote":1},"leaf":{"leafNote":2},"userName":3}`, `{"leaf_list":[{"leafNote":1},{"leaf2":2}]}`,
	`{"tree_node":` + strings.Repeat(`{"sub_nodes":[`, 6000) + `{"nodeName":1}` + strings.Repeat(`]}`, 6000) + `}`,
	`{"tree_node":` + strings.Repeat(`{"sub_nodes":[`, 4000) + `{"nodeName":1}` + strings.Repeat(`]}`, 4000) + `}`,
}

func checkAgainstTree(t *testing.T, desc protoreflect.MessageDescriptor, aliasOf AliasFunc, body string) {
	t.Helper()
	raw := []byte(body)
	want := treeVerdict(raw, desc, aliasOf)
	got := CheckProtoNames(raw, desc, aliasOf)
	if (want == nil) != (got == nil) || (want != nil && want.Error() != got.Error()) {
		t.Fatalf("body %.200q: CheckProtoNames = %v, tree = %v", body, got, want)
	}
	// The stream on its own, past the byte pre-filter: on JSON it finds a
	// refusable key exactly when the tree does.
	if _, err := DecodeTree(raw); err == nil {
		// The one difference: a key given twice, whose earlier value only
		// the stream sees (the decoder refuses that body anyway).
		hit := scanForJSONNames(raw, desc, aliasOf)
		if hit != (want != nil) && !(hit && repeatsKey(raw)) {
			t.Fatalf("body %.200q: stream hit = %v, tree = %v", body, hit, want)
		}
	}
}

// repeatsKey reports whether an object in raw (JSON) gives a key twice.
func repeatsKey(raw []byte) bool {
	dec := json.NewDecoder(bytes.NewReader(raw))
	type frame struct {
		obj    bool
		keys   map[string]bool
		expect bool // the next string token is a key
	}
	var stack []*frame
	for {
		tok, err := dec.Token()
		if err != nil {
			return false
		}
		var top *frame
		if len(stack) > 0 {
			top = stack[len(stack)-1]
		}
		switch v := tok.(type) {
		case json.Delim:
			switch v {
			case '{', '[':
				if top != nil && top.obj {
					top.expect = true
				}
				stack = append(stack, &frame{obj: v == '{', keys: map[string]bool{}, expect: v == '{'})
				continue
			default:
				stack = stack[:len(stack)-1]
				continue
			}
		case string:
			if top != nil && top.obj && top.expect {
				if top.keys[v] {
					return true
				}
				top.keys[v] = true
				top.expect = false
				continue
			}
		}
		if top != nil && top.obj {
			top.expect = true
		}
	}
}

func TestScanForJSONNames_MatchesTree(t *testing.T) {
	for _, msg := range []string{"Root", "Lower"} {
		desc := scanDesc(t, msg)
		for _, alias := range []AliasFunc{nil, scanAlias} {
			for _, body := range scanBodies {
				checkAgainstTree(t, desc, alias, body)
			}
		}
	}
}

// Random bodies over the Root vocabulary — proto names, JSON names,
// unknown keys, every value shape — held to the tree.
func TestScanForJSONNames_RandomMatchesTree(t *testing.T) {
	desc := scanDesc(t, "Root")
	keys := []string{"user_name", "userName", "displayName", "leaf", "leaf_list", "leafList", "leaf_map", "str_map",
		"meta", "tree_node", "treeNode", "tags", "plain", "renamed", "the_choice", "theChoice", "arm_leaf", "arm_node",
		"leaf_note", "leafNote", "leaf_2", "leaf2", "node_name", "nodeName", "sub_nodes", "subNodes", "w17_discriminator", "x"}
	discs := []string{"arm_leaf", "armLeaf", "arm_node", "arm_text", "nope"}
	r := rand.New(rand.NewPCG(1, 2))
	var value func(b *strings.Builder, depth int)
	object := func(b *strings.Builder, depth int) {
		b.WriteByte('{')
		n := r.IntN(4)
		for i := 0; i < n; i++ {
			if i > 0 {
				b.WriteByte(',')
			}
			k := keys[r.IntN(len(keys))]
			b.WriteString(`"` + k + `":`)
			if k == "w17_discriminator" && r.IntN(4) > 0 {
				b.WriteString(`"` + discs[r.IntN(len(discs))] + `"`)
				continue
			}
			value(b, depth+1)
		}
		b.WriteByte('}')
	}
	value = func(b *strings.Builder, depth int) {
		switch c := r.IntN(8); {
		case depth > 4 || c == 0:
			b.WriteString([]string{`1`, `"s"`, `null`, `true`, `-2.5e3`, `"A\"b"`}[r.IntN(6)])
		case c < 3:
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
	hits := 0
	for i := 0; i < 20000; i++ {
		var b strings.Builder
		object(&b, 0)
		body := b.String()
		if treeVerdict([]byte(body), desc, scanAlias) != nil {
			hits++
		}
		checkAgainstTree(t, desc, scanAlias, body)
		checkAgainstTree(t, desc, nil, body)
		// A truncated body is not JSON: both pass it.
		checkAgainstTree(t, desc, nil, body[:r.IntN(len(body))])
	}
	if hits < 1000 {
		t.Fatalf("only %d of the random bodies had a refusable key: the generator is too tame", hits)
	}
}

func FuzzCheckProtoNames(f *testing.F) {
	for _, body := range scanBodies {
		if len(body) < 1000 {
			f.Add(body)
		}
	}
	desc := scanDesc(f, "Root")
	f.Fuzz(func(t *testing.T, body string) {
		checkAgainstTree(t, desc, scanAlias, body)
	})
}

// The byte pre-filter skips the walk only where no refusable key can be
// spelt: a tree whose every JSON name has an upper-case letter, and a body
// with no upper-case letter and no escape.
func TestNameInfo(t *testing.T) {
	root, lower := scanDesc(t, "Root"), scanDesc(t, "Lower")
	if info := nameInfoOf(root); !info.camel || !info.caseless {
		t.Errorf("Root: %+v, want camel and caseless (leaf_2 → leaf2, json_name renamed)", info)
	}
	if info := nameInfoOf(lower); !info.camel || !info.caseless {
		t.Errorf("Lower: %+v, want camel and caseless (through Leaf.leaf_2)", info)
	}
	if info := nameInfoOf(scanDesc(t, "Node")); !info.camel || info.caseless {
		t.Errorf("Node: %+v, want camel only", info)
	}
	if mayNameCamel([]byte(`{"node_name":"x","sub_nodes":[]}`)) {
		t.Error("a lower-case body may not name a camel key")
	}
	for _, b := range []string{`{"nodeName":1}`, `{"nodeName":1}`, `{"a":"B"}`} {
		if !mayNameCamel([]byte(b)) {
			t.Errorf("%s may name a camel key", b)
		}
	}
	var jn *JSONNameError
	if err := CheckProtoNames([]byte(`{"leaf":{"leaf2":1}}`), lower, nil); err != nil {
		t.Errorf("Lower has no leaf field: %v", err)
	}
	if err := CheckProtoNames([]byte(`{"lower_two":{"leaf2":1}}`), lower, nil); !errors.As(err, &jn) || jn.Want != "leaf_2" {
		t.Errorf("a caseless camel key behind the pre-filter: %v", err)
	}
}

// The common answer allocates nothing.
func TestCheckProtoNames_NoAllocs(t *testing.T) {
	desc := scanDesc(t, "Root")
	body := []byte(`{"user_name":"Ann","leaf":{"leaf_note":"Hello","leaf_2":3},"leaf_list":[{"leaf_note":"X"}],` +
		`"leaf_map":{"K":{"leaf_note":"V"}},"meta":{"Any":"Thing"},"tags":["A","b"],"the_choice":{"leaf_note":"Y","w17_discriminator":"arm_leaf"}}`)
	_ = CheckProtoNames(body, desc, scanAlias) // warm the descriptor caches
	if n := testing.AllocsPerRun(100, func() {
		if err := CheckProtoNames(body, desc, scanAlias); err != nil {
			t.Fatal(err)
		}
	}); n != 0 {
		t.Errorf("CheckProtoNames allocates %v times per body, want 0", n)
	}
}
