package redact

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/bufbuild/protocompile"
	"google.golang.org/protobuf/encoding/prototext"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"
)

// The cross-language redaction vectors (testdata/redact, README there): the
// bodies the Python, TypeScript and Rust business SDKs write to the system
// events must decode to exactly what Append writes for the same message and
// plans. This test is their source: it compiles the fixture protos, builds
// each case's input, and checks that the committed descriptors.binpb and
// vectors.json are what it builds — inputs byte for byte, the wanted bodies
// by decoded equality (a map's entries come out in Go's map order).
//
//	W17_REDACT_VECTORS_UPDATE=1 go test ./lib/redact -run TestVectors
//
// rewrites both files.

const vectorsDir = "../../../testdata/redact"

var vectorProtos = []string{"redactfx/v1/fixture.proto", "redactfx/v1/legacy.proto"}

type vectorSpec struct {
	name, typ, text string
	secrets         []string
	// raw is appended to the input's encoding: what text format cannot say
	// (an unknown field).
	raw []byte
}

func bytesField(num protowire.Number, b []byte) []byte {
	out := protowire.AppendTag(nil, num, protowire.BytesType)
	return protowire.AppendBytes(out, b)
}

var vectorSpecs = []vectorSpec{
	{
		name:    "top-level skipped fields",
		typ:     "redactfx.v1.Login",
		text:    `user: "ana" password: "pw-SECRET-login" attempts: 3 token: "tok-SECRET-login"`,
		secrets: []string{"pw-SECRET-login", "tok-SECRET-login"},
	},
	{
		name: "every shape at once",
		typ:  "redactfx.v1.Everything",
		text: `
name: "everything"
password: "pw-SECRET-top"
items { title: "first" secret: "item-SECRET-1" notes: "n1" notes: "n2" }
items { title: "second" secret: "item-SECRET-2" }
tags { key: "a" value: "x" }
tags { key: "b" value: "y" }
by_key { key: "k1" value { title: "t1" secret: "bykey-SECRET-1" } }
by_key { key: "k2" value { title: "t2" } }
opaque_by_id { key: 1 value { anything: "opaquemap-SECRET-1" } }
opaque_by_id { key: 2 value { } }
profile {
  bio: "bio"
  api_key: "key-SECRET-profile"
  best { title: "best" secret: "best-SECRET" }
  items { title: "pi" secret: "pitem-SECRET" }
}
counts: [1, 2, 300000]
code: "code-plain"
any { [type.googleapis.com/redactfx.v1.Login] { user: "u" password: "any-SECRET" } }
meta { fields { key: "k" value { string_value: "struct-SECRET" } } }
value { string_value: "value-SECRET" }
list { values { string_value: "list-SECRET" } }
anys { [type.googleapis.com/redactfx.v1.Item] { title: "anys-SECRET" } }
values { key: "v" value { string_value: "values-SECRET" } }
at { seconds: 1700000000 nanos: 5 }
label { value: "label" }
took { seconds: 3 }
credential: "cred-SECRET"
opaque { anything: "opaque-SECRET" }
opaques { anything: "opaques-SECRET" }
maybe: 0
ratio: 1.5
f32: 7
s64: -9
flag: true
kind: KIND_B
kinds: [KIND_A, KIND_B]
profiles { key: "p" value { bio: "pb" api_key: "profiles-SECRET" best { secret: "profiles-best-SECRET" } } }
child {
  name: "child"
  password: "child-SECRET"
  items { title: "ci" secret: "child-item-SECRET" }
  chosen { title: "cc" secret: "child-chosen-SECRET" }
  child { credential: "grandchild-SECRET" }
}
blob: "blob"
`,
		secrets: []string{
			"pw-SECRET-top", "item-SECRET-1", "item-SECRET-2", "bykey-SECRET-1", "opaquemap-SECRET-1",
			"key-SECRET-profile", "best-SECRET", "pitem-SECRET", "any-SECRET", "struct-SECRET",
			"value-SECRET", "list-SECRET", "anys-SECRET", "values-SECRET", "cred-SECRET",
			"opaque-SECRET", "opaques-SECRET", "profiles-SECRET", "profiles-best-SECRET",
			"child-SECRET", "child-item-SECRET", "child-chosen-SECRET", "grandchild-SECRET",
		},
	},
	{
		name:    "oneof: a planned message",
		typ:     "redactfx.v1.Everything",
		text:    `name: "c" chosen { title: "ch" secret: "chosen-SECRET" notes: "n" }`,
		secrets: []string{"chosen-SECRET"},
	},
	{
		name:    "oneof: a message without a plan",
		typ:     "redactfx.v1.Everything",
		text:    `name: "h" hidden { anything: "hidden-SECRET" }`,
		secrets: []string{"hidden-SECRET"},
	},
	{
		name: "oneof: an empty planned message is still set",
		typ:  "redactfx.v1.Everything",
		text: `chosen { }`,
	},
	{
		name: "an empty message",
		typ:  "redactfx.v1.Everything",
	},
	{
		name:    "a type without a plan: nothing",
		typ:     "redactfx.v1.Opaque",
		text:    `anything: "noplan-SECRET"`,
		secrets: []string{"noplan-SECRET"},
	},
	{
		name:    "an unknown field at the top",
		typ:     "redactfx.v1.Login",
		text:    `user: "u"`,
		raw:     bytesField(99, []byte("unknown-SECRET-top")),
		secrets: []string{"unknown-SECRET-top"},
	},
	{
		name: "an unknown field in a nested message",
		typ:  "redactfx.v1.Everything",
		text: `name: "n"`,
		raw: bytesField(3, append(bytesField(1, []byte("x")),
			bytesField(50, []byte("unknown-SECRET-nested"))...)),
		secrets: []string{"unknown-SECRET-nested"},
	},
	{
		name: "proto2: a group and an extension",
		typ:  "redactfx.v1.Legacy",
		text: `name: "l" secret: "legacy-SECRET" Block { text: "t" hidden: "group-SECRET" } numbers: [1, 2]
[redactfx.v1.ext_secret]: "ext-SECRET"`,
		secrets: []string{"legacy-SECRET", "group-SECRET", "ext-SECRET"},
	},
	{
		name: "plain well-known types, zero values set",
		typ:  "redactfx.v1.Everything",
		text: `at { seconds: 1 } label { value: "" } took { nanos: 1 } maybe: 0`,
	},
	{
		name: "map entries with zero keys and values",
		typ:  "redactfx.v1.Everything",
		text: `tags { key: "" value: "" } by_key { key: "" value { } } opaque_by_id { key: 0 value { } }`,
	},
}

type vectorFile struct {
	Cases []vectorCase `json:"cases"`
}

type vectorCase struct {
	Name string `json:"name"`
	// Type is the message's full name.
	Type string `json:"type"`
	// Input is the message's encoding (base64): unknown fields and an
	// extension included.
	Input string `json:"input"`
	// Want is Append's output (base64); empty for a type without a plan.
	Want string `json:"want"`
	// Secrets are byte strings the input carries and no body may.
	Secrets []string `json:"secrets"`
}

// vectorFiles compiles the fixture protos: the set as descriptors.binpb
// holds it (every import ahead of its importer) and the registries.
func vectorFiles(t *testing.T) ([]byte, *protoregistry.Files, *dynamicpb.Types) {
	t.Helper()
	c := protocompile.Compiler{Resolver: protocompile.WithStandardImports(&protocompile.SourceResolver{
		ImportPaths: []string{vectorsDir},
	})}
	compiled, err := c.Compile(context.Background(), vectorProtos...)
	if err != nil {
		t.Fatal(err)
	}
	set := &descriptorpb.FileDescriptorSet{}
	files := &protoregistry.Files{}
	seen := map[string]bool{}
	var add func(fd protoreflect.FileDescriptor)
	add = func(fd protoreflect.FileDescriptor) {
		if seen[fd.Path()] {
			return
		}
		seen[fd.Path()] = true
		for i := 0; i < fd.Imports().Len(); i++ {
			add(fd.Imports().Get(i).FileDescriptor)
		}
		set.File = append(set.File, protodesc.ToFileDescriptorProto(fd))
		if err := files.RegisterFile(fd); err != nil {
			t.Fatal(err)
		}
	}
	for _, fd := range compiled {
		add(fd)
	}
	raw, err := proto.MarshalOptions{Deterministic: true}.Marshal(set)
	if err != nil {
		t.Fatal(err)
	}
	return raw, files, dynamicpb.NewTypes(files)
}

func vectorPlans(t *testing.T) *Set {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(vectorsDir, "plans.json"))
	if err != nil {
		t.Fatal(err)
	}
	var f struct {
		Plans map[string][]protowire.Number `json:"plans"`
	}
	if err := json.Unmarshal(raw, &f); err != nil {
		t.Fatal(err)
	}
	plans := map[string]Plan{}
	for name, skip := range f.Plans {
		plans[name] = Plan{Skip: skip}
	}
	return NewSet(plans)
}

func vectorMessage(t *testing.T, types *dynamicpb.Types, name string) *dynamicpb.Message {
	t.Helper()
	mt, err := types.FindMessageByName(protoreflect.FullName(name))
	if err != nil {
		t.Fatal(err)
	}
	return dynamicpb.NewMessage(mt.Descriptor())
}

func decodeVector(t *testing.T, types *dynamicpb.Types, name string, b []byte) *dynamicpb.Message {
	t.Helper()
	m := vectorMessage(t, types, name)
	if err := (proto.UnmarshalOptions{Resolver: types}).Unmarshal(b, m); err != nil {
		t.Fatalf("%s does not decode: %v", name, err)
	}
	return m
}

func buildVectors(t *testing.T, set *Set, types *dynamicpb.Types) []vectorCase {
	t.Helper()
	var out []vectorCase
	for _, s := range vectorSpecs {
		m := vectorMessage(t, types, s.typ)
		if err := (prototext.UnmarshalOptions{Resolver: types}).Unmarshal([]byte(s.text), m); err != nil {
			t.Fatalf("%s: %v", s.name, err)
		}
		in, err := proto.MarshalOptions{Deterministic: true}.Marshal(m)
		if err != nil {
			t.Fatal(err)
		}
		in = append(in, s.raw...)
		// The message as a recorder holds it: decoded from the wire, its
		// unknown fields and extension with it.
		want, _, err := set.Append(nil, decodeVector(t, types, s.typ, in), 0)
		if err != nil && !errors.Is(err, ErrNoPlan) {
			t.Fatalf("%s: %v", s.name, err)
		}
		for _, sec := range s.secrets {
			if !bytes.Contains(in, []byte(sec)) {
				t.Fatalf("%s: the input does not carry %q: the case proves nothing", s.name, sec)
			}
			if bytes.Contains(want, []byte(sec)) {
				t.Fatalf("%s: Append wrote %q", s.name, sec)
			}
		}
		secrets := s.secrets
		if secrets == nil {
			secrets = []string{}
		}
		out = append(out, vectorCase{
			Name:    s.name,
			Type:    s.typ,
			Input:   base64.StdEncoding.EncodeToString(in),
			Want:    base64.StdEncoding.EncodeToString(want),
			Secrets: secrets,
		})
	}
	return out
}

func TestVectors(t *testing.T) {
	desc, _, types := vectorFiles(t)
	set := vectorPlans(t)
	cases := buildVectors(t, set, types)
	descPath := filepath.Join(vectorsDir, "descriptors.binpb")
	vecPath := filepath.Join(vectorsDir, "vectors.json")

	if os.Getenv("W17_REDACT_VECTORS_UPDATE") == "1" {
		body, err := json.MarshalIndent(vectorFile{Cases: cases}, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(descPath, desc, 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(vecPath, append(body, '\n'), 0o644); err != nil {
			t.Fatal(err)
		}
		return
	}

	committed, err := os.ReadFile(descPath)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(committed, desc) {
		t.Fatal("testdata/redact/descriptors.binpb is not what the fixture protos compile to: rerun with W17_REDACT_VECTORS_UPDATE=1")
	}
	raw, err := os.ReadFile(vecPath)
	if err != nil {
		t.Fatal(err)
	}
	var f vectorFile
	if err := json.Unmarshal(raw, &f); err != nil {
		t.Fatal(err)
	}
	if len(f.Cases) != len(cases) {
		t.Fatalf("vectors.json has %d cases, the specs %d: rerun with W17_REDACT_VECTORS_UPDATE=1", len(f.Cases), len(cases))
	}
	for i, got := range f.Cases {
		w := cases[i]
		if got.Name != w.Name || got.Type != w.Type || got.Input != w.Input {
			t.Fatalf("case %d (%s) is stale: rerun with W17_REDACT_VECTORS_UPDATE=1", i, w.Name)
		}
		gotWant, err := base64.StdEncoding.DecodeString(got.Want)
		if err != nil {
			t.Fatal(err)
		}
		fresh, _ := base64.StdEncoding.DecodeString(w.Want)
		if len(gotWant) == 0 || len(fresh) == 0 {
			if len(gotWant) != len(fresh) {
				t.Fatalf("%s: want %x, Append now writes %x", w.Name, gotWant, fresh)
			}
			continue
		}
		if a, b := decodeVector(t, types, w.Type, gotWant), decodeVector(t, types, w.Type, fresh); !proto.Equal(a, b) {
			t.Fatalf("%s: want %v, Append now writes %v", w.Name, a, b)
		}
	}
}
