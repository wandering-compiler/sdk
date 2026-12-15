package redact

import (
	"bytes"
	"math/rand/v2"
	"testing"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/dynamicpb"
)

// decoded is b decoded as md.
func decoded(t testing.TB, md protoreflect.MessageDescriptor, b []byte) *dynamicpb.Message {
	t.Helper()
	m := dynamicpb.NewMessage(md)
	if err := proto.Unmarshal(b, m); err != nil {
		t.Fatalf("decode: %v", err)
	}
	return m
}

// clean is sample without anything Append leaves out: what Verbatim admits.
func clean(t testing.TB, d msgs) *dynamicpb.Message {
	m := sample(t, d)
	m.SetUnknown(nil)
	for _, n := range []protoreflect.Name{"password", "extra", "opaque"} {
		m.Clear(d.req.Fields().ByName(n))
	}
	items := m.Get(d.req.Fields().ByName("items")).List()
	for i := 0; i < items.Len(); i++ {
		it := items.Get(i).Message()
		it.Clear(d.item.Fields().ByName("secret"))
	}
	prof := m.Get(d.req.Fields().ByName("profile")).Message()
	prof.Clear(d.profile.Fields().ByName("token"))
	prof.Get(d.profile.Fields().ByName("best")).Message().Clear(d.item.Fields().ByName("secret"))
	return m
}

// The differential property, over many shapes: whenever Verbatim admits a
// message, its full encoding decodes to exactly what Append writes — and a
// message holding a decoy (a skipped, denied, unplanned or unknown value) is
// never admitted.
func TestVerbatim_EquivalentToAppend(t *testing.T) {
	d := descs(t)
	s := testSet()
	rng := rand.New(rand.NewPCG(1, 2))
	admitted, refused := 0, 0
	for i := range 3000 {
		m := sample(t, d)
		if i%2 == 0 {
			m = clean(t, d)
		}
		// Clear a random subset of the top-level fields and of the nested ones.
		fields := d.req.Fields()
		for j := 0; j < fields.Len(); j++ {
			if rng.IntN(3) == 0 {
				m.Clear(fields.Get(j))
			}
		}
		if rng.IntN(2) == 0 {
			m.SetUnknown(nil)
		}
		if m.Has(fields.ByName("items")) {
			items := m.Get(fields.ByName("items")).List()
			for k := 0; k < items.Len(); k++ {
				if rng.IntN(2) == 0 {
					items.Get(k).Message().Clear(d.item.Fields().ByName("secret"))
				}
			}
		}
		if m.Has(fields.ByName("profile")) {
			prof := m.Get(fields.ByName("profile")).Message()
			if rng.IntN(2) == 0 {
				prof.Clear(d.profile.Fields().ByName("token"))
			}
			if rng.IntN(2) == 0 {
				prof.Clear(d.profile.Fields().ByName("best"))
			} else if prof.Has(d.profile.Fields().ByName("best")) && rng.IntN(2) == 0 {
				prof.Get(d.profile.Fields().ByName("best")).Message().Clear(d.item.Fields().ByName("secret"))
			}
		}
		full, err := proto.Marshal(m)
		if err != nil {
			t.Fatal(err)
		}
		red, _, err := s.Append(nil, m, 0)
		if err != nil {
			t.Fatal(err)
		}
		if !s.Verbatim(m) {
			refused++
			continue
		}
		admitted++
		if bytes.Contains(full, []byte("DECOY")) {
			t.Fatalf("admitted a message whose encoding carries a decoy: %q", full)
		}
		if got, want := decoded(t, d.req, full), decoded(t, d.req, red); !proto.Equal(got, want) {
			t.Fatalf("admitted, but the full encoding decodes to\n%v\nwhere Append's decodes to\n%v", got, want)
		}
	}
	if admitted < 100 || refused < 100 {
		t.Fatalf("admitted %d, refused %d: the shapes do not cover both sides", admitted, refused)
	}
}

// Each thing Append leaves out, set alone on an otherwise clean message,
// refuses it; set empty (unset, for an implicit-presence field), it does not.
func TestVerbatim_EachLeftOutValueRefuses(t *testing.T) {
	d := descs(t)
	s := testSet()
	if !s.Verbatim(clean(t, d)) {
		t.Fatal("the clean message is refused")
	}
	cases := map[string]func(m *dynamicpb.Message){
		"skipped field": func(m *dynamicpb.Message) { set(m, "password", protoreflect.ValueOfString("x")) },
		"skipped in a list element": func(m *dynamicpb.Message) {
			set(m.Get(d.req.Fields().ByName("items")).List().Get(0).Message().(*dynamicpb.Message), "secret", protoreflect.ValueOfString("x"))
		},
		"skipped in a nested message": func(m *dynamicpb.Message) {
			set(m.Get(d.req.Fields().ByName("profile")).Message().(*dynamicpb.Message), "token", protoreflect.ValueOfString("x"))
		},
		"skipped two levels down": func(m *dynamicpb.Message) {
			best := m.Get(d.req.Fields().ByName("profile")).Message().Get(d.profile.Fields().ByName("best")).Message()
			set(best.(*dynamicpb.Message), "secret", protoreflect.ValueOfString("x"))
		},
		"Any": func(m *dynamicpb.Message) {
			set(m, "extra", protoreflect.ValueOfMessage(dynamicpb.NewMessage(d.req.Fields().ByName("extra").Message())))
		},
		"unplanned type": func(m *dynamicpb.Message) {
			set(m, "opaque", protoreflect.ValueOfMessage(dynamicpb.NewMessage(d.opaque)))
		},
		"unknown field": func(m *dynamicpb.Message) {
			m.SetUnknown(protowire.AppendVarint(protowire.AppendTag(nil, 99, protowire.VarintType), 1))
		},
		"unknown field nested": func(m *dynamicpb.Message) {
			p := m.Get(d.req.Fields().ByName("profile")).Message()
			p.SetUnknown(protowire.AppendVarint(protowire.AppendTag(nil, 99, protowire.VarintType), 1))
		},
	}
	for name, mutate := range cases {
		m := clean(t, d)
		mutate(m)
		if s.Verbatim(m) {
			t.Errorf("%s: admitted", name)
		}
	}
	// An implicit-presence secret set to "" is unset: nothing to leave out.
	m := clean(t, d)
	set(m, "password", protoreflect.ValueOfString(""))
	if !s.Verbatim(m) {
		t.Error("an empty secret refuses")
	}
}

// A sensitive oneof arm and a sensitive map value: refused when set, admitted
// when the arm is another one or the map is empty.
func TestVerbatim_OneofAndMap(t *testing.T) {
	d := descs(t)
	s := NewSet(map[string]Plan{
		"redacttest.Req":     {Skip: []protowire.Number{8, 5}}, // code (oneof arm), tags (map)
		"redacttest.Item":    {},
		"redacttest.Profile": {},
	})
	m := dynamicpb.NewMessage(d.req)
	set(m, "number", protoreflect.ValueOfInt32(1))
	if !s.Verbatim(m) {
		t.Fatal("another oneof arm refuses")
	}
	set(m, "code", protoreflect.ValueOfString("secret"))
	if s.Verbatim(m) {
		t.Fatal("the sensitive oneof arm is admitted")
	}
	m = dynamicpb.NewMessage(d.req)
	m.Mutable(d.req.Fields().ByName("tags")).Map()
	if !s.Verbatim(m) {
		t.Fatal("an empty sensitive map refuses")
	}
	m.Mutable(d.req.Fields().ByName("tags")).Map().Set(protoreflect.ValueOfString("k").MapKey(), protoreflect.ValueOfString("v"))
	if s.Verbatim(m) {
		t.Fatal("a sensitive map with an entry is admitted")
	}
}

func TestVerbatim_NoPlanAndNil(t *testing.T) {
	d := descs(t)
	s := testSet()
	if s.Verbatim(dynamicpb.NewMessage(d.opaque)) {
		t.Fatal("a type without a plan is admitted")
	}
	if s.Verbatim(nil) || (&Set{}).Verbatim(dynamicpb.NewMessage(d.req)) {
		t.Fatal("nil, or an empty set, admits")
	}
}

// A re-registered plan is heard: what Verbatim derived from the old plans
// goes with them.
func TestVerbatim_FollowsRegister(t *testing.T) {
	d := descs(t)
	s := NewSet(map[string]Plan{"redacttest.Item": {}})
	it := dynamicpb.NewMessage(d.item)
	set(it, "secret", protoreflect.ValueOfString("x"))
	if !s.Verbatim(it) {
		t.Fatal("no field skipped yet: refused")
	}
	s.Register(map[string]Plan{"redacttest.Item": {Skip: []protowire.Number{2}}})
	if s.Verbatim(it) {
		t.Fatal("the new plan skips secret, and it is set: admitted")
	}
}

func TestVerbatim_NoAllocations(t *testing.T) {
	if raceEnabled {
		t.Skip("allocation counts are meaningless under -race")
	}
	d := descs(t)
	m := clean(t, d)
	m.Clear(d.req.Fields().ByName("tags")) // a map's Range takes a closure
	s := testSet()
	if !s.Verbatim(m) {
		t.Fatal("refused")
	}
	if allocs := testing.AllocsPerRun(100, func() { s.Verbatim(m) }); allocs != 0 {
		t.Fatalf("%v allocations per decision, want 0", allocs)
	}
}
