package reqmeta_test

import (
	"reflect"
	"testing"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/structpb"

	"github.com/wandering-compiler/sdk/go/lib/reqmeta"
)

// A Principal is immutable BY ITS TYPE: every field is unexported (no code
// outside the SDK can name, set or take the address of one) and of a kind
// that holds no shared mutable memory — strings, which the language never
// lets anyone write through, and a bool held by value. A field of any other
// kind (a slice, a map, a pointer, an interface) could alias memory a holder
// writes into, and the auth cache, which hands one Principal to every
// concurrent request of a credential, would be unsafe again; this test fails
// before that can ship.
func TestPrincipal_ImmutableByType(t *testing.T) {
	typ := reflect.TypeFor[reqmeta.Principal]()
	if typ.Kind() != reflect.Struct {
		t.Fatalf("Principal is a %v, want a struct value", typ.Kind())
	}
	for i := range typ.NumField() {
		f := typ.Field(i)
		if f.IsExported() {
			t.Errorf("field %s is exported: a holder could rewrite it", f.Name)
		}
		switch f.Type.Kind() {
		case reflect.String, reflect.Bool:
		default:
			t.Errorf("field %s is a %v: it may alias memory a holder can write", f.Name, f.Type.Kind())
		}
	}
	// No method hands out the bytes themselves: Bytes is a fresh copy every
	// call, so writing into it reaches neither the principal nor another
	// caller's copy.
	raw := protowire.AppendString(protowire.AppendTag(nil, 2, protowire.BytesType), "u-1")
	p := reqmeta.PrincipalFromBytes(raw)
	raw[len(raw)-1] = 'X' // the caller's buffer is its own after the call
	a, b := p.Bytes(), p.Bytes()
	a[len(a)-1] = 'Y'
	if p.UserID() != "u-1" || string(b) != p.Raw() || p.Raw()[len(p.Raw())-1] != '1' {
		t.Fatalf("a write reached the principal: user %q raw %q copy %q", p.UserID(), p.Raw(), b)
	}
}

func TestPrincipal_Constructors(t *testing.T) {
	if p := reqmeta.PrincipalFromBytes(nil); p.OK() || p.Raw() != "" || p.Bytes() != nil || p.UserID() != "" {
		t.Fatalf("empty bytes: %+v", p)
	}
	msg, _ := structpb.NewStruct(map[string]any{"k": "v"})
	p, err := reqmeta.MarshalPrincipal(msg)
	if err != nil || !p.OK() {
		t.Fatalf("MarshalPrincipal: %v %v", p.OK(), err)
	}
	var back structpb.Struct
	if err := proto.Unmarshal(p.Bytes(), &back); err != nil || back.GetFields()["k"].GetStringValue() != "v" {
		t.Fatalf("round trip: %v %v", &back, err)
	}
	if p, err := reqmeta.MarshalPrincipal(&structpb.Struct{}); err != nil || p.OK() {
		t.Fatalf("an empty message is no principal: %v %v", p.OK(), err)
	}
}
