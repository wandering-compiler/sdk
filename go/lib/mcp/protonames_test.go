package mcp

import (
	"errors"
	"testing"

	"github.com/wandering-compiler/sdk/go/lib/protojsonx"
	w17pb "github.com/wandering-compiler/sdk/go/pb/w17"
)

// Tool arguments take proto field names, like every w17 JSON input: a
// lowerCamel key is refused with the proto name to use, and a key that names
// nothing is refused too.
func TestUnmarshalProto_ProtoNamesOnly(t *testing.T) {
	ok := &w17pb.Field{}
	if err := unmarshalProto([]byte(`{"rest_alias":"x"}`), ok); err != nil {
		t.Fatalf("proto names: %v", err)
	}
	if ok.GetRestAlias() != "x" {
		t.Fatalf("decoded %v", ok)
	}
	var jn *protojsonx.JSONNameError
	err := unmarshalProto([]byte(`{"restAlias":"x"}`), &w17pb.Field{})
	if want := `unknown field "restAlias": use "rest_alias"`; !errors.As(err, &jn) || err.Error() != want {
		t.Errorf("err %v, want %q", err, want)
	}
	// Strict, as on every surface: an unknown key is refused, not dropped.
	var ie *protojsonx.InputError
	err = unmarshalProto([]byte(`{"rest_alias":"x","nope_field":1}`), &w17pb.Field{})
	if !errors.As(err, &ie) || ie.Code != protojsonx.CodeUnknownField || ie.Field != "nope_field" {
		t.Errorf("unknown key: %v, want UNKNOWN_FIELD nope_field", err)
	}
}
