package mcp

import (
	"errors"
	"testing"

	"github.com/wandering-compiler/sdk/go/lib/protojsonx"
	w17pb "github.com/wandering-compiler/sdk/go/pb/w17"
)

// Tool arguments take proto field names, like every w17 JSON input: a
// lowerCamel key is refused with the proto name to use; a key that names
// nothing is still discarded.
func TestUnmarshalProto_ProtoNamesOnly(t *testing.T) {
	ok := &w17pb.Field{}
	if err := unmarshalProto([]byte(`{"rest_alias":"x","nope_field":1}`), ok); err != nil {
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
}
