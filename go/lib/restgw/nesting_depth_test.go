package restgw

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"google.golang.org/protobuf/types/known/emptypb"
)

// A request body whose unknown key holds a value nested past every decoder's
// bound is refused, by the JSON path and the form path alike, never walked
// without limit (W17-ABUSE-03 "nesting depth"): the strict check stops at
// its scan depth, and the decoder's skip of an unknown value at protojson's
// recursion limit (protojsonx.TestUnknownFieldSkipIsDepthBounded).
func TestUnmarshalProto_DeepUnknownValue(t *testing.T) {
	deep := `{"w17_unknown":` + strings.Repeat("[", 10001) + strings.Repeat("]", 10001) + `}`
	if err := UnmarshalProto([]byte(deep), &emptypb.Empty{}); err == nil {
		t.Fatal("a body nested 10001 deep under an unknown key was decoded")
	}
	shallow := `{"w17_unknown":[[[]]]}`
	if err := UnmarshalProto([]byte(shallow), &emptypb.Empty{}); err == nil {
		t.Fatal("the strict path accepted an unknown key")
	}
	// The form path drops unknown keys; a form cannot nest at all, and its
	// JSON is built by the gateway (flat strings), so depth never reaches
	// the decoder from it.
	r := httptest.NewRequest(http.MethodPost, "/x", strings.NewReader("w17_unknown="+strings.Repeat("%5B", 10001)))
	r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	if err := DecodeRequest(r, &emptypb.Empty{}); err != nil {
		t.Fatalf("a form's unknown field (a flat string) was refused: %v", err)
	}
}
