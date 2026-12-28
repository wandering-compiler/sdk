package protojsonx

import (
	"strings"
	"testing"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/types/known/emptypb"
)

// unknownNested is a JSON object whose one key, unknown to every message,
// holds a list nested depth deep.
func unknownNested(depth int) []byte {
	return []byte(`{"w17_unknown":` + strings.Repeat("[", depth) + strings.Repeat("]", depth) + `}`)
}

// Every decoder that may step over a value it does not keep bounds how deep
// that value nests (W17-ABUSE-03 / W17-INPUT-02 "nesting depth"):
//
//   - protojson's skip of an unknown field (DiscardUnknown, the decode of an
//     egress answer and of a w17.time rewrite) walks the value iteratively —
//     no Go stack per level — and refuses it past its RecursionLimit
//     (protowire.DefaultRecursionLimit, 10000). This pins that behaviour of
//     the pinned google.golang.org/protobuf: a release that dropped the
//     bound would fail here, not in production.
//   - the strict input check (CheckInput / CheckFormInput) walks iteratively
//     too and stops at maxScanDepth; a body nested deeper is no JSON to
//     encoding/json, so the check leaves it to the decoder, which refuses
//     it by the bound above (restgw's TestUnmarshalProto_DeepUnknownValue
//     pins the whole path).
//
// So no depth guard is needed in front of the decode: each walk is bounded
// already, and a 1 MiB body cannot nest deeper than the limits anyway.
func TestUnknownFieldSkipIsDepthBounded(t *testing.T) {
	opts := protojson.UnmarshalOptions{DiscardUnknown: true}
	if err := opts.Unmarshal(unknownNested(9000), &emptypb.Empty{}); err != nil {
		t.Fatalf("an unknown value nested 9000 deep (inside the limit) was refused: %v", err)
	}
	err := opts.Unmarshal(unknownNested(10001), &emptypb.Empty{})
	if err == nil || !strings.Contains(err.Error(), "recursion depth") {
		t.Fatalf("an unknown value nested past protojson's recursion limit: %v, want the depth refusal", err)
	}

	desc := (&emptypb.Empty{}).ProtoReflect().Descriptor()
	// Inside the scan's depth the unknown key is refused (strict) or
	// stepped over (form) without the walk failing.
	if err := CheckInput(unknownNested(maxScanDepth-1), desc, nil); err == nil {
		t.Error("the strict check accepted an unknown key")
	}
	if err := CheckFormInput(unknownNested(maxScanDepth-1), desc, nil); err != nil {
		t.Errorf("the form check refused an unknown key it should leave to the decoder: %v", err)
	}
}
