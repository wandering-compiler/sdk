package callmeta

import (
	"testing"

	"google.golang.org/protobuf/encoding/protowire"
)

// permission_ids = 1 by contract: packed (what proto3 writes) and unpacked
// (what an older encoder may write) both read; anything that does not parse
// holds nothing.
func TestPrincipalHasPermission(t *testing.T) {
	packed := protowire.AppendTag(nil, 1, protowire.BytesType)
	var ids []byte
	for _, v := range []uint64{3, 70, 129} {
		ids = protowire.AppendVarint(ids, v)
	}
	packed = protowire.AppendBytes(packed, ids)
	packed = append(packed, authResp("u-1")...)

	unpacked := authResp("u-2")
	for _, v := range []uint64{5, 9} {
		unpacked = protowire.AppendTag(unpacked, 1, protowire.VarintType)
		unpacked = protowire.AppendVarint(unpacked, v)
	}

	cases := []struct {
		name string
		raw  []byte
		id   int32
		want bool
	}{
		{"packed hit", packed, 70, true},
		{"packed last", packed, 129, true},
		{"packed miss", packed, 4, false},
		{"unpacked hit", unpacked, 9, true},
		{"unpacked miss", unpacked, 3, false},
		{"no ids", authResp("u-3"), 1, false},
		{"zero id never held", packed, 0, false},
		{"negative id never held", packed, -1, false},
		{"truncated", packed[:3], 3, false},
		{"wrong wire type", append(protowire.AppendTag(nil, 1, protowire.Fixed32Type), 3, 0, 0, 0), 3, false},
	}
	for _, c := range cases {
		if got := PrincipalFromBytes(c.raw).HasPermission(c.id); got != c.want {
			t.Errorf("%s: HasPermission(%d) = %v, want %v", c.name, c.id, got, c.want)
		}
	}
	if (Principal{}).HasPermission(3) {
		t.Error("no principal holds a permission")
	}
}
