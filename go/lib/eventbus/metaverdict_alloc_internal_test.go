//go:build !race

package eventbus

import "testing"

// A cached lookup allocates nothing.
func TestMetadataVerdict_LookupDoesNotAllocate(t *testing.T) {
	vs := []string{"v"}
	MetadataEntry("x-w17-scope-org_id", vs)
	if n := testing.AllocsPerRun(100, func() {
		MetadataEntry("x-w17-user", vs)
		MetadataEntry("x-w17-scope-org_id", vs)
		MetadataEntry("authorization", vs)
	}); n != 0 {
		t.Fatalf("%v allocations", n)
	}
}
