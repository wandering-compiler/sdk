package eventbus_test

import (
	"testing"

	"google.golang.org/grpc/metadata"

	"github.com/wandering-compiler/sdk/go/lib/eventbus"
)

// MetadataEntry is the envelope filter per key: MetadataFromMD over a
// lower-case md is it over every key, and it never carries a reserved key.
func TestMetadataEntry_IsTheEnvelopeFilter(t *testing.T) {
	md := metadata.MD{
		"x-w17-user": {"first", "second"}, "w17-language": {"cs", " "}, "authorization": {"Bearer s"},
		"w17-tx-id": {"tx"}, "x-api-key": {"k"}, "x-none": {}, "x-request-id": {"a", "b"},
	}
	if !eventbus.MetadataIsLower(md) || eventbus.MetadataIsLower(metadata.MD{"X-W17-User": {"u"}}) {
		t.Fatal("MetadataIsLower")
	}
	flat := eventbus.MetadataFromMD(md)
	n := 0
	for k, vs := range md {
		v, ok := eventbus.MetadataEntry(k, vs)
		if ok && eventbus.ReservedMetadataKey(k) {
			t.Fatalf("reserved %q carried", k)
		}
		if got, in := flat[k]; in != ok || got != v {
			t.Fatalf("%q: entry (%q, %v), map (%q, %v)", k, v, ok, got, in)
		}
		if ok {
			n++
		}
	}
	if n != len(flat) || flat["x-w17-user"] != "first" || flat["w17-language"] != "cs" || flat["x-request-id"] != "b" {
		t.Fatalf("map %v", flat)
	}
}
