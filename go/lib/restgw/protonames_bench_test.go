package restgw

import (
	"testing"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/types/dynamicpb"

	"github.com/wandering-compiler/sdk/go/lib/protojsonx"
)

// The proto-name check runs on every JSON body whose message tree has a
// field with a lowerCamel JSON name — nearly every message — so its cost
// is measured beside the protojson decode it guards. An eight-field,
// ~220-byte body: Mixed carries upper-case letters in its values (the walk
// runs), Lower none (the byte pre-filter skips the walk).
var (
	protoNamesBodyMixed = []byte(`{"user_name":"Ann Smith","count":42,"big":"9007199254740993","flag":true,"kind":1,"tags":["Alpha","beta","Gamma"],"child":{"child_note":"Hello World, Again","child_n":7},"attrs":{"Color":"Red","size":"XL","Mode":"Fast"}}`)
	protoNamesBodyLower = []byte(`{"user_name":"ann smith","count":42,"big":"9007199254740993","flag":true,"kind":1,"tags":["alpha","beta","gamma"],"child":{"child_note":"hello world, again","child_n":7},"attrs":{"color":"red","size":"xl","mode":"fast"}}`)
)

func benchmarkCheckProtoNames(b *testing.B, body []byte) {
	desc := jsonInputReq(b).Messages().ByName("Req")
	if !protojsonx.HasAnyJSONName(desc) {
		b.Fatal("Req has lowerCamel names: the check must run")
	}
	b.ReportAllocs()
	b.SetBytes(int64(len(body)))
	for b.Loop() {
		if err := protojsonx.CheckProtoNames(body, desc, aliasFor); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkCheckProtoNames_Mixed(b *testing.B) { benchmarkCheckProtoNames(b, protoNamesBodyMixed) }
func BenchmarkCheckProtoNames_Lower(b *testing.B) { benchmarkCheckProtoNames(b, protoNamesBodyLower) }

// BenchmarkProtojsonUnmarshal is the decode the check guards, for scale.
func BenchmarkProtojsonUnmarshal(b *testing.B) {
	desc := jsonInputReq(b).Messages().ByName("Req")
	opts := protojson.UnmarshalOptions{DiscardUnknown: true}
	b.ReportAllocs()
	b.SetBytes(int64(len(protoNamesBodyMixed)))
	for b.Loop() {
		m := dynamicpb.NewMessage(desc)
		if err := opts.Unmarshal(protoNamesBodyMixed, m); err != nil {
			b.Fatal(err)
		}
	}
}
