package goprojection

import (
	"go/parser"
	"go/token"
	"reflect"
	"testing"

	"github.com/wandering-compiler/sdk/go/tooling/i18nextract"
)

// A Msgids file is read by the same harvest as a Go handler's projection, and
// yields exactly its sentences.
func TestMsgids_HarvestReadsItsSentences(t *testing.T) {
	in := []string{"Zebra {x}.", "Apple \"quoted\"\n", "Zebra {x}.", " "}
	f, ok := Msgids("w17/msgids/domains/billing/python.go", "msgids", in)
	if !ok {
		t.Fatal("no file for two sentences")
	}
	if _, err := parser.ParseFile(token.NewFileSet(), f.Path, f.Contents, 0); err != nil {
		t.Fatalf("not Go: %v\n%s", err, f.Contents)
	}
	res := i18nextract.Harvest([]i18nextract.File{f})
	want := []string{"Apple \"quoted\"\n", "Zebra {x}."}
	if got := res.ByDomain["billing"]; !reflect.DeepEqual(got, want) {
		t.Errorf("harvest = %q, want %q", got, want)
	}
	again, _ := Msgids(f.Path, "msgids", []string{"Zebra {x}.", "Apple \"quoted\"\n"})
	if string(again.Contents) != string(f.Contents) {
		t.Error("the same sentences in another order are different bytes")
	}
}

func TestMsgids_NoSentencesNoFile(t *testing.T) {
	if _, ok := Msgids("x.go", "x", []string{"", "  "}); ok {
		t.Error("a file with no sentences")
	}
}
