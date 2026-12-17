package i18n

import (
	"context"
	"encoding/json"
	"os"
	"testing"

	"google.golang.org/grpc/metadata"

	"github.com/wandering-compiler/sdk/go/internal/callmeta/callmetatest"
)

// The translation vectors at the root of the SDK repository hold the four
// runtimes (Go, Python, TypeScript, Rust) to the same answers.
func TestSharedVectors(t *testing.T) {
	var v struct {
		DefaultLanguage string `json:"default_language"`
		Cases           []struct {
			Name     string            `json:"name"`
			Language string            `json:"language"`
			Msgid    string            `json:"msgid"`
			Params   map[string]string `json:"params"`
			Want     string            `json:"want"`
		} `json:"cases"`
	}
	body, err := os.ReadFile("../../../testdata/i18n/vectors.json")
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(body, &v); err != nil {
		t.Fatal(err)
	}
	Reset()
	t.Cleanup(Reset)
	SetDefaultLanguage(v.DefaultLanguage)
	// The catalogs hold a fuzzy entry on purpose, which registration reports;
	// what is served is what the cases check.
	langs, err := RegisterFS(os.DirFS("../../../testdata/i18n/catalogs"))
	if len(langs) != 3 {
		t.Fatalf("registered %v (%v), want cs, en and pt_BR", langs, err)
	}
	for _, c := range v.Cases {
		ctx := context.Background()
		if c.Language != "" {
			ctx = callmetatest.NewIncomingContext(ctx, metadata.Pairs(LanguageMetadataKey, c.Language))
		}
		if got := T(ctx, c.Msgid, c.Params); got != c.Want {
			t.Errorf("%s: T(%q, %q) = %q, want %q", c.Name, c.Language, c.Msgid, got, c.Want)
		}
	}
}
