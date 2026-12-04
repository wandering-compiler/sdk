package migratecli

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/wandering-compiler/sdk/go/tooling/migrate"
)

// A fetch interrupted between its writes must never leave artefacts without
// the replaced list that guards them: `apply --migrations` over such a
// directory has no list, and a head the console replaced is then refused only
// when the ids alone can tell. A list naming a migration not written yet is
// harmless (nothing applies it). So the list goes first — here the artefact
// write fails, and the list must already be on disk.
func TestRunFetch_WritesTheReplacedListBeforeTheFirstArtefact(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	_, lockB, opts, out, _, _ := seedReplacedFirstHead(t, ctx)

	dir := filepath.Join(t.TempDir(), "migB")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	// The connection's directory cannot be created: the artefact write fails.
	if err := os.WriteFile(filepath.Join(dir, "main"), []byte("not a directory"), 0o644); err != nil {
		t.Fatal(err)
	}
	out.Reset()
	if err := Main(ctx, []string{"fetch", "--lock", lockB, "--migrations", dir}, opts); err == nil {
		t.Fatalf("fetch over an unwritable connection directory succeeded\n%s", out.String())
	}
	if _, err := os.Stat(filepath.Join(dir, migrate.ReplacedFileName)); err != nil {
		t.Fatalf("the fetch writes artefacts before the replaced list that guards them, so an interrupted fetch leaves them unguarded: %v", err)
	}
}
