package i18nextract

import (
	"bytes"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
)

// The shared extractor fixtures live at the root of the SDK repository, beside
// the four languages that read them: testdata/i18nextract/<case>/ holds the
// same handler in every language (src/*.go, *.py, *.ts, *.rs, the sentences on
// the same lines), want.json the catalog every extractor must write and
// warnings.txt the `path:line` of every sentence it must refuse to guess. In
// both, EXT stands for the language's file extension.
const fixturesDir = "../../../testdata/i18nextract"

// FixtureCases lists the case directories, for the language tests to share.
func fixtureCases(t *testing.T) []string {
	t.Helper()
	entries, err := os.ReadDir(fixturesDir)
	if err != nil {
		t.Fatalf("read fixtures: %v", err)
	}
	var out []string
	for _, e := range entries {
		if e.IsDir() {
			out = append(out, e.Name())
		}
	}
	if len(out) == 0 {
		t.Fatal("no extractor fixtures")
	}
	return out
}

func TestSharedFixtures_Go(t *testing.T) {
	for _, c := range fixtureCases(t) {
		t.Run(c, func(t *testing.T) {
			root := filepath.Join(fixturesDir, c)
			var files []File
			err := filepath.WalkDir(root, func(p string, d os.DirEntry, err error) error {
				if err != nil || d.IsDir() || !strings.HasSuffix(p, ".go") {
					return err
				}
				body, rerr := os.ReadFile(p)
				if rerr != nil {
					return rerr
				}
				rel, _ := filepath.Rel(root, p)
				files = append(files, File{Path: filepath.ToSlash(rel), Contents: body})
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
			res := Harvest(files)
			got, err := MarshalCatalog(res.Messages)
			if err != nil {
				t.Fatal(err)
			}
			want, err := os.ReadFile(filepath.Join(root, "want.json"))
			if err != nil {
				t.Fatal(err)
			}
			want = bytes.ReplaceAll(want, []byte(".EXT:"), []byte(".go:"))
			if !bytes.Equal(got, want) {
				t.Errorf("catalog differs from want.json\n--- got\n%s--- want\n%s", got, want)
			}
			var gotWarn []string
			for _, w := range res.Warnings {
				parts := strings.SplitN(w, ":", 3)
				gotWarn = append(gotWarn, parts[0]+":"+parts[1])
			}
			sort.Strings(gotWarn)
			wantWarn := readWarnings(t, filepath.Join(root, "warnings.txt"), "go")
			if strings.Join(gotWarn, "\n") != strings.Join(wantWarn, "\n") {
				t.Errorf("warnings = %q, want %q", gotWarn, wantWarn)
			}
		})
	}
}

func readWarnings(t *testing.T, path, ext string) []string {
	t.Helper()
	body, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, l := range strings.Split(string(body), "\n") {
		if l = strings.TrimSpace(l); l != "" {
			out = append(out, strings.ReplaceAll(l, ".EXT:", "."+ext+":"))
		}
	}
	sort.Strings(out)
	return out
}
