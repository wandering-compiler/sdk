package secret

import (
	"bytes"
	"log/slog"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

// countAgeWarnings swaps the once-per-process warning for a counter for the
// test's duration.
func countAgeWarnings(t *testing.T) *int {
	t.Helper()
	n := 0
	prev := warnAgeDeprecated
	warnAgeDeprecated = func() { n++ }
	t.Cleanup(func() { warnAgeDeprecated = prev })
	return &n
}

// The age path is deprecated in w17 0.3 (the console is the only source of
// secret values): a present .secrets.age is still read, and W17_SECRETS_MODE=age
// still means what it did, but either one warns — before a strict boot fails,
// so the refusal still names the replacement. A project that never used age
// hears nothing.
func TestResolver_AgePathWarnsDeprecation(t *testing.T) {
	dir := t.TempDir()
	ageFile := filepath.Join(dir, ".secrets.age")
	writeFile(t, ageFile, "not decrypted: no key")

	cases := []struct {
		name string
		cfg  resolverConfig
		want int
	}{
		{"auto, no age file", resolverConfig{Mode: "auto", AgeFile: filepath.Join(dir, "absent.age")}, 0},
		{"plain, age file present", resolverConfig{Mode: "plain", AgeFile: ageFile}, 0},
		{"auto, age file present", resolverConfig{Mode: "auto", AgeFile: ageFile}, 1},
		{"strict age, no key", resolverConfig{Mode: "age", AgeFile: ageFile}, 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			n := countAgeWarnings(t)
			_, _ = newResolverFrom(tc.cfg)
			if *n != tc.want {
				t.Errorf("deprecation warnings = %d, want %d", *n, tc.want)
			}
		})
	}
}

// The default warning goes through slog, once however many resolvers boot
// builds, and names the console flow that replaces the age path.
func TestAgeDeprecation_OnceAndNamesTheConsole(t *testing.T) {
	var buf bytes.Buffer
	prevLogger := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, nil)))
	prevWarn := warnAgeDeprecated
	warnAgeDeprecated = sync.OnceFunc(func() { slog.Warn(AgeDeprecation) })
	t.Cleanup(func() { slog.SetDefault(prevLogger); warnAgeDeprecated = prevWarn })

	for range 3 {
		_, _ = newResolverFrom(resolverConfig{Mode: "age"})
	}
	out := buf.String()
	if c := strings.Count(out, "level=WARN"); c != 1 {
		t.Fatalf("logged %d warnings, want 1:\n%s", c, out)
	}
	for _, want := range []string{"deprecated", "w17ctl secrets set", "w17ctl secrets fetch", "0.4"} {
		if !strings.Contains(out, want) {
			t.Errorf("warning does not mention %q:\n%s", want, out)
		}
	}
}
