package i18n

import "testing"

// A backslash survives the `.po` round trip: marshal, read back, merge.
func TestMarshalPO_BackslashRoundTrips(t *testing.T) {
	for _, s := range []string{`a \{ b \}`, `c:\path`, `back\\two`, `end\`, "plain"} {
		po, err := MarshalPO("cs", []POEntry{{Msgid: `id \{x\}`, Msgstr: s}, {Msgid: `fuzzy \{y\}`, Msgstr: s, Fuzzy: true}})
		if err != nil {
			t.Fatal(err)
		}
		got := ""
		found := false
		for _, e := range EntriesFromPO(po) {
			if e.Msgid == `id \{x\}` {
				got, found = e.Msgstr, true
			}
		}
		if !found || got != s {
			t.Errorf("%q came back %q (found %v):\n%s", s, got, found, po)
		}
		if !fuzzyIDs(po)[`fuzzy \{y\}`] {
			t.Errorf("%q lost its fuzzy flag:\n%s", s, po)
		}
		merged, err := MergePO(po, "cs", []string{`id \{x\}`, `fuzzy \{y\}`})
		if err != nil {
			t.Fatal(err)
		}
		for _, e := range EntriesFromPO(merged) {
			if e.Msgid == `id \{x\}` && e.Msgstr != s {
				t.Errorf("merge: %q came back %q", s, e.Msgstr)
			}
		}
	}
}
