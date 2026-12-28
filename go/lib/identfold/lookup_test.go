package identfold

import "testing"

// A lookup binds the value an identifier column holds for every spelling of
// it — the same fold the write path stores.
func TestLookup_FoldsLikeTheWritePath(t *testing.T) {
	for _, tc := range []struct{ in, want string }{
		{"alice", "alice"},
		{"ALICE", "alice"},
		{"Ａlice", "alice"},
		{"al" + zwsp + "ice", "alice"},
		{"  Alice ", "alice"},
		{"", ""},
	} {
		if got := Lookup(tc.in); got != tc.want {
			t.Errorf("Lookup(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

// A value made only of invisible code points is bound as sent: folded to ""
// it would find a row stored empty, which no write of that value could have
// produced (the write path refuses it).
func TestLookup_AValueThatFoldsToNothingIsBoundAsSent(t *testing.T) {
	for _, in := range []string{zwsp, zwsp + zwj, "   "} {
		if got := Lookup(in); got != in {
			t.Errorf("Lookup(%q) = %q, want it as sent", in, got)
		}
	}
}

func TestLookupPtr(t *testing.T) {
	if LookupPtr(nil) != nil {
		t.Fatal("nil must stay nil (SQL NULL)")
	}
	canon := "alice"
	if got := LookupPtr(&canon); got != &canon {
		t.Errorf("a canonical value must come back as the same pointer")
	}
	mixed := "ALICE"
	got := LookupPtr(&mixed)
	if got == nil || *got != "alice" {
		t.Fatalf("LookupPtr(ALICE) = %v, want alice", got)
	}
	if mixed != "ALICE" {
		t.Errorf("the caller's value was modified: %q", mixed)
	}
}

func TestLookupAll(t *testing.T) {
	in := []string{"alice", "BOB", "Ｃarol"}
	got := LookupAll(in)
	want := []string{"alice", "bob", "carol"}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("LookupAll = %q, want %q", got, want)
		}
	}
	if in[1] != "BOB" || in[2] != "Ｃarol" {
		t.Errorf("the caller's list was modified: %q", in)
	}
	canon := []string{"alice", "bob"}
	if out := LookupAll(canon); &out[0] != &canon[0] {
		t.Errorf("a canonical list must come back as is")
	}
	if LookupAll(nil) != nil {
		t.Errorf("nil list must stay nil")
	}
}

// The common case — a lookup by an already canonical ASCII value — costs
// nothing.
func TestLookup_CanonicalASCIIDoesNotAllocate(t *testing.T) {
	s := "alice@example.com"
	list := []string{"alice", "bob"}
	if n := testing.AllocsPerRun(100, func() {
		_ = Lookup(s)
		_ = LookupPtr(&s)
		_ = LookupAll(list)
	}); n != 0 {
		t.Fatalf("%v allocations", n)
	}
}
