package principal_test

import (
	"context"
	"testing"

	"google.golang.org/grpc/metadata"

	"github.com/wandering-compiler/sdk/go/internal/callmeta"
	"github.com/wandering-compiler/sdk/go/internal/callmeta/callmetatest"
	"github.com/wandering-compiler/sdk/go/lib/principal"
)

func TestEntryOfMethod(t *testing.T) {
	for in, want := range map[string]string{
		"/app.expense.ExpenseMutation/SubmitExpense": "app.expense.ExpenseMutation.SubmitExpense",
		"app.expense.ExpenseMutation.SubmitExpense":  "app.expense.ExpenseMutation.SubmitExpense",
		"/app.Svc/":  "",
		"//Method":   "",
		"":           "",
	} {
		if got := principal.EntryOfMethod(in); got != want {
			t.Errorf("EntryOfMethod(%q) = %q, want %q", in, got, want)
		}
	}
	if got := principal.EntryOfSubscriber("app.S.On"); got != "subscriber:app.S.On" {
		t.Errorf("EntryOfSubscriber = %q", got)
	}
	if got := principal.EntryOfSchedule("app.S.Sweep"); got != "schedule:app.S.Sweep" {
		t.Errorf("EntryOfSchedule = %q", got)
	}
}

// The entry a trusted tier received is what EntryIn reads; none, or two
// values, is in no list.
func TestEntryIn(t *testing.T) {
	in := func(kv ...string) context.Context {
		return callmetatest.NewIncomingContext(context.Background(), metadata.Pairs(kv...))
	}
	if principal.EntryIn(in(), "a.S.M") {
		t.Error("no entry is in a list")
	}
	if !principal.EntryIn(in(principal.EntryKey, "a.S.M"), "x.S.M", "a.S.M") {
		t.Error("a stamped entry is not in its list")
	}
	if principal.EntryIn(in(principal.EntryKey, "a.S.M", principal.EntryKey, "x.S.M"), "a.S.M") {
		t.Error("two entries admitted")
	}
	if principal.EntryIn(in(principal.EntryKey, "subscriber:a.S.M"), "a.S.M") {
		t.Error("a subscriber's entry admitted as the method's")
	}
	if principal.EntryIn(in(principal.EntryKey, ""), "") {
		t.Error("an empty entry admitted")
	}
}

// A client cannot state an entry: a public edge's parse drops it.
func TestEntry_ClientCopyNeverSurvivesTheEdge(t *testing.T) {
	m := callmeta.ParseUntrusted(metadata.Pairs(principal.EntryKey, "a.S.M"))
	if v := m.Lookup(principal.EntryKey); len(v) != 0 {
		t.Errorf("an untrusted parse kept the client's entry: %v", v)
	}
	if !principal.IsEdgeReservedKey(principal.EntryKey) {
		t.Error("x-w17-entry is not edge-reserved")
	}
}

// Stamped where the call is served, the entry reaches every hop after it
// unchanged (the relay of the principal) and replaces whatever either side
// held before.
func TestWithEntry_RelayedWithThePrincipal(t *testing.T) {
	ctx := callmetatest.NewIncomingContext(context.Background(), metadata.Pairs("x-w17-user", "env", principal.EntryKey, "old.S.M"))
	ctx = callmetatest.AppendToOutgoingContext(ctx, principal.EntryKey, "stale.S.M")
	ctx = principal.WithEntry(ctx, "app.S.M")
	if got := principal.Entry(ctx); got != "app.S.M" {
		t.Fatalf("Entry = %q, want app.S.M", got)
	}
	out, _ := callmetatest.FromOutgoingContext(principal.ForwardToOutgoing(ctx))
	if got := out.Get(principal.EntryKey); len(got) != 1 || got[0] != "app.S.M" {
		t.Errorf("relayed entry = %v, want [app.S.M]", got)
	}
	if got := out.Get("x-w17-user"); len(got) != 1 || got[0] != "env" {
		t.Errorf("the principal was not relayed beside it: %v", got)
	}
	// What one hop delivers to its callee, the next hop relays on.
	hop := callmetatest.NewIncomingContext(context.Background(), out)
	if got := principal.Entry(hop); got != "app.S.M" {
		t.Errorf("the next tier reads %q, want app.S.M", got)
	}
}

// The CLI's entry lives on its outgoing side only (its principal does):
// the command's method, or its schedule's on a scheduled run.
func TestWithOperatorEntry(t *testing.T) {
	ctx := principal.WithOperatorEntry(context.Background(), "app.S.Sweep")
	out, _ := callmetatest.FromOutgoingContext(ctx)
	if got := out.Get(principal.EntryKey); len(got) != 1 || got[0] != "app.S.Sweep" {
		t.Errorf("person's run: %v", got)
	}
	if _, ok := callmetatest.FromIncomingContext(ctx); ok {
		t.Error("the operator's entry reached the incoming side")
	}
	sched := callmetatest.AppendToOutgoingContext(context.Background(), principal.KindKey, principal.KindSchedule)
	out, _ = callmetatest.FromOutgoingContext(principal.WithOperatorEntry(sched, "app.S.Sweep"))
	if got := out.Get(principal.EntryKey); len(got) != 1 || got[0] != "schedule:app.S.Sweep" {
		t.Errorf("scheduled run: %v", got)
	}
}
