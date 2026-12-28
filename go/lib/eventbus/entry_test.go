package eventbus_test

import (
	"context"
	"testing"

	"google.golang.org/grpc/metadata"

	"github.com/wandering-compiler/sdk/go/internal/callmeta/callmetatest"
	"github.com/wandering-compiler/sdk/go/lib/eventbus"
	"github.com/wandering-compiler/sdk/go/lib/principal"
)

// The emitting call's entry never rides an event, and never reaches a
// subscriber: each delivery carries its own subscription's entry.
func TestSubscriberEntry_NeverTheEmitters(t *testing.T) {
	if !eventbus.ReservedMetadataKey(principal.EntryKey) {
		t.Fatal("x-w17-entry is not reserved from an envelope")
	}
	emit := callmetatest.NewIncomingContext(context.Background(), metadata.Pairs("x-w17-user", "env", principal.EntryKey, "app.Svc.Emit"))
	md := eventbus.MetadataFromContext(emit)
	if _, ok := md[principal.EntryKey]; ok {
		t.Errorf("the envelope carries the emitter's entry: %v", md)
	}
	if md["x-w17-user"] != "env" {
		t.Errorf("the principal did not ride the envelope: %v", md)
	}
	// An envelope persisted before the emit side dropped it.
	ctx := eventbus.RestoreMetadata(context.Background(), map[string]string{"x-w17-user": "env", principal.EntryKey: "app.Svc.Emit"})
	if got := principal.Entry(ctx); got != "" {
		t.Errorf("a restored delivery carries the entry %q", got)
	}
	ctx = eventbus.WithSubscriberEntry(ctx, "app.Svc.OnEvent")
	if got := principal.Entry(ctx); got != "subscriber:app.Svc.OnEvent" {
		t.Errorf("handler entry = %q", got)
	}
	out, _ := callmetatest.FromOutgoingContext(principal.ForwardToOutgoing(ctx))
	if got := out.Get(principal.EntryKey); len(got) != 1 || got[0] != "subscriber:app.Svc.OnEvent" {
		t.Errorf("the handler's calls carry %v", got)
	}
}
