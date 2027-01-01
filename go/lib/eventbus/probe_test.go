package eventbus_test

import (
	"context"
	"testing"

	"github.com/wandering-compiler/sdk/go/lib/configtype"
	_ "github.com/wandering-compiler/sdk/go/lib/eventbus"
)

func TestProbeNATS(t *testing.T) {
	url := startEmbeddedNATS(t)
	s := configtype.Spec{Type: configtype.DSN, Kind: configtype.KindBus}
	res, ok, err := configtype.RunProbe(context.Background(), s, configtype.ProbeRequest{DSN: url})
	if err != nil || !ok || res.Note != "connected" {
		t.Fatalf("%+v %v %v", res, ok, err)
	}
	_, _, err = configtype.RunProbe(context.Background(), s, configtype.ProbeRequest{DSN: "nats://127.0.0.1:1"})
	if !configtype.IsTransient(err) {
		t.Fatalf("no broker: %v, want a transient error", err)
	}
}
