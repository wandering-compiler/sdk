package sysevents

import (
	"context"
	"testing"
)

func TestOpen_OffOrNoBroker(t *testing.T) {
	t.Setenv(EnvEnabled, "off")
	r, closeFn, err := Open("svc", OriginStorage, StreamOptions{NatsDSN: "nats://unreachable:1"})
	if err != nil || r != nil || closeFn(context.Background()) != nil {
		t.Fatal("off: no recorder, no broker dialed")
	}
	t.Setenv(EnvEnabled, "on")
	r, closeFn, err = Open("svc", OriginStorage, StreamOptions{})
	if err != nil || r != nil || closeFn(context.Background()) != nil {
		t.Fatal("no DSN: no recorder")
	}
	if b, err := OpenStream(StreamOptions{}); b != nil || err != nil {
		t.Fatal("no DSN: no stream")
	}
}
