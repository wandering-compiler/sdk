package runner

import (
	"context"
	"errors"
	"testing"
	"time"

	"google.golang.org/grpc/metadata"
)

// OpenStream sends one message on a stream with the credential as metadata
// and returns the first answer, or the status the stream ended with as a
// CallError.
func TestRPCCallerOpenStream(t *testing.T) {
	addr, desc := rpcServer(t)
	c, err := NewRPCCaller(addr, desc)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	ctx := context.Background()
	out, err := c.OpenStream(ctx, getOrder, map[string]any{"id": "o-1"}, "tok", map[string]string{"W17-Org": "acme"}, "")
	if err != nil {
		t.Fatal(err)
	}
	if out["id"] != "o-1" || out["customer_name"] != "Bearer tok|acme" {
		t.Fatalf("first message %v", out)
	}
	out, err = c.OpenStream(ctx, getOrder, map[string]any{"id": "o-2"}, "tok", nil, "Bearer forged")
	if err != nil || out["customer_name"] != "Bearer forged|" {
		t.Fatalf("credential: %v, %v", out, err)
	}
	_, err = c.OpenStream(ctx, getOrder, map[string]any{"id": "missing"}, "tok", nil, "")
	var ce *CallError
	if !errors.As(err, &ce) || ce.Code != "NOT_FOUND" {
		t.Fatalf("refused stream: %v", err)
	}
}

// HoldStream admits a stream with the metadata as sent and keeps it until
// Close; a server that ends it on its own is seen (Gone); a refusal is the
// CallError.
func TestRPCCallerHoldStream(t *testing.T) {
	addr, desc := rpcServer(t)
	c, err := NewRPCCaller(addr, desc)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	ctx := context.Background()
	h, err := c.HoldStream(ctx, getOrder, map[string]any{"id": "o-1"}, metadata.Pairs("authorization", "DPoP tok", "dpop", "proof"))
	if err != nil {
		t.Fatal(err)
	}
	// The test server answers one message and ends the stream.
	deadline := time.Now().Add(5 * time.Second)
	for !h.Gone() {
		if time.Now().After(deadline) {
			t.Fatal("a stream the server ended is not seen as gone")
		}
		time.Sleep(10 * time.Millisecond)
	}
	h.Close()
	h.Close()
	// A stream the server keeps open is held until Close.
	h, err = c.HoldStream(ctx, getOrder, map[string]any{"id": "held"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(200 * time.Millisecond)
	if h.Gone() {
		t.Fatal("a stream the server keeps open is seen as gone")
	}
	h.Close()
	h, err = c.HoldStream(ctx, getOrder, map[string]any{"id": "missing"}, nil)
	var ce *CallError
	if !errors.As(err, &ce) || ce.Code != "NOT_FOUND" || h == nil || !h.Gone() {
		t.Fatalf("refused stream: %v %+v", err, h)
	}
}
