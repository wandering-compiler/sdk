package runner

import (
	"context"
	"errors"
	"testing"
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
