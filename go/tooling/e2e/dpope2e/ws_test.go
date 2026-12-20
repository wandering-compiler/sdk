package dpope2e_test

import (
	"context"
	"errors"
	"net/http"
	"testing"

	"github.com/wandering-compiler/sdk/go/tooling/e2e/dpope2e"
	"github.com/wandering-compiler/sdk/go/tooling/e2e/runner"
)

// A WebSocket handshake on a device-bound surface carries the token as DPoP
// with a proof by the key that minted it; without the signer the same token
// is refused at the handshake.
func TestDPoP_WebSocketHandshakeIsSigned(t *testing.T) {
	g := newDPoPGateway(t)
	signer := dpope2e.New()
	rest := runner.NewRESTCaller(g.URL, nil).WithSigner(signer)
	out, err := rest.Call(context.Background(), runner.Endpoint{Ref: "auth.SignIn", Transport: "rest", HTTPMethod: "POST", PathTemplate: "/signin", Mint: true},
		map[string]any{"email": "alice"}, "", nil, "", nil)
	if err != nil {
		t.Fatal(err)
	}
	tok, _ := out["token"].(string)
	ws := runner.NewWSCaller(g.URL, nil).WithSigner(signer)
	res, err := ws.Exchange(context.Background(), "/ws", tok, "", nil, runner.WSExchange{MaxFrames: 1})
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Frames) != 1 || res.Frames[0]["jkt"] != out["jkt"] {
		t.Fatalf("handshake signed by %v, want %v", res.Frames, out["jkt"])
	}
	_, err = runner.NewWSCaller(g.URL, nil).Exchange(context.Background(), "/ws", tok, "", nil, runner.WSExchange{MaxFrames: 1})
	var ce *runner.CallError
	if !errors.As(err, &ce) || ce.Status != http.StatusUnauthorized {
		t.Fatalf("unsigned handshake: %v", err)
	}
}
