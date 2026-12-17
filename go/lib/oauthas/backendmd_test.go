package oauthas

// What a Backend call sends the auth plugin: the caller's address, its user
// agent and a verified proof's key, as the generated adapter
// (src/rest/oauth_server.go) wrote them by hand before BackendContext built
// them through lib/reqmd. Old against new on every endpoint, pinned key by
// key, no reserved key from the request, and the allocations of one token
// call's metadata.

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"strings"
	"testing"

	"google.golang.org/grpc/metadata"

	"github.com/wandering-compiler/sdk/go/core/tracectx"
	"github.com/wandering-compiler/sdk/go/internal/callmeta/callmetatest"
	"github.com/wandering-compiler/sdk/go/lib/reqmd"
)

// handMadeContext is the generated adapter's requestContext before 0.4: the
// differential's reference.
func handMadeContext(ctx context.Context, clientAddr, userAgent, thumbprint string) context.Context {
	md := metadata.MD{}
	if clientAddr != "" {
		md.Set("x-forwarded-for", clientAddr)
	}
	if userAgent != "" {
		md.Set("x-forwarded-user-agent", userAgent)
	}
	if thumbprint != "" {
		md.Set("x-w17-dpop-jkt", thumbprint)
	}
	return callmetatest.NewOutgoingContext(ctx, md)
}

// mdBackend adapts the endpoints to their backend calls as the generated
// adapter does, recording each call's outgoing metadata built both ways.
type mdBackend struct {
	fakeBackend
	old, new map[string]metadata.MD
}

func (b *mdBackend) record(name string, ctx context.Context, addr, ua, jkt string) {
	b.old[name], _ = callmetatest.FromOutgoingContext(handMadeContext(ctx, addr, ua, jkt))
	b.new[name], _ = callmetatest.FromOutgoingContext(BackendContext(ctx, addr, ua, jkt))
}

func (b *mdBackend) Register(ctx context.Context, md ClientMetadata, addr string) (RegisteredClient, error) {
	b.record("register", ctx, addr, "", "")
	return b.fakeBackend.Register(ctx, md, addr)
}

func (b *mdBackend) Authorize(ctx context.Context, req AuthorizeRequest) (AuthorizeResult, error) {
	b.record("authorize", ctx, req.ClientAddr, "", "")
	return b.fakeBackend.Authorize(ctx, req)
}

func (b *mdBackend) Token(ctx context.Context, req TokenRequest) (TokenResponse, error) {
	b.record("token", ctx, req.ClientAddr, req.UserAgent, req.DPoPThumbprint)
	return b.fakeBackend.Token(ctx, req)
}

func (b *mdBackend) Revoke(ctx context.Context, token, hint, clientID, addr string) error {
	b.record("revoke", ctx, addr, "", "")
	return b.fakeBackend.Revoke(ctx, token, hint, clientID, addr)
}

// hostile sets, on a request, every reserved key a client could try to slip
// to the backend as a header.
func hostile(r *http.Request) *http.Request {
	for _, k := range []string{"X-W17-User", "X-W17-Scope-Org_id", "W17-Label-Org", "X-W17-Dpop-Jkt", "X-W17-Device", "Traceparent", "W17-Origins"} {
		r.Header.Set(k, "forged")
	}
	r.Header.Set("User-Agent", "agent/1")
	r.RemoteAddr = "203.0.113.7:4711"
	return r
}

func TestBackendContext_WireIdentity(t *testing.T) {
	b := &mdBackend{fakeBackend: fakeBackend{settings: Settings{DynamicRegistration: true}}, old: map[string]metadata.MD{}, new: map[string]metadata.MD{}}
	h := mount(t, Config{DPoP: func(*http.Request) (string, string, error) { return "thumb", "", nil }}, b)

	reg := hostile(mustReq(t, http.MethodPost, RegisterPath, `{"redirect_uris":["https://c.example/cb"]}`))
	reg.Header.Set("Content-Type", "application/json")
	if w := do(h, reg); w.Code != http.StatusCreated {
		t.Fatalf("register: %d %s", w.Code, w.Body)
	}
	q := url.Values{"response_type": {"code"}, "client_id": {"c-1"}, "redirect_uri": {"https://c.example/cb"},
		"code_challenge": {"x"}, "code_challenge_method": {"S256"}, "state": {"s"}}
	if w := do(h, hostile(mustReq(t, http.MethodGet, AuthorizePath+"?"+q.Encode(), ""))); w.Code != http.StatusFound {
		t.Fatalf("authorize: %d %s", w.Code, w.Body)
	}
	tok := hostile(form(TokenPath, url.Values{"grant_type": {"authorization_code"}, "code": {"c"}, "code_verifier": {"v"}, "client_id": {"c-1"}}))
	tok.Header.Set("DPoP", "proof")
	if w := do(h, tok); w.Code != http.StatusOK {
		t.Fatalf("token: %d %s", w.Code, w.Body)
	}
	if w := do(h, hostile(form(RevokePath, url.Values{"token": {"t"}, "client_id": {"c-1"}}))); w.Code != http.StatusOK {
		t.Fatalf("revoke: %d %s", w.Code, w.Body)
	}

	addr := metadata.MD{"x-forwarded-for": {"203.0.113.7"}}
	pinned := map[string]metadata.MD{
		"register":  addr,
		"authorize": addr,
		"token":     {"x-forwarded-for": {"203.0.113.7"}, "x-forwarded-user-agent": {"agent/1"}, "x-w17-dpop-jkt": {"thumb"}},
		"revoke":    addr,
	}
	for name, want := range pinned {
		if !reflect.DeepEqual(b.old[name], want) {
			t.Errorf("%s: the reference sent %v, pinned %v", name, b.old[name], want)
		}
		if !reflect.DeepEqual(b.new[name], b.old[name]) {
			t.Errorf("%s: sent %v, before %v", name, b.new[name], b.old[name])
		}
	}
}

func mustReq(t *testing.T, method, target, body string) *http.Request {
	t.Helper()
	var rd io.Reader
	if body != "" {
		rd = strings.NewReader(body)
	}
	return httptest.NewRequest(method, target, rd)
}

// Every empty value is left out, and nothing at all is the context with no
// keys on the wire, as before.
func TestBackendContext_EmptyValues(t *testing.T) {
	for _, c := range [][3]string{{"", "", ""}, {"a", "", ""}, {"", "u", ""}, {"", "", "j"}, {"a", "u", "j"}} {
		old, _ := callmetatest.FromOutgoingContext(handMadeContext(context.Background(), c[0], c[1], c[2]))
		got, _ := callmetatest.FromOutgoingContext(BackendContext(context.Background(), c[0], c[1], c[2]))
		if len(old) != len(got) || (len(old) > 0 && !reflect.DeepEqual(old, got)) {
			t.Errorf("%q: sent %v, before %v", c, got, old)
		}
	}
}

// The endpoints run outside the API chain: a trace on the context is the
// gRPC client's to propagate (its stats handler makes the call's span), and
// the build writes no call-scoped key of its own — as before. Two calls
// made with one context carry what each was given, nothing of the other's.
func TestBackendContext_NoCallScopedKeysOutsideTheChain(t *testing.T) {
	tr, _ := tracectx.Parse("00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01")
	ctx := tracectx.NewContext(context.Background(), tr)
	a, _ := callmetatest.FromOutgoingContext(BackendContext(ctx, "a", "", ""))
	b, _ := callmetatest.FromOutgoingContext(BackendContext(ctx, "b", "ua", ""))
	if len(a) != 1 || a.Get("x-forwarded-for")[0] != "a" || a.Get(reqmd.TraceparentKey) != nil {
		t.Errorf("first call: %v", a)
	}
	if len(b) != 2 || b.Get("x-forwarded-for")[0] != "b" {
		t.Errorf("second call: %v", b)
	}
	if _, ok := callmetatest.FromOutgoingContext(ctx); ok {
		t.Error("the caller's context was written")
	}
}

// Under a request that keeps its metadata in lib/reqmd (were the endpoints
// ever mounted inside the chain), a call carries the request's pairs and
// the call-scoped keys in front of its own, as every gateway call does.
func TestBackendContext_UnderTheLibrary(t *testing.T) {
	tr, _ := tracectx.Parse("00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01")
	ctx := reqmd.Begin(tracectx.NewContext(context.Background(), tr))
	reqmd.Set(ctx, "x-w17-audience", "client")
	got, _ := callmetatest.FromOutgoingContext(BackendContext(ctx, "a", "", ""))
	want := metadata.MD{"x-w17-audience": {"client"}, "x-forwarded-for": {"a"}, reqmd.TraceparentKey: {tr.Traceparent()}}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("sent %v, want %v", got, want)
	}
}

// One token call's metadata (address, user agent, proof key): allocations
// of the hand-made build and of BackendContext.
func TestBackendContext_Allocs(t *testing.T) {
	if raceEnabled {
		t.Skip("the race detector's instrumentation allocates")
	}
	ctx := context.Background()
	before := testing.AllocsPerRun(1000, func() { _ = handMadeContext(ctx, "203.0.113.7", "agent/1", "thumb") })
	after := testing.AllocsPerRun(1000, func() { _ = BackendContext(ctx, "203.0.113.7", "agent/1", "thumb") })
	t.Logf("one token call's metadata: %v -> %v allocs", before, after)
	if after > 5 {
		t.Errorf("one token call's metadata: %v allocs, ceiling 5", after)
	}
}
