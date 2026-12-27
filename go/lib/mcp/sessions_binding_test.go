package mcp

import (
	"context"
	"net/http"
	"strings"
	"testing"
	"time"
)

// mcpDo sends one request to the MCP endpoint with the given headers.
func mcpDo(t *testing.T, ctx context.Context, method, addr, session, body string, h map[string]string) *http.Response {
	t.Helper()
	req, _ := http.NewRequestWithContext(ctx, method, "http://"+addr+EndpointPath, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	if session != "" {
		req.Header.Set("Mcp-Session-Id", session)
	}
	for k, v := range h {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	return resp
}

// A session id is bound to the credential of the initialize that opened it
// (MCP security best practices, session hijacking): a request naming the
// session with another credential — or with none — is answered 404, as on a
// session that does not exist, for every method. The other caller can neither
// call on it, nor open its notification stream, nor end it; the owner's
// requests keep working throughout.
func TestServeStreamableHTTP_SessionBoundToItsCredential(t *testing.T) {
	s := NewServer("t", "1", nil)
	addr := serveHTTP(t, s)
	ctx := context.Background()
	owner := map[string]string{"Authorization": "Bearer token-of-a"}
	other := map[string]string{"Authorization": "Bearer token-of-b"}
	ping := `{"jsonrpc":"2.0","id":2,"method":"ping"}`

	resp := mcpDo(t, ctx, http.MethodPost, addr, "", initializeBody, owner)
	_ = resp.Body.Close()
	id := resp.Header.Get("Mcp-Session-Id")
	if resp.StatusCode != http.StatusOK || id == "" {
		t.Fatalf("initialize: %d session=%q", resp.StatusCode, id)
	}
	ok := func(what string) {
		t.Helper()
		r := mcpDo(t, ctx, http.MethodPost, addr, id, ping, owner)
		_ = r.Body.Close()
		if r.StatusCode != http.StatusOK {
			t.Fatalf("%s: the owner's ping answered %d, want 200", what, r.StatusCode)
		}
	}
	ok("before")

	for _, c := range []struct {
		name, method, body string
		h                  map[string]string
	}{
		{"another bearer's call", http.MethodPost, ping, other},
		{"a call with no credential", http.MethodPost, ping, nil},
		{"a cookie in the bearer's place", http.MethodPost, ping, map[string]string{"Cookie": "s=1"}},
		{"an API key in the bearer's place", http.MethodPost, ping, map[string]string{"X-Api-Key": "k"}},
		{"another bearer's DELETE", http.MethodDelete, "", other},
	} {
		r := mcpDo(t, ctx, c.method, addr, id, c.body, c.h)
		_ = r.Body.Close()
		if r.StatusCode != http.StatusNotFound {
			t.Errorf("%s on the session: %d, want 404", c.name, r.StatusCode)
		}
	}

	// Another bearer's notification stream is refused too (not held open).
	sctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	r := mcpDo(t, sctx, http.MethodGet, addr, id, "", other)
	_ = r.Body.Close()
	if r.StatusCode != http.StatusNotFound {
		t.Errorf("another bearer's GET stream: %d, want 404", r.StatusCode)
	}

	// The session survived every foreign request.
	ok("after")
	if n := syncMapLen(t, s.inner, "sessions"); n != 1 {
		t.Fatalf("%d sessions registered, want the owner's 1", n)
	}
	// And its owner can still end it.
	r = mcpDo(t, ctx, http.MethodDelete, addr, id, "", owner)
	_ = r.Body.Close()
	if r.StatusCode != http.StatusOK {
		t.Fatalf("the owner's DELETE: %d", r.StatusCode)
	}
}

// The fingerprint reads the stable credential headers only: a fresh DPoP
// proof per request does not change it, and the digest keeps no credential.
func TestCredentialFingerprint(t *testing.T) {
	a := http.Header{"Authorization": {"DPoP tok"}, "Dpop": {"proof-1"}}
	b := http.Header{"Authorization": {"DPoP tok"}, "Dpop": {"proof-2"}}
	if credentialFingerprint(a) != credentialFingerprint(b) {
		t.Error("a new DPoP proof changed the fingerprint")
	}
	if credentialFingerprint(a) == credentialFingerprint(http.Header{"Authorization": {"DPoP other"}}) {
		t.Error("two tokens share a fingerprint")
	}
	if credentialFingerprint(http.Header{"Authorization": {"x"}}) == credentialFingerprint(http.Header{"Cookie": {"x"}}) {
		t.Error("the same value in another header shares a fingerprint")
	}
	if credentialFingerprint(http.Header{}) == credentialFingerprint(http.Header{"Authorization": {""}}) {
		t.Error("an empty Authorization header reads as none")
	}
}

// What a session is bound to: the token or API key; a cookie only when it is
// the request's sole credential.
func TestCredentialFingerprint_WhatCounts(t *testing.T) {
	fp := func(kv ...string) credFingerprint {
		h := http.Header{}
		for i := 0; i < len(kv); i += 2 {
			h.Add(kv[i], kv[i+1])
		}
		return credentialFingerprint(h)
	}
	for name, c := range map[string]struct {
		a, b credFingerprint
		same bool
	}{
		"two API keys":               {fp("X-Api-Key", "a"), fp("X-Api-Key", "b"), false},
		"an API key and none":        {fp("X-Api-Key", "a"), fp(), false},
		"two bearers":                {fp("Authorization", "a"), fp("Authorization", "b"), false},
		"one value, two headers":     {fp("Authorization", "a"), fp("X-Api-Key", "a"), false},
		"two cookies":                {fp("Cookie", "s=1"), fp("Cookie", "s=2"), false},
		"a bearer, a cookie added":   {fp("Authorization", "a"), fp("Authorization", "a", "Cookie", "lb=1"), true},
		"an API key, a cookie turns": {fp("X-Api-Key", "a", "Cookie", "lb=1"), fp("X-Api-Key", "a", "Cookie", "lb=2"), true},
	} {
		if (c.a == c.b) != c.same {
			t.Errorf("%s: same fingerprint = %t, want %t", name, c.a == c.b, c.same)
		}
	}
}
