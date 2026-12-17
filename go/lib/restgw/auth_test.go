package restgw_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/wandering-compiler/sdk/go/internal/callmeta/callmetatest"
	"github.com/wandering-compiler/sdk/go/lib/reqmeta"
	"github.com/wandering-compiler/sdk/go/lib/restgw"
)

// (HasPermission tests live with the lock package
// at acllock's TestHasPermission. The
// bitset shape is acllock's concern; restgw stays focused on
// HTTP-level helpers.)

// ClassifyAuthScheme reads the Authorization scheme
// case-insensitively. No header / unrecognised scheme falls
// through to AuthSchemeNone so the token-type router lands on
// the ANY catch-all (when configured) or returns 401.
func TestClassifyAuthScheme(t *testing.T) {
	cases := []struct {
		name   string
		header string
		want   string
	}{
		{"bearer lowercase", "bearer abc.def", restgw.AuthSchemeBearer},
		{"bearer capitalised", "Bearer abc.def", restgw.AuthSchemeBearer},
		{"bearer SHOUT", "BEARER abc.def", restgw.AuthSchemeBearer},
		{"basic", "Basic dXNlcjpwYXNz", restgw.AuthSchemeBasic},
		{"unknown scheme", "Digest abc", restgw.AuthSchemeNone},
		{"no space", "Bearerabc", restgw.AuthSchemeNone},
		{"empty", "", restgw.AuthSchemeNone},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			r := httptest.NewRequest(http.MethodGet, "/", nil)
			if c.header != "" {
				r.Header.Set("Authorization", c.header)
			}
			got := restgw.ClassifyAuthScheme(r)
			if got != c.want {
				t.Errorf("header=%q → %q, want %q", c.header, got, c.want)
			}
		})
	}
}

// WriteForbidden writes 403 PERMISSION_DENIED with the canonical envelope and
// WITHOUT the permission the caller lacked.
//
// The permission name (`tasks.Task#delete`) would put service and method names
// in a browser. It goes to the operator (observx.ReportRefusal); what a caller
// gets is the code plus the catalog's sentence for it.
func TestWriteForbidden(t *testing.T) {
	t.Run("no reason", func(t *testing.T) {
		rec := httptest.NewRecorder()
		restgw.WriteForbidden(rec)
		if rec.Code != http.StatusForbidden {
			t.Errorf("status = %d, want 403", rec.Code)
		}
		body := rec.Body.String()
		if !strings.Contains(body, "PERMISSION_DENIED") {
			t.Errorf("body = %q, want PERMISSION_DENIED", body)
		}
		if !strings.Contains(body, "You do not have access to this.") {
			t.Errorf("body = %q, want the catalog sentence for the code", body)
		}
	})
	t.Run("the permission never reaches the caller", func(t *testing.T) {
		rec := httptest.NewRecorder()
		restgw.WriteForbidden(rec, "tasks.Task#delete")
		body := rec.Body.String()
		for _, leaked := range []string{"tasks.Task#delete", "missing permission"} {
			if strings.Contains(body, leaked) {
				t.Errorf("body carries the operator's copy %q: %s", leaked, body)
			}
		}
		// The envelope must not merely be quiet — it has to say the two
		// things a client acts on, or "no leak" would also be satisfied by
		// an empty body.
		if !strings.Contains(body, "PERMISSION_DENIED") || !strings.Contains(body, "You do not have access to this.") {
			t.Errorf("body = %q, want the code and the catalog sentence", body)
		}
	})
	t.Run("the permission reaches the operator", func(t *testing.T) {
		logged := captureLog(t, func() {
			restgw.WriteForbiddenCtx(context.Background(), httptest.NewRecorder(), "tasks.Task#delete")
		})
		if !strings.Contains(logged, "tasks.Task#delete") {
			t.Errorf("the operator was told nothing about the refusal: %q", logged)
		}
	})
}

// WriteUnauthorized writes 401 UNAUTHENTICATED without naming the credential
// scheme it refused. Same split, same reason as WriteForbidden — and the same
// inverted assertion before it: this test used to require "BEARER" in the body.
func TestWriteUnauthorized(t *testing.T) {
	t.Run("no scheme", func(t *testing.T) {
		rec := httptest.NewRecorder()
		restgw.WriteUnauthorized(rec)
		if rec.Code != http.StatusUnauthorized {
			t.Errorf("status = %d, want 401", rec.Code)
		}
		body := rec.Body.String()
		if !strings.Contains(body, "UNAUTHENTICATED") {
			t.Errorf("body = %q, want UNAUTHENTICATED", body)
		}
		if !strings.Contains(body, "You are not signed in.") {
			t.Errorf("body = %q, want the catalog sentence for the code", body)
		}
	})
	t.Run("the scheme never reaches the caller", func(t *testing.T) {
		rec := httptest.NewRecorder()
		restgw.WriteUnauthorized(rec, "BEARER")
		if body := rec.Body.String(); strings.Contains(body, "BEARER") {
			t.Errorf("body names the refused scheme: %s", body)
		}
	})
	t.Run("the scheme reaches the operator", func(t *testing.T) {
		logged := captureLog(t, func() {
			restgw.WriteUnauthorizedCtx(context.Background(), httptest.NewRecorder(), "BEARER")
		})
		if !strings.Contains(logged, "BEARER") {
			t.Errorf("the operator was told nothing about the refusal: %q", logged)
		}
	})
}

// NoAuth returns the zero principal + nil err. Generators
// wire this when no (w17.http_auth_method) is declared so the
// handler shape stays uniform.
func TestAuth_NoAuth_NilDataNilErr(t *testing.T) {
	fn := restgw.NoAuth()
	r := httptest.NewRequest(http.MethodGet, "/", nil)
	data, err := fn(context.Background(), r)
	if err != nil || data.OK() || data.Raw() != "" {
		t.Errorf("NoAuth returned (%q, %v); want (no principal, nil)", data.Raw(), err)
	}
}

// MakeAuthFunc passes every HTTP header into the
// caller as map<string,string>. Multi-valued headers fold to
// the first value (auth method's body splits if it cares).
type capturingCaller struct {
	resp     proto.Message
	captured map[string]string
}

func (c *capturingCaller) CallAuth(_ context.Context, headers map[string]string) (proto.Message, error) {
	c.captured = headers
	return c.resp, nil
}

func TestAuth_MakeAuthFunc_HeadersForwarded(t *testing.T) {
	caller := &capturingCaller{resp: wrapperspb.String("user-42")}
	fn := restgw.MakeAuthFunc(caller)
	r := httptest.NewRequest(http.MethodGet, "/", nil)
	r.Header.Set("Authorization", "Bearer abc.def.ghi")
	r.Header.Set("Cookie", "session=xyz")
	r.Header.Set("X-Org-Id", "acme")

	data, err := fn(context.Background(), r)
	if err != nil {
		t.Fatalf("AuthFunc: %v", err)
	}
	if len(data.Raw()) == 0 {
		t.Fatal("expected non-empty marshaled AuthResp")
	}
	// Round-trip: bytes unmarshal back into the wrapper.
	var got wrapperspb.StringValue
	if err := proto.Unmarshal(data.Bytes(), &got); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if got.Value != "user-42" {
		t.Errorf("AuthResp Value = %q, want user-42", got.Value)
	}
	// Captured headers carry every key the caller set, lower-cased as
	// every other auth path (MCP, the rpc gateway) hands them over.
	if caller.captured["authorization"] != "Bearer abc.def.ghi" {
		t.Errorf("captured authorization = %q", caller.captured["authorization"])
	}
	if caller.captured["cookie"] != "session=xyz" {
		t.Errorf("captured cookie = %q", caller.captured["cookie"])
	}
	if caller.captured["x-org-id"] != "acme" {
		t.Errorf("captured x-org-id = %q", caller.captured["x-org-id"])
	}
}

// The auth request carries what the CLIENT sent, never a gateway-owned key
// a client forged (x-w17-*, w17-label-*, w17-tx-id, grpcgateway-*): the
// auth method would read a forged principal or host as the gateway's. The
// one gateway-owned key it keeps is the credential slot the gateway fills
// from a URL credential (E7).
func TestAuth_MakeAuthFunc_KeysAreLowerCaseAndReservedFree(t *testing.T) {
	caller := &capturingCaller{resp: wrapperspb.String("u")}
	fn := restgw.MakeAuthFunc(caller)
	r := httptest.NewRequest(http.MethodGet, "/", nil)
	r.Header.Set("Authorization", "Bearer t")
	r.Header.Set("X-W17-User", "forged")
	r.Header.Set("X-W17-Host", "evil.example")
	r.Header.Set("W17-Label-Org_id", "other")
	r.Header.Set("W17-Tx-Id", "tx")
	r.Header.Set("Grpcgateway-Cookie", "c")
	r.Header.Set("Grpc-Metadata-X-W17-User", "forged")
	r.Header.Set(restgw.CredentialMetadataKey, "url-token")
	if _, err := fn(context.Background(), r); err != nil {
		t.Fatal(err)
	}
	want := map[string]string{"authorization": "Bearer t", restgw.CredentialMetadataKey: "url-token"}
	if len(caller.captured) != len(want) {
		t.Fatalf("auth request headers = %v, want exactly %v", caller.captured, want)
	}
	for k, v := range want {
		if caller.captured[k] != v {
			t.Fatalf("auth request headers = %v, want %s=%q", caller.captured, k, v)
		}
	}
}

// Caller error propagates unchanged. The handler-
// side WriteAuthError translates it to the canonical HTTP
// status (this test pins the inner contract; the HTTP-side
// translation is covered by the existing WriteGRPCError
// tests).
type erroringCaller struct{}

func (erroringCaller) CallAuth(_ context.Context, _ map[string]string) (proto.Message, error) {
	return nil, status.Error(codes.Unauthenticated, "bad token")
}

func TestAuth_MakeAuthFunc_ErrorPropagates(t *testing.T) {
	fn := restgw.MakeAuthFunc(erroringCaller{})
	r := httptest.NewRequest(http.MethodGet, "/", nil)
	_, err := fn(context.Background(), r)
	if err == nil {
		t.Fatal("expected error from caller")
	}
	st, ok := status.FromError(err)
	if !ok || st.Code() != codes.Unauthenticated {
		t.Errorf("err code = %v, want Unauthenticated", st.Code())
	}
}

// SetUserMetadata threads marshaled bytes into
// outgoing gRPC metadata under x-w17-user. GetUserMetadata
// recovers the bytes from incoming metadata. Round-trip
// pins the (set → grpc-server-side recover) contract.
func TestAuth_SetGetUserMetadata_RoundTrip(t *testing.T) {
	original := []byte{0x01, 0x02, 0x03, 0xff, 0x00, 0x42}

	// Outgoing side (gateway → backend).
	ctx := restgw.SetUserMetadata(context.Background(), reqmeta.PrincipalFromBytes(original))
	md, ok := callmetatest.FromOutgoingContext(ctx)
	if !ok {
		t.Fatal("outgoing metadata missing after SetUserMetadata")
	}
	vals := md.Get("x-w17-user")
	if len(vals) != 1 {
		t.Fatalf("x-w17-user count = %d, want 1", len(vals))
	}
	// Encoded form is base64 — never contains the raw 0xff
	// or 0x00 bytes that would break gRPC's text metadata.
	if strings.ContainsRune(vals[0], '\x00') {
		t.Errorf("encoded value carries raw NUL byte: %q", vals[0])
	}

	// Incoming side (backend handler) — simulate by building
	// an incoming metadata context from the encoded value.
	in := metadata.New(map[string]string{"x-w17-user": vals[0]})
	got, ok := restgw.GetUserMetadata(callmetatest.NewIncomingContext(context.Background(), in))
	if !ok {
		t.Fatal("GetUserMetadata returned ok=false on populated metadata")
	}
	if string(got) != string(original) {
		t.Errorf("recovered bytes = %v, want %v", got, original)
	}
}

// Nil / empty userData is a no-op — NoAuth path
// flows through SetUserMetadata without polluting metadata.
func TestAuth_SetUserMetadata_NilNoOp(t *testing.T) {
	ctx := restgw.SetUserMetadata(context.Background(), reqmeta.Principal{})
	if md, ok := callmetatest.FromOutgoingContext(ctx); ok {
		if vals := md.Get("x-w17-user"); len(vals) != 0 {
			t.Errorf("nil userData populated metadata: %v", vals)
		}
	}
}

// GetUserMetadata returns (nil, false) on absent
// or undecodable metadata.
func TestAuth_GetUserMetadata_AbsentOrBad(t *testing.T) {
	if _, ok := restgw.GetUserMetadata(context.Background()); ok {
		t.Error("expected ok=false on no incoming metadata")
	}
	in := metadata.New(map[string]string{"x-w17-user": "not-base64-!!!"})
	if _, ok := restgw.GetUserMetadata(callmetatest.NewIncomingContext(context.Background(), in)); ok {
		t.Error("expected ok=false on undecodable base64")
	}
}

// Identical request hits cache after first
// call. Counter on the inner func proves the cache short-
// circuits the upstream RPC.
func TestAuth_CachedAuthFunc_Hit(t *testing.T) {
	var calls int32
	inner := restgw.AuthFunc(func(_ context.Context, _ *http.Request) (reqmeta.Principal, error) {
		atomic.AddInt32(&calls, 1)
		return reqmeta.PrincipalFromBytes([]byte("ok")), nil
	})
	cached := restgw.CachedAuthFunc(inner, 1*time.Minute)
	r := httptest.NewRequest(http.MethodGet, "/", nil)
	r.Header.Set("Authorization", "Bearer abc")

	for i := 0; i < 5; i++ {
		data, err := cached(context.Background(), r)
		if err != nil || data.Raw() != "ok" {
			t.Fatalf("call %d: (%q, %v)", i, data.Raw(), err)
		}
	}
	if got := atomic.LoadInt32(&calls); got != 1 {
		t.Errorf("inner calls = %d, want 1 (cache hits)", got)
	}
}

// Distinct credentials never share a cache
// slot — the hash is keyed on every header → value pair.
func TestAuth_CachedAuthFunc_DistinctHeadersDistinctSlots(t *testing.T) {
	var calls int32
	inner := restgw.AuthFunc(func(_ context.Context, r *http.Request) (reqmeta.Principal, error) {
		atomic.AddInt32(&calls, 1)
		return reqmeta.PrincipalFromBytes([]byte(r.Header.Get("Authorization"))), nil
	})
	cached := restgw.CachedAuthFunc(inner, 1*time.Minute)

	r1 := httptest.NewRequest(http.MethodGet, "/", nil)
	r1.Header.Set("Authorization", "Bearer aaa")
	r2 := httptest.NewRequest(http.MethodGet, "/", nil)
	r2.Header.Set("Authorization", "Bearer bbb")

	d1, _ := cached(context.Background(), r1)
	d2, _ := cached(context.Background(), r2)
	if d1.Raw() != "Bearer aaa" || d2.Raw() != "Bearer bbb" {
		t.Errorf("distinct creds returned same data: %q / %q", d1.Raw(), d2.Raw())
	}
	if got := atomic.LoadInt32(&calls); got != 2 {
		t.Errorf("inner calls = %d, want 2 (distinct slots)", got)
	}
}

// An auth method may trust a credential in a
// header outside the recognized {Authorization, Cookie, X-Api-Key} set
// (e.g. X-Session-Token). Such requests must NEVER share a cache slot —
// otherwise two distinct principals collapse to one key and the second
// is served the first's identity. The cache must be bypassed (inner
// called every time) when no recognized credential header is present.
func TestAuth_CachedAuthFunc_CustomCredentialHeader_NoCrossPrincipal(t *testing.T) {
	var calls int32
	inner := restgw.AuthFunc(func(_ context.Context, r *http.Request) (reqmeta.Principal, error) {
		atomic.AddInt32(&calls, 1)
		return reqmeta.PrincipalFromBytes([]byte(r.Header.Get("X-Session-Token"))), nil
	})
	cached := restgw.CachedAuthFunc(inner, 1*time.Minute)

	r1 := httptest.NewRequest(http.MethodGet, "/", nil)
	r1.Header.Set("X-Session-Token", "principal-A")
	r2 := httptest.NewRequest(http.MethodGet, "/", nil)
	r2.Header.Set("X-Session-Token", "principal-B")

	d1, _ := cached(context.Background(), r1)
	d2, _ := cached(context.Background(), r2)
	if d1.Raw() != "principal-A" || d2.Raw() != "principal-B" {
		t.Errorf("cross-principal cache confusion: A got %q, B got %q", d1.Raw(), d2.Raw())
	}
	// Re-issue A: must still resolve A (not a stale shared slot) — bypass
	// means inner is called every time for custom-header credentials.
	d1again, _ := cached(context.Background(), r1)
	if d1again.Raw() != "principal-A" {
		t.Errorf("re-issued A got %q, want principal-A", d1again.Raw())
	}
	if got := atomic.LoadInt32(&calls); got != 3 {
		t.Errorf("inner calls = %d, want 3 (cache bypassed for custom-header creds)", got)
	}
}

// Zero / negative TTL returns the inner
// AuthFunc unchanged (no caching layer at all).
func TestAuth_CachedAuthFunc_ZeroTTL_Passthrough(t *testing.T) {
	var calls int32
	inner := restgw.AuthFunc(func(_ context.Context, _ *http.Request) (reqmeta.Principal, error) {
		atomic.AddInt32(&calls, 1)
		return reqmeta.PrincipalFromBytes([]byte("ok")), nil
	})
	cached := restgw.CachedAuthFunc(inner, 0)
	r := httptest.NewRequest(http.MethodGet, "/", nil)
	for i := 0; i < 3; i++ {
		_, _ = cached(context.Background(), r)
	}
	if got := atomic.LoadInt32(&calls); got != 3 {
		t.Errorf("inner calls = %d, want 3 (no caching at zero TTL)", got)
	}
}

// Errors are NOT cached — failure path
// re-fires on every retry until success populates the cache.
// First two calls fail, third succeeds + caches; calls 4 and
// 5 hit cache (counter stays at 3).
func TestAuth_CachedAuthFunc_ErrorsNotCached(t *testing.T) {
	var calls int32
	inner := restgw.AuthFunc(func(_ context.Context, _ *http.Request) (reqmeta.Principal, error) {
		n := atomic.AddInt32(&calls, 1)
		if n < 3 {
			return reqmeta.Principal{}, errors.New("transient")
		}
		return reqmeta.PrincipalFromBytes([]byte("ok")), nil
	})
	cached := restgw.CachedAuthFunc(inner, 1*time.Minute)
	r := httptest.NewRequest(http.MethodGet, "/", nil)
	// A recognized credential header makes the request cacheable (a
	// credential-less request now bypasses the cache by design — see
	// TestAuth_CachedAuthFunc_CustomCredentialHeader_NoCrossPrincipal).
	r.Header.Set("Authorization", "Bearer x")

	// Calls 1 + 2 fail, call 3 succeeds + caches.
	_, e1 := cached(context.Background(), r)
	_, e2 := cached(context.Background(), r)
	d3, e3 := cached(context.Background(), r)
	if e1 == nil || e2 == nil {
		t.Errorf("expected first two calls to error: e1=%v e2=%v", e1, e2)
	}
	if e3 != nil || d3.Raw() != "ok" {
		t.Errorf("expected third call to succeed; got (%q, %v)", d3.Raw(), e3)
	}
	if got := atomic.LoadInt32(&calls); got != 3 {
		t.Errorf("inner calls after first success = %d, want 3", got)
	}
	// Calls 4 + 5 hit the cache — counter stays at 3.
	_, _ = cached(context.Background(), r)
	_, _ = cached(context.Background(), r)
	if got := atomic.LoadInt32(&calls); got != 3 {
		t.Errorf("inner calls after cache hits = %d, want 3 (success cached)", got)
	}
}

// TTL expiry evicts the entry.
func TestAuth_CachedAuthFunc_TTLExpiry(t *testing.T) {
	var calls int32
	inner := restgw.AuthFunc(func(_ context.Context, _ *http.Request) (reqmeta.Principal, error) {
		atomic.AddInt32(&calls, 1)
		return reqmeta.PrincipalFromBytes([]byte("ok")), nil
	})
	cached := restgw.CachedAuthFunc(inner, 50*time.Millisecond)
	r := httptest.NewRequest(http.MethodGet, "/", nil)

	_, _ = cached(context.Background(), r)
	time.Sleep(80 * time.Millisecond)
	_, _ = cached(context.Background(), r)
	if got := atomic.LoadInt32(&calls); got != 2 {
		t.Errorf("inner calls = %d, want 2 (TTL expired between)", got)
	}
}

// Positive int → duration; everything
// else (unset / zero / negative / non-numeric) → 0 (off).
func TestAuth_AuthCacheTTLFromEnv(t *testing.T) {
	cases := []struct {
		raw  string
		want time.Duration
	}{
		{"", 0},
		{"0", 0},
		{"-5", 0},
		{"abc", 0},
		{"60", 60 * time.Second},
		{"600", 600 * time.Second},
	}
	for _, c := range cases {
		got := restgw.AuthCacheTTLFromEnv("X", func(k string) string {
			if k == "X_AUTH_CACHE_TTL_SECONDS" {
				return c.raw
			}
			return ""
		})
		if got != c.want {
			t.Errorf("raw=%q → %s, want %s", c.raw, got, c.want)
		}
	}
}

// The dangerous collision: two principals share the
// default credential header (Authorization) but differ in an
// UNACCOUNTED header the auth method actually trusts (X-Org-Token).
// Keying only on Authorization would serve them each other's identity.
// The fix bypasses the cache whenever a request carries a header that is
// neither a credential-key header nor a known non-credential one, so the
// unaccounted header forces a per-request inner call — no leak.
func TestAuth_CachedAuthFunc_UnknownHeaderBypassesCache(t *testing.T) {
	var calls int32
	inner := restgw.AuthFunc(func(_ context.Context, r *http.Request) (reqmeta.Principal, error) {
		atomic.AddInt32(&calls, 1)
		return reqmeta.PrincipalFromBytes([]byte(r.Header.Get("X-Org-Token"))), nil
	})
	cached := restgw.CachedAuthFunc(inner, time.Minute)

	r1 := httptest.NewRequest(http.MethodGet, "/", nil)
	r1.Header.Set("Authorization", "Bearer shared")
	r1.Header.Set("X-Org-Token", "org-A")
	r2 := httptest.NewRequest(http.MethodGet, "/", nil)
	r2.Header.Set("Authorization", "Bearer shared")
	r2.Header.Set("X-Org-Token", "org-B")

	d1, _ := cached(context.Background(), r1)
	d2, _ := cached(context.Background(), r2)
	if d1.Raw() != "org-A" || d2.Raw() != "org-B" {
		t.Errorf("cross-principal leak: A=%q B=%q", d1.Raw(), d2.Raw())
	}
	d1again, _ := cached(context.Background(), r1)
	if d1again.Raw() != "org-A" {
		t.Errorf("re-issued A got %q, want org-A", d1again.Raw())
	}
	if got := atomic.LoadInt32(&calls); got != 3 {
		t.Errorf("inner calls = %d, want 3 (unknown header bypasses cache)", got)
	}
}

// Known non-credential headers (Accept, User-Agent) and
// per-request volatile ones (X-Request-Id) must NOT trip the bypass and
// must NOT enter the key: two requests with the same credential but
// different safe/volatile headers still hit one cache slot.
func TestAuth_CachedAuthFunc_KnownSafeHeadersStillCache(t *testing.T) {
	var calls int32
	inner := restgw.AuthFunc(func(_ context.Context, _ *http.Request) (reqmeta.Principal, error) {
		atomic.AddInt32(&calls, 1)
		return reqmeta.PrincipalFromBytes([]byte("ok")), nil
	})
	cached := restgw.CachedAuthFunc(inner, time.Minute)

	r1 := httptest.NewRequest(http.MethodGet, "/", nil)
	r1.Header.Set("Authorization", "Bearer abc")
	r1.Header.Set("Accept", "application/json")
	r1.Header.Set("X-Request-Id", "req-1")
	r2 := httptest.NewRequest(http.MethodGet, "/", nil)
	r2.Header.Set("Authorization", "Bearer abc")
	r2.Header.Set("User-Agent", "curl/8.0")
	r2.Header.Set("X-Request-Id", "req-2")

	_, _ = cached(context.Background(), r1)
	_, _ = cached(context.Background(), r2)
	if got := atomic.LoadInt32(&calls); got != 1 {
		t.Errorf("inner calls = %d, want 1 (safe/volatile headers ignored for keying)", got)
	}
}

// Naming the auth method's real credential header via
// CachedAuthFuncWithKeyHeaders both keeps the cache correct (distinct
// values → distinct slots, no cross-principal hit) AND restores cache
// hits for that surface (re-issuing the same principal hits the cache).
func TestAuth_CachedAuthFuncWithKeyHeaders_CustomCredHeader(t *testing.T) {
	var calls int32
	inner := restgw.AuthFunc(func(_ context.Context, r *http.Request) (reqmeta.Principal, error) {
		atomic.AddInt32(&calls, 1)
		return reqmeta.PrincipalFromBytes([]byte(r.Header.Get("X-Org-Token"))), nil
	})
	cached := restgw.CachedAuthFuncWithKeyHeaders(inner, time.Minute, []string{"X-Org-Token"})

	r1 := httptest.NewRequest(http.MethodGet, "/", nil)
	r1.Header.Set("Authorization", "Bearer shared")
	r1.Header.Set("X-Org-Token", "org-A")
	r2 := httptest.NewRequest(http.MethodGet, "/", nil)
	r2.Header.Set("Authorization", "Bearer shared")
	r2.Header.Set("X-Org-Token", "org-B")

	d1, _ := cached(context.Background(), r1)
	d2, _ := cached(context.Background(), r2)
	if d1.Raw() != "org-A" || d2.Raw() != "org-B" {
		t.Errorf("custom-cred collision: A=%q B=%q", d1.Raw(), d2.Raw())
	}
	// Re-issue A: served from cache now (the header is in the key).
	d1again, _ := cached(context.Background(), r1)
	if d1again.Raw() != "org-A" {
		t.Errorf("re-issued A got %q, want org-A", d1again.Raw())
	}
	if got := atomic.LoadInt32(&calls); got != 2 {
		t.Errorf("inner calls = %d, want 2 (distinct slots, each principal cached)", got)
	}
}

// Env helper parses the CSV credential-header list,
// trimming blanks; unset → nil.
func TestAuth_AuthCacheCredHeadersFromEnv(t *testing.T) {
	got := restgw.AuthCacheCredHeadersFromEnv("X", func(k string) string {
		if k == "X_AUTH_CACHE_CRED_HEADERS" {
			return "X-Org-Token, X-Session-Token ,,"
		}
		return ""
	})
	want := []string{"X-Org-Token", "X-Session-Token"}
	if len(got) != len(want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("got[%d] = %q, want %q", i, got[i], want[i])
		}
	}
	if got := restgw.AuthCacheCredHeadersFromEnv("X", func(string) string { return "" }); got != nil {
		t.Errorf("unset → %v, want nil", got)
	}
}

// TestAuth_CachedAuthFunc_HitsDoNotShareABackingArray — INVARIANT: no
// caller can change the identity another caller reads. The cache used to
// hand the SAME backing array to every hit on a key AND to store the inner
// AuthFunc's own slice, under a read-only contract stated in a doc comment and
// enforced by nothing — so one consumer writing through the slice it was given
// (a decoder reusing the buffer, an in-place redaction) rewrote the principal
// every other concurrent request for that credential was about to read.
//
// Now the cache hands out an immutable reqmeta.Principal: the only bytes a
// caller can get from it are a fresh copy (Bytes), so writing through them
// reaches nobody. (`first[0] = 'X'` on the principal itself does not
// compile.) Written as an invariant, not a race: mutating what a caller was
// given and asking again is deterministic.
func TestAuth_CachedAuthFunc_HitsDoNotShareABackingArray(t *testing.T) {
	inner := restgw.AuthFunc(func(_ context.Context, _ *http.Request) (reqmeta.Principal, error) {
		return reqmeta.PrincipalFromBytes([]byte("principal-a")), nil
	})
	cached := restgw.CachedAuthFunc(inner, time.Minute)
	r := httptest.NewRequest(http.MethodGet, "/", nil)
	r.Header.Set("Authorization", "Bearer abc")

	// The MISS path: the slice the inner func produced must not be the one
	// the cache keeps.
	first, err := cached(context.Background(), r)
	if err != nil {
		t.Fatalf("first call: %v", err)
	}
	firstBytes := first.Bytes()
	firstBytes[0] = 'X'
	if got, err := cached(context.Background(), r); err != nil || got.Raw() != "principal-a" {
		t.Fatalf("the first caller's bytes reached the cache: got %q (%v)", got.Raw(), err)
	}

	// The HIT path: two hits must not alias each other.
	hit1, err := cached(context.Background(), r)
	if err != nil {
		t.Fatalf("hit 1: %v", err)
	}
	hit1Bytes := hit1.Bytes()
	hit1Bytes[0] = 'X'
	hit2, err := cached(context.Background(), r)
	if err != nil {
		t.Fatalf("hit 2: %v", err)
	}
	if hit2.Raw() != "principal-a" || hit1.Raw() != "principal-a" {
		t.Fatalf("one consumer's write reached another request's identity: got %q / %q", hit2.Raw(), hit1.Raw())
	}
}

// captureLog collects what `fn` wrote to the standard logger. In a test binary
// no OTel or Sentry exporter is configured, so that logger IS the operator's
// channel — the same fallback observx documents for dev.
func captureLog(t *testing.T, fn func()) string {
	t.Helper()
	var buf bytes.Buffer
	orig := log.Writer()
	log.SetOutput(&buf)
	defer log.SetOutput(orig)
	fn()
	return buf.String()
}

// A caller refused by the ACL gate is told WHICH CAUSE, and a test can pin that
// without the refusal naming anything internal.
//
// The regression this exists for: the permission name went to observability only,
// so every ACL refusal on this surface read
// `{"code":"PERMISSION_DENIED","message":"You do not have access to this."}` with
// no details. Three different causes — a role too narrow, a missing membership, a
// mistyped path — became one string, and because that string is per-CODE an
// assertion on it cannot fail. Measured live, it cost a suite of seven ACL
// checks their only real assertion.
//
// ⚠️ Two consumer reports pull opposite ways here and the test holds both ends.
// One reported service and method names reaching an end user in a browser, which
// is why the name is hidden; the other reported that the refusal then became
// untestable. The detail CODE satisfies both, and this test fails if either end
// slips — the name appearing, or the code going away.
func TestWriteForbiddenCtx_NamesThePermissionOnBothChannels(t *testing.T) {
	rec := httptest.NewRecorder()
	restgw.WriteForbiddenCtx(context.Background(), rec, "billing.WalletMutation.OpenTopup")

	if rec.Code != http.StatusForbidden {
		t.Fatalf("status = %d, want 403", rec.Code)
	}
	var env struct {
		Error struct {
			Code    string `json:"code"`
			Message string `json:"message"`
			Details []struct {
				Code    string `json:"code"`
				Message string `json:"message"`
			} `json:"details"`
		} `json:"error"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &env); err != nil {
		t.Fatalf("decode envelope: %v — body %s", err, rec.Body.String())
	}
	if env.Error.Code != "PERMISSION_DENIED" {
		t.Errorf("code = %q, want the canonical gRPC name", env.Error.Code)
	}
	// The NAME must not be here, and the CODE must. Both halves, because either
	// alone is a regression: without the code the refusal is untestable, and with
	// the name a browser learns the service and method.
	if strings.Contains(rec.Body.String(), "billing.WalletMutation.OpenTopup") {
		t.Errorf("the permission name reached the caller — that leak is closed on purpose: %s", rec.Body.String())
	}
	if env.Error.Message != "You do not have access to this." {
		t.Errorf("message = %q, want the code's catalogue sentence", env.Error.Message)
	}
	if len(env.Error.Details) != 1 {
		t.Fatalf("details = %d, want exactly one request-level detail: %s", len(env.Error.Details), rec.Body.String())
	}
	if env.Error.Details[0].Code != "MISSING_PERMISSION" {
		t.Errorf("detail code = %q, want MISSING_PERMISSION — that is what a test pins instead of the sentence", env.Error.Details[0].Code)
	}
	// Same SHAPE as the rpc transport's gate, which always sets a message: one
	// refusal must not arrive in two shapes depending on which surface answered.
	if env.Error.Details[0].Message != env.Error.Message {
		t.Errorf("detail message = %q, want the same sentence the envelope carries (%q)", env.Error.Details[0].Message, env.Error.Message)
	}
}

// With no permission to name there is nothing to add, and the generic refusal is
// the honest answer. Guards the branch: a version that always attached a detail
// would ship an empty one.
func TestWriteForbiddenCtx_NoPermissionStaysGeneric(t *testing.T) {
	rec := httptest.NewRecorder()
	restgw.WriteForbiddenCtx(context.Background(), rec, "")
	if strings.Contains(rec.Body.String(), "MISSING_PERMISSION") {
		t.Errorf("attached a detail with nothing in it: %s", rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "PERMISSION_DENIED") {
		t.Errorf("lost the code: %s", rec.Body.String())
	}
}
