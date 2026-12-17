package restgw_test

import (
	"net/http"
	"net/http/httptest"
	"net/netip"
	"testing"

	"github.com/wandering-compiler/sdk/go/internal/callmeta/callmetatest"
	"github.com/wandering-compiler/sdk/go/lib/restgw"
)

// TestMetadataPropagation_XForwardedForIsTheResolvedClient: a gateway
// that propagates X-Forwarded-For handed the backend the header as the
// CLIENT wrote it, and the auth plugin records the first hop as the
// device's and the sign-in's IP — so `curl -H 'X-Forwarded-For: 1.1.1.1'`
// forged the address in every session list and sign-in history. The
// value forwarded is the address ClientAddrMiddleware resolved through
// the trusted proxies, the one the rate limits already count.
func TestMetadataPropagation_XForwardedForIsTheResolvedClient(t *testing.T) {
	proxy := netip.MustParsePrefix("10.0.0.0/8")
	cases := []struct {
		name    string
		trusted []netip.Prefix
		peer    string
		xff     string
		want    string
	}{
		{"direct client forging the header", nil, "203.0.113.7:4000", "1.1.1.1", "203.0.113.7"},
		{"behind a trusted proxy", []netip.Prefix{proxy}, "10.1.2.3:4000", "1.1.1.1, 198.51.100.9", "198.51.100.9"},
		{"direct client, no header", nil, "203.0.113.7:4000", "", "203.0.113.7"},
	}
	for _, c := range cases {
		var got []string
		h := restgw.MetadataPropagationMiddleware([]string{"X-Forwarded-For", "X-Request-Id"}, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			md, _ := callmetatest.FromOutgoingContext(r.Context())
			got = md.Get("x-forwarded-for")
		}))
		h = restgw.ClientAddrMiddleware(c.trusted)(h)
		req := httptest.NewRequest(http.MethodPost, "/login", nil)
		req.RemoteAddr = c.peer
		if c.xff != "" {
			req.Header.Set("X-Forwarded-For", c.xff)
		}
		h.ServeHTTP(httptest.NewRecorder(), req)
		if len(got) != 1 || got[0] != c.want {
			t.Errorf("%s: forwarded x-forwarded-for = %q, want [%q]", c.name, got, c.want)
		}
	}
}

// TestMetadataPropagation_HostIsTheResolvedRequestHost: a forwarded Host
// was r.Host, and behind a same-origin proxy (a frontend server calling
// the gateway on its internal address) r.Host is that internal address —
// the browser's host arrives in X-Forwarded-Host from the trusted peer.
// A backend resolving the tenant from the propagated host (a host-scoped
// sign-up) saw "gateway" and refused it. The value forwarded is the host
// ClientAddrMiddleware resolved, the one x-w17-host and the auth cache
// already use; an untrusted peer's X-Forwarded-Host is still ignored.
func TestMetadataPropagation_HostIsTheResolvedRequestHost(t *testing.T) {
	proxy := netip.MustParsePrefix("10.0.0.0/8")
	cases := []struct {
		name    string
		trusted []netip.Prefix
		peer    string
		host    string
		xfh     string
		want    string
	}{
		{"behind a trusted proxy on the internal address", []netip.Prefix{proxy}, "10.1.2.3:4000", "gateway:8080", "App.Example.Test", "app.example.test"},
		{"direct client forging the header", nil, "203.0.113.7:4000", "app.example.test", "victim.example", "app.example.test"},
		{"direct client, no header", nil, "203.0.113.7:4000", "app.example.test:8443", "", "app.example.test"},
	}
	for _, c := range cases {
		var got []string
		h := restgw.MetadataPropagationMiddleware([]string{"Host"}, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			md, _ := callmetatest.FromOutgoingContext(r.Context())
			got = md.Get("x-forwarded-host")
		}))
		h = restgw.ClientAddrMiddleware(c.trusted)(h)
		req := httptest.NewRequest(http.MethodPost, "/signup", nil)
		req.Host = c.host
		req.RemoteAddr = c.peer
		if c.xfh != "" {
			req.Header.Set("X-Forwarded-Host", c.xfh)
		}
		h.ServeHTTP(httptest.NewRecorder(), req)
		if len(got) != 1 || got[0] != c.want {
			t.Errorf("%s: forwarded x-forwarded-host = %q, want [%q]", c.name, got, c.want)
		}
	}
}
