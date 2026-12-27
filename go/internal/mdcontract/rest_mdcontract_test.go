package mdcontract_test

// The REST gateway's wire contract: what one request, through the generated
// chain and route, puts in front of a backend — in-process and over the
// wire.

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"reflect"
	"regexp"
	"testing"
	"time"

	"google.golang.org/grpc/metadata"

	"github.com/wandering-compiler/sdk/go/internal/callmeta/callmetatest"
	"github.com/wandering-compiler/sdk/go/lib/i18n"
	"github.com/wandering-compiler/sdk/go/lib/principal"
	"github.com/wandering-compiler/sdk/go/lib/restgw"
)

var trustedLAN = []netip.Prefix{netip.MustParsePrefix("10.0.0.0/8")}

// fullGateway is a gateway using every writer of the REST chain: an
// audience with its host, the default propagation plus Host / User-Agent /
// X-Forwarded-For and two custom headers (an active-organization header and
// a webhook signature, as a plugin's forward_headers declares them), the
// Accept-Language rename and an authored one, a default language, the REST
// prefix stamp, and an authenticated, DPoP-bound, paged route with a data
// scope and two metadata_bindings.
func fullGateway() *gateway {
	return &gateway{
		trusted:   trustedLAN,
		audience:  map[string]string{principal.AudienceKey: "client", principal.MembershipKindsKey: "client,staff", principal.OrgFromKey: "host,header"},
		withHost:  true,
		propagate: append(append([]string(nil), defaultPropagation...), "User-Agent", "Host", "X-Forwarded-For", "W17-Org", "Stripe-Signature", "X-Brevo-Webhook-Token"),
		renames:   []restgw.HeaderRenameRule{{HTTP: "Accept-Language", Metadata: i18n.LanguageMetadataKey}, {HTTP: "X-Format-Locale", Metadata: i18n.FormatLocaleMetadataKey}},
		defaults:  []restgw.DefaultMetadataStamp{{Key: i18n.LanguageMetadataKey, Value: "en"}},
		gwStamps:  []restgw.GatewayStamp{{Key: principal.RestPrefixKey, Value: "/client/v1"}},
		userData:  authResp("u-1"),
		device:    "dev-1",
		kind:      principal.KindWeb,
		scopes:    map[string]string{"org_id": "o1", "user_id": "u-1", "long": "a,b,c,d,e,f,g,h,i,j,k,l,m,n,o,p", "empty": ""},
		labels:    map[string]string{"org": "o1", "none": ""},
		dataScope: principal.DataScopeOwner,
		bindings:  []binding{{query: "org", key: "w17-org"}, {query: "lang", key: i18n.LanguageMetadataKey}},
		pageLimit: 20, pageTotal: 99, pageBounds: true,
	}
}

// fullRequest is a browser request behind a trusted proxy carrying every
// header the full gateway reads, and forgeries of the reserved keys.
func fullRequest() *http.Request {
	r := httptest.NewRequest("GET", "http://10.0.0.9:8080/client/v1/notes?org=o9&lang=cs", nil)
	r.RemoteAddr = "10.1.2.3:5555"
	r.Header.Set("X-Request-Id", "req-abc-123")
	r.Header.Set("Traceparent", "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01")
	r.Header.Set("Tracestate", "k=v")
	r.Header.Set("Baggage", "a=1")
	r.Header.Set("User-Agent", "probe/1")
	r.Header.Set("X-Forwarded-For", "198.51.100.7")
	r.Header.Set("X-Forwarded-Host", "Tenant.Example.com:443")
	// Sent once: a single-valued header sent twice is refused
	// (TestREST_RepeatedSingleValuedHeaderRefused).
	r.Header.Add("W17-Org", "o2")
	r.Header.Set("Stripe-Signature", "t=1,v1=abc")
	r.Header.Set("X-Brevo-Webhook-Token", "  tok en ")
	r.Header.Set("Accept-Language", "de-DE,de;q=0.9")
	r.Header.Set("X-Format-Locale", "fr-FR")
	// Forgeries: the edge scrubs every one of them.
	r.Header.Set("X-W17-User", "spoofed")
	r.Header.Set("X-W17-Scope-Org_id", "evil")
	r.Header.Set("X-W17-Data-Scope", "all")
	r.Header.Set("W17-Label-Org", "evil")
	r.Header.Set("W17-Tx-Id", "tx-evil")
	r.Header.Set("W17-Conn-Id", "conn-evil")
	r.Header.Set("W17-Origins", "evil")
	return r
}

// fullWant is what the backend receives for fullRequest through
// fullGateway (without the wire transport's own keys).
var fullWant = metadata.MD{
	"baggage":                {"a=1"},
	"stripe-signature":       {"t=1,v1=abc"},
	"traceparent":            {"00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"},
	"tracestate":             {"k=v"},
	"w17-format-locale":      {"fr-FR"},
	"w17-label-org":          {"o1"},
	"w17-language":           {"de-DE,de;q=0.9", "cs"},
	"w17-org":                {"o2", "o9"},
	"x-brevo-webhook-token":  {"  tok en "}, // verbatim, blanks included
	"x-forwarded-for":        {"198.51.100.7"},
	"x-forwarded-host":       {"tenant.example.com"},
	"x-forwarded-user-agent": {"probe/1"},
	"x-request-id":           {"req-abc-123"},
	"x-w17-audience":         {"client"},
	// Deliberate change (report 01a2b4e8): the gateway writes the client's
	// address it resolved on every backend call, and the hop relays it.
	"x-w17-client-addr":       {"198.51.100.7"},
	"x-w17-data-scope":        {"owner"},
	"x-w17-device":            {"dev-1"},
	"x-w17-host":              {"tenant.example.com"},
	"x-w17-membership-kinds":  {"client,staff"},
	"x-w17-org-from":          {"host,header"},
	"x-w17-paging-boundaries": {"EgIIBw"},
	"x-w17-paging-limit":      {"20"},
	"x-w17-paging-total":      {"99"},
	"x-w17-principal-kind":    {"web"},
	"x-w17-rest-prefix":       {"/client/v1"},
	// Deliberate change (report 01a280aa-0c94, item 3): the auth answer's
	// empty scope "empty" used to be sent as `x-w17-scope-empty: ""`. An
	// empty scope names nothing and is no longer sent, relayed or kept.
	"x-w17-scope-long":    {"a,b,c,d,e,f,g,h,i,j,k,l,m,n,o,p"},
	"x-w17-scope-org_id":  {"o1"},
	"x-w17-scope-user_id": {"u-1"},
	"x-w17-user":          {"EgN1LTE="},
}

// fullReaders is what the SDK readers answer on the backend for it.
var fullReaders = readers{
	CallerUserID:    "u-1",
	Scopes:          map[string]string{"org_id": "o1", "user_id": "u-1", "long": "a,b,c,d,e,f,g,h,i,j,k,l,m,n,o,p"}, // "empty" reads as absent
	Labels:          map[string]string{"org": "o1"},
	DataScope:       "owner",
	DeviceID:        "dev-1",
	DeviceOK:        true,
	Kind:            "web",
	Host:            "tenant.example.com",
	Audience:        "client",
	MembershipKinds: []string{"client", "staff"},
	OrgFrom:         []string{"host", "header"},
	Proof:           "dev-1",
	Locale:          "cs", // the binding, appended last, wins
	FormatLocale:    "fr-FR",
	PagingLimit:     20, PagingLimitOK: true,
	PagingTotal: 99, PagingTotalOK: true,
	PagingBounds: true,
}

func TestREST_FullRequest_WireContract(t *testing.T) {
	for _, b := range both(t) {
		t.Run(b.tr.name, func(t *testing.T) {
			fullGateway().serve(t, b.tr.cc, fullRequest())
			o := b.rec.last(t)
			assertMD(t, "backend incoming", withoutWireKeys(t, b.tr.name, o.in), fullWant)
			if !reflect.DeepEqual(o.r, fullReaders) {
				t.Errorf("readers:\n got %+v\nwant %+v", o.r, fullReaders)
			}
			// The callee's outgoing side starts empty: nothing the gateway sent
			// rides onward unless something relays it.
			if len(o.out) != 0 {
				t.Errorf("backend outgoing at entry = %v, want empty", o.out)
			}
		})
	}
}

// The wire transport's own keys, pinned as they are today, so a change in
// what an in-process callee sees beside the gateway's keys is deliberate.
func TestREST_WireOnlyKeys(t *testing.T) {
	for _, b := range both(t) {
		t.Run(b.tr.name, func(t *testing.T) {
			fullGateway().serve(t, b.tr.cc, fullRequest())
			o := b.rec.last(t)
			if b.tr.name == "wire" {
				if got := o.in[":authority"]; len(got) != 1 || got[0] != "mdcontract" {
					t.Errorf(":authority = %q, want the dialed target", got)
				}
				if got := o.in["content-type"]; len(got) != 1 || got[0] != "application/grpc" {
					t.Errorf("content-type = %q", got)
				}
				if got := o.in["user-agent"]; len(got) != 1 || !regexp.MustCompile(`^grpc-go/`).MatchString(got[0]) {
					t.Errorf("user-agent = %q, want grpc-go's own (the browser's travels as x-forwarded-user-agent)", got)
				}
			}
			_ = withoutWireKeys(t, b.tr.name, o.in) // checks presence / absence per transport
		})
	}
}

// The same request through a chain without the request-metadata library
// (every layer writing the context, as a hand-built chain does) reaches the
// backend with the same metadata.
func TestREST_ContextWritersMatchTheLibrary(t *testing.T) {
	for _, b := range both(t) {
		t.Run(b.tr.name, func(t *testing.T) {
			g := fullGateway()
			g.noReqMDLib = true
			g.serve(t, b.tr.cc, fullRequest())
			assertMD(t, "backend incoming", withoutWireKeys(t, b.tr.name, b.rec.last(t).in), fullWant)
		})
	}
}

// An unauthenticated route (exclude_auth) behind no trusted proxy: none of
// the forged reserved headers reaches the backend, a reserved key named in
// the propagation list, a rename target or a default stamp is dropped, and
// X-Forwarded-For / X-Forwarded-Host are the peer's and the Host's.
func TestREST_ExcludeAuth_ReservedKeysNeverForwarded(t *testing.T) {
	for _, b := range both(t) {
		t.Run(b.tr.name, func(t *testing.T) {
			g := &gateway{
				propagate: append(append([]string(nil), defaultPropagation...),
					"Host", "X-Forwarded-For", "X-W17-User", "X-W17-Scope-Org_id", "W17-Label-Org", "W17-Tx-Id", "Grpcgateway-Cookie", "Grpc-Metadata-X-W17-User", "X-Custom"),
				renames: []restgw.HeaderRenameRule{
					{HTTP: "X-Who", Metadata: "x-w17-user"},
					{HTTP: "X-Tx", Metadata: "w17-tx-id"},
					{HTTP: "X-Who", Metadata: "x-who-renamed"},
				},
				defaults: []restgw.DefaultMetadataStamp{
					{Key: "x-w17-scope-org_id", Value: "default-org"},
					{Key: "w17-label-org", Value: "default-org"},
					{Key: "x-default", Value: "d"},
				},
				gwStamps: []restgw.GatewayStamp{
					{Key: principal.RestPrefixKey, Value: "/public"},
					{Key: "x-w17-user", Value: "constant"}, // not a key a gateway stamp may write
				},
			}
			r := httptest.NewRequest("POST", "http://Public.Example.com/public/signup", nil)
			r.RemoteAddr = "203.0.113.50:4000"
			r.Header.Set("X-Request-Id", "req-1")
			r.Header.Set("X-Forwarded-For", "1.2.3.4")
			r.Header.Set("X-Forwarded-Host", "evil.example.com")
			r.Header.Set("X-W17-User", "spoofed")
			r.Header.Set("X-W17-Scope-Org_id", "evil")
			r.Header.Set("X-W17-Data-Scope", "all")
			r.Header.Set("X-W17-Device", "dev-evil")
			r.Header.Set("X-W17-Principal-Kind", "web")
			r.Header.Set("W17-Label-Org", "evil")
			r.Header.Set("W17-Tx-Id", "tx-evil")
			r.Header.Set("Grpcgateway-Cookie", "c=1")
			r.Header.Set("Grpc-Metadata-X-W17-User", "spoofed")
			r.Header.Set("X-Who", "alice")
			r.Header.Set("X-Tx", "tx-2")
			r.Header.Set("X-Custom", "v")
			g.serve(t, b.tr.cc, r)
			o := b.rec.last(t)
			assertMD(t, "backend incoming", withoutWireKeys(t, b.tr.name, o.in), metadata.MD{
				"x-request-id":      {"req-1"},
				"x-w17-client-addr": {"203.0.113.50"}, // the peer, not the forged X-Forwarded-For
				"x-forwarded-host":  {"public.example.com"},
				"x-forwarded-for":   {"203.0.113.50"},
				"x-custom":          {"v"},
				"x-who-renamed":     {"alice"},
				"x-default":         {"d"},
				"x-w17-rest-prefix": {"/public"},
			})
			want := readers{Scopes: map[string]string{}, Locale: i18n.DefaultLanguage(), FormatLocale: o.r.FormatLocale}
			if !reflect.DeepEqual(o.r, want) {
				t.Errorf("readers:\n got %+v\nwant %+v", o.r, want)
			}
		})
	}
}

// A request without an X-Request-Id gets one the gateway makes (a UUID v4),
// answered in the response header and forwarded under x-request-id; a
// malformed one is replaced the same way.
func TestREST_RequestIDAssignedWhenMissingOrMalformed(t *testing.T) {
	uuid4 := regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)
	for _, sent := range []string{"", "bad id with spaces"} {
		for _, b := range both(t) {
			t.Run(b.tr.name+"/"+sent, func(t *testing.T) {
				g := &gateway{propagate: defaultPropagation}
				r := httptest.NewRequest("GET", "http://x/", nil)
				if sent != "" {
					r.Header.Set("X-Request-Id", sent)
				}
				var callErr error
				rw := httptest.NewRecorder()
				g.handler(b.tr.cc, &callErr).ServeHTTP(rw, r)
				if callErr != nil {
					t.Fatal(callErr)
				}
				in := withoutWireKeys(t, b.tr.name, b.rec.last(t).in)
				ids := in["x-request-id"]
				if len(ids) != 1 || !uuid4.MatchString(ids[0]) {
					t.Fatalf("x-request-id = %q, want one generated UUID v4", ids)
				}
				if got := rw.Header().Get("X-Request-Id"); got != ids[0] {
					t.Errorf("response X-Request-Id = %q, backend got %q", got, ids[0])
				}
				delete(in, "x-request-id")
				assertMD(t, "rest", in, metadata.MD{"x-w17-client-addr": {"192.0.2.1"}})
			})
		}
	}
}

// Language: with no Accept-Language the default stamp fills w17-language;
// a blank Accept-Language still counts as present for the default stamp
// (so "en" is NOT stamped) while every reader skips the blank value; the
// format locale falls back to the language.
func TestREST_LanguageDefaultsAndBlankValues(t *testing.T) {
	cases := []struct {
		name       string
		accept     string // "" = header absent
		query      string
		wantMD     metadata.MD
		wantLocale string
		wantFormat string
	}{
		{"absent", "", "", metadata.MD{"w17-language": {"en"}}, "en", "en"},
		{"binding only", "", "?lang=pt-BR", metadata.MD{"w17-language": {"en", "pt-BR"}}, "pt-BR", "pt-BR"},
		{"header and binding", "de", "?lang=cs", metadata.MD{"w17-language": {"de", "cs"}}, "cs", "cs"},
		{"blank binding skipped", "de", "?lang=", metadata.MD{"w17-language": {"de"}}, "de", "de"},
		{"q-list", "fr-FR,fr;q=0.9,cs;q=0.8", "", metadata.MD{"w17-language": {"fr-FR,fr;q=0.9,cs;q=0.8"}}, "fr-FR,fr;q=0.9,cs;q=0.8", "fr"},
	}
	for _, c := range cases {
		for _, b := range both(t) {
			t.Run(c.name+"/"+b.tr.name, func(t *testing.T) {
				g := &gateway{
					renames:  []restgw.HeaderRenameRule{{HTTP: "Accept-Language", Metadata: i18n.LanguageMetadataKey}},
					defaults: []restgw.DefaultMetadataStamp{{Key: i18n.LanguageMetadataKey, Value: "en"}},
					bindings: []binding{{query: "lang", key: i18n.LanguageMetadataKey}},
				}
				r := httptest.NewRequest("GET", "http://x/"+c.query, nil)
				if c.accept != "" {
					r.Header.Set("Accept-Language", c.accept)
				}
				g.serve(t, b.tr.cc, r)
				o := b.rec.last(t)
				in := withoutWireKeys(t, b.tr.name, o.in)
				delete(in, "x-request-id")
				want := c.wantMD.Copy()
				want["x-w17-client-addr"] = []string{"192.0.2.1"} // httptest's peer
				assertMD(t, "backend incoming", in, want)
				if o.r.Locale != c.wantLocale || o.r.FormatLocale != c.wantFormat {
					t.Errorf("locale = %q / format %q, want %q / %q", o.r.Locale, o.r.FormatLocale, c.wantLocale, c.wantFormat)
				}
			})
		}
	}
}

// x-w17-host is APPENDED by the audience layer: an audience that also
// stamps the key as a constant sends two values, the constant first, and
// principal.Host reads the first.
func TestREST_HostIsMultiValuedAppend(t *testing.T) {
	for _, b := range both(t) {
		t.Run(b.tr.name, func(t *testing.T) {
			g := &gateway{
				audience: map[string]string{principal.HostKey: "fixed.example.com"},
				withHost: true,
			}
			r := httptest.NewRequest("GET", "http://Req.Example.com./", nil)
			r.Header.Set("X-Request-Id", "r")
			g.serve(t, b.tr.cc, r)
			o := b.rec.last(t)
			in := withoutWireKeys(t, b.tr.name, o.in)
			assertMD(t, "backend incoming", in, metadata.MD{
				"x-w17-host":        {"fixed.example.com", "req.example.com"},
				"x-w17-client-addr": {"192.0.2.1"},
			})
			if o.r.Host != "fixed.example.com" {
				t.Errorf("principal.Host = %q, want the first value", o.r.Host)
			}
		})
	}
}

// A token mint's unbound proof: x-w17-dpop-jkt instead of x-w17-device,
// which ProofThumbprint falls back to; DeviceID answers nothing.
func TestREST_MintKeyWithoutDevice(t *testing.T) {
	for _, b := range both(t) {
		t.Run(b.tr.name, func(t *testing.T) {
			g := &gateway{userData: authResp("u-2"), mintJKT: "jkt-1", kind: principal.KindAPIKey}
			r := httptest.NewRequest("POST", "http://x/token", nil)
			r.Header.Set("X-Request-Id", "r")
			g.serve(t, b.tr.cc, r)
			o := b.rec.last(t)
			assertMD(t, "backend incoming", withoutWireKeys(t, b.tr.name, o.in), metadata.MD{
				"x-w17-dpop-jkt":       {"jkt-1"},
				"x-w17-client-addr":    {"192.0.2.1"},
				"x-w17-principal-kind": {"api_key"},
				"x-w17-user":           {userEnc(authResp("u-2"))},
			})
			if o.r.DeviceOK || o.r.Proof != "jkt-1" || o.r.Kind != "api_key" || o.r.CallerUserID != "u-2" {
				t.Errorf("readers = %+v", o.r)
			}
		})
	}
}

// Declared keys written with upper-case letters (a rename target, a default
// stamp, a binding from a header) reach the backend lower-cased, values
// verbatim, in both chain modes; a header binding appends after what the
// propagation forwarded.
func TestREST_DeclaredKeysLowerCasedAndHeaderBinding(t *testing.T) {
	for _, lib := range []bool{true, false} {
		for _, b := range both(t) {
			name := b.tr.name + "/library"
			if !lib {
				name = b.tr.name + "/context"
			}
			t.Run(name, func(t *testing.T) {
				g := &gateway{
					noReqMDLib: !lib,
					propagate:  []string{"W17-Org"},
					renames:    []restgw.HeaderRenameRule{{HTTP: "x-source", Metadata: "X-Renamed"}},
					defaults:   []restgw.DefaultMetadataStamp{{Key: "X-Default-Upper", Value: "Dv"}},
					bindings:   []binding{{header: "X-Org-Header", key: "w17-org"}},
				}
				r := httptest.NewRequest("GET", "http://x/", nil)
				r.Header.Set("X-Source", "S v")
				r.Header.Set("W17-Org", "o-prop")
				r.Header.Set("X-Org-Header", "o-bound")
				g.serve(t, b.tr.cc, r)
				assertMD(t, "backend incoming", withoutWireKeys(t, b.tr.name, b.rec.last(t).in), metadata.MD{
					"x-renamed":         {"S v"},
					"x-default-upper":   {"Dv"},
					"w17-org":           {"o-prop", "o-bound"},
					"x-w17-client-addr": {"192.0.2.1"},
				})
			})
		}
	}
}

// A context derived from the build before the call (a deadline; an
// AppendToOutgoingContext) delivers the same metadata as the build itself,
// the appended pairs after each key's values.
func TestREST_ContextDerivedFromTheBuild(t *testing.T) {
	for _, b := range both(t) {
		t.Run(b.tr.name+"/deadline", func(t *testing.T) {
			g := fullGateway()
			g.derive = func(ctx context.Context) context.Context {
				ctx, cancel := context.WithTimeout(ctx, time.Minute)
				t.Cleanup(cancel)
				return ctx
			}
			g.serve(t, b.tr.cc, fullRequest())
			assertMD(t, "backend incoming", withoutWireKeys(t, b.tr.name, b.rec.last(t).in), fullWant)
		})
		t.Run(b.tr.name+"/append", func(t *testing.T) {
			g := fullGateway()
			g.derive = func(ctx context.Context) context.Context {
				return callmetatest.AppendToOutgoingContext(ctx, "W17-Language", "sk", "x-extra", "1")
			}
			g.serve(t, b.tr.cc, fullRequest())
			want := fullWant.Copy()
			want["w17-language"] = []string{"de-DE,de;q=0.9", "cs", "sk"}
			want["x-extra"] = []string{"1"}
			o := b.rec.last(t)
			assertMD(t, "backend incoming", withoutWireKeys(t, b.tr.name, o.in), want)
			if o.r.Locale != "sk" {
				t.Errorf("locale = %q, want the appended last value", o.r.Locale)
			}
		})
	}
}
