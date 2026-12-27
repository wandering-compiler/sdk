package egress

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/reflect/protoreflect"

	checkpb "github.com/wandering-compiler/sdk/go/pb/w17/egresscheck"
	"github.com/wandering-compiler/sdk/go/service/inprocgrpc"
)

// checkClient is a client's proto with the option's check block (empty =
// none) and one GET /me operation.
func checkClient(name, extra string) protoreflect.ServiceDescriptor {
	src := `syntax = "proto3";
package clients.` + name + `;
import "w17/egress.proto";
option (w17.egress_client) = {
  name: "` + name + `"
  kind: EGRESS_KIND_OPENAPI
  ` + extra + `
};
service ` + pascalName(name) + `Api {
  rpc GetMe(GetMeRequest) returns (Me) {
    option (w17.egress_call) = { method: "GET" path: "/me" };
  }
}
message GetMeRequest {}
message Me {
  string id = 1 [(w17.egress_field) = { name: "id" }];
}
`
	fd := compile("clients/"+name+"/"+name+".proto", src)
	return fd.Services().Get(0)
}

func pascalName(s string) string {
	var b strings.Builder
	for _, p := range strings.Split(s, "_") {
		b.WriteString(strings.ToUpper(p[:1]) + p[1:])
	}
	return b.String()
}

// vendor is a TLS upstream: example.com (its certificate's name) resolves
// to it for the check, and the client's transport dials it.
type vendor struct {
	srv  *httptest.Server
	mu   sync.Mutex
	reqs []*http.Request
	// answer is the status of each request, by method.
	answer map[string]int
	body   string
}

func newVendor(t *testing.T, answer map[string]int) *vendor {
	t.Helper()
	v := &vendor{answer: answer}
	v.srv = httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		v.mu.Lock()
		v.reqs = append(v.reqs, r)
		st, ok := v.answer[r.Method+" "+r.URL.Path]
		if !ok {
			st = v.answer[r.Method]
		}
		body := v.body
		v.mu.Unlock()
		if st == 0 {
			st = http.StatusOK
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(st)
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(v.srv.Close)
	return v
}

// port is the vendor's port, for a DSN at https://example.com:<port>.
func (v *vendor) port() string {
	_, p, _ := net.SplitHostPort(v.srv.Listener.Addr().String())
	return p
}

func (v *vendor) roots() *tls.Config {
	pool := x509.NewCertPool()
	pool.AddCert(v.srv.Certificate())
	return &tls.Config{RootCAs: pool}
}

// opts trust the vendor's certificate for the check's handshake and send
// the client's requests to it.
func (v *vendor) opts() []Option {
	return []Option{WithTLSConfig(v.roots()), WithTransport(v.transport())}
}

// transport dials the vendor whatever the URL's host, trusting its
// certificate.
func (v *vendor) transport() http.RoundTripper {
	t := v.srv.Client().Transport.(*http.Transport).Clone()
	addr := v.srv.Listener.Addr().String()
	t.DialContext = func(ctx context.Context, network, _ string) (net.Conn, error) {
		var d net.Dialer
		return d.DialContext(ctx, network, addr)
	}
	return t
}

// resolve makes example.com resolve to the loopback address for the test.
func resolve(t *testing.T, fn func(ctx context.Context, host string) ([]string, error)) {
	t.Helper()
	prev := lookupHost
	lookupHost = fn
	t.Cleanup(func() { lookupHost = prev })
}

func loopbackResolver(_ context.Context, host string) ([]string, error) {
	if host == "example.com" {
		return []string{"127.0.0.1"}, nil
	}
	return nil, &net.DNSError{Err: "no such host", Name: host, IsNotFound: true}
}

// runCheck checks targets over the service, as a bundle does.
func runCheck(t *testing.T, env map[string]string, targets []CheckTarget, opts ...Option) *checkpb.EgressCheckResponse {
	t.Helper()
	conn := inprocgrpc.New()
	lookup := func(k string) (string, bool) { v, ok := env[k]; return v, ok }
	opts = append([]Option{WithEnvironment("prod")}, opts...)
	if err := RegisterCheck(conn, targets, lookup, opts...); err != nil {
		t.Fatal(err)
	}
	resp, err := checkpb.NewEgressCheckClient(conn).Check(context.Background(), &checkpb.EgressCheckRequest{})
	if err != nil {
		t.Fatal(err)
	}
	return resp
}

func one(t *testing.T, resp *checkpb.EgressCheckResponse) *checkpb.EgressCheckResult {
	t.Helper()
	if len(resp.GetResults()) != 1 {
		t.Fatalf("results %v", resp.GetResults())
	}
	return resp.GetResults()[0]
}

func wantStatus(t *testing.T, r *checkpb.EgressCheckResult, want checkpb.EgressCheckStatus, reasonHas ...string) {
	t.Helper()
	if r.GetStatus() != want {
		t.Fatalf("status %v, want %v: %s\nnotes: %q", r.GetStatus(), want, r.GetReason(), r.GetNotes())
	}
	for _, s := range reasonHas {
		if !strings.Contains(r.GetReason(), s) {
			t.Fatalf("reason %q lacks %q", r.GetReason(), s)
		}
	}
}

const (
	stOK          = checkpb.EgressCheckStatus_EGRESS_CHECK_STATUS_OK
	stFailed      = checkpb.EgressCheckStatus_EGRESS_CHECK_STATUS_FAILED
	stUnavailable = checkpb.EgressCheckStatus_EGRESS_CHECK_STATUS_UNAVAILABLE
)

func TestCheckDefaultOK(t *testing.T) {
	resolve(t, loopbackResolver)
	v := newVendor(t, map[string]int{"HEAD": http.StatusNotFound})
	svc := checkClient("acme", "")
	r := one(t, runCheck(t, map[string]string{"W17_EGRESS_ACME_DSN": "https://example.com:" + v.port() + "/v1?auth=bearer&token=s3cret"},
		[]CheckTarget{{Service: svc, Env: "W17_EGRESS_ACME_DSN"}}, v.opts()...))
	wantStatus(t, r, stOK)
	notes := strings.Join(r.GetNotes(), "\n")
	for _, want := range []string{"dns: example.com resolves", "tcp: connected", "tls: handshake", "HEAD /v1: HTTP 404 — the credential was not refused"} {
		if !strings.Contains(notes, want) {
			t.Fatalf("notes lack %q:\n%s", want, notes)
		}
	}
	if strings.Contains(notes, "s3cret") {
		t.Fatal("a note carries the credential")
	}
	if len(v.reqs) != 1 || v.reqs[0].Header.Get("Authorization") != "Bearer s3cret" || v.reqs[0].Method != http.MethodHead {
		t.Fatalf("requests %v", v.reqs)
	}
}

func TestCheckHeadNotAllowedFallsBackToGet(t *testing.T) {
	resolve(t, loopbackResolver)
	v := newVendor(t, map[string]int{"HEAD": http.StatusMethodNotAllowed, "GET": http.StatusOK})
	svc := checkClient("acme", "")
	r := one(t, runCheck(t, map[string]string{"D": "https://example.com:" + v.port() + "?auth=api_key&key=k1&in=query&key_name=apikey"},
		[]CheckTarget{{Service: svc, Env: "D"}}, v.opts()...))
	wantStatus(t, r, stOK)
	if len(v.reqs) != 2 || v.reqs[1].Method != http.MethodGet || v.reqs[1].URL.Query().Get("apikey") != "k1" {
		t.Fatalf("requests %v", v.reqs)
	}
}

func TestCheckCredentialRefused(t *testing.T) {
	resolve(t, loopbackResolver)
	for _, st := range []int{http.StatusUnauthorized, http.StatusForbidden} {
		v := newVendor(t, map[string]int{"HEAD": st})
		svc := checkClient("acme", "")
		r := one(t, runCheck(t, map[string]string{"D": "https://example.com:" + v.port() + "?auth=basic&user=u&password=hunter2"},
			[]CheckTarget{{Service: svc, Env: "D"}}, v.opts()...))
		wantStatus(t, r, stFailed, "client acme in prod", "refused the credential")
		if strings.Contains(r.GetReason(), "hunter2") {
			t.Fatal("the reason carries the password")
		}
	}
}

func TestCheckVendorErrorIsUnavailable(t *testing.T) {
	resolve(t, loopbackResolver)
	v := newVendor(t, map[string]int{"HEAD": http.StatusServiceUnavailable})
	svc := checkClient("acme", "")
	r := one(t, runCheck(t, map[string]string{"D": "https://example.com:" + v.port() + "?auth=bearer&token=t"},
		[]CheckTarget{{Service: svc, Env: "D"}}, v.opts()...))
	wantStatus(t, r, stUnavailable, "HTTP 503")
}

func TestCheckDNSFailure(t *testing.T) {
	resolve(t, loopbackResolver)
	svc := checkClient("acme", "")
	r := one(t, runCheck(t, map[string]string{"D": "https://api.nowhere.invalid?auth=bearer&token=t"},
		[]CheckTarget{{Service: svc, Env: "D"}}))
	wantStatus(t, r, stFailed, "client acme in prod", "dns: api.nowhere.invalid does not resolve")

	// A resolver that does not answer is not proof of anything.
	resolve(t, func(_ context.Context, host string) ([]string, error) {
		return nil, &net.DNSError{Err: "i/o timeout", Name: host, IsTimeout: true}
	})
	r = one(t, runCheck(t, map[string]string{"D": "https://example.com?auth=bearer&token=t"},
		[]CheckTarget{{Service: svc, Env: "D"}}))
	wantStatus(t, r, stUnavailable, "dns: example.com")
}

func TestCheckTLSFailure(t *testing.T) {
	resolve(t, loopbackResolver)
	v := newVendor(t, nil)
	svc := checkClient("acme", "")
	// No roots for the vendor's certificate: the system's do not know it.
	r := one(t, runCheck(t, map[string]string{"D": "https://example.com:" + v.port() + "?auth=bearer&token=t"},
		[]CheckTarget{{Service: svc, Env: "D"}}))
	wantStatus(t, r, stFailed, "tls: handshake with example.com:"+v.port())
	if len(v.reqs) != 0 {
		t.Fatal("a request went out after a failed handshake")
	}
}

func TestCheckTimeout(t *testing.T) {
	resolve(t, loopbackResolver)
	// Accepts the connection and never speaks TLS.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	var held []net.Conn
	var mu sync.Mutex
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			mu.Lock()
			held = append(held, c)
			mu.Unlock()
		}
	}()
	t.Cleanup(func() {
		mu.Lock()
		defer mu.Unlock()
		for _, c := range held {
			_ = c.Close()
		}
	})
	_, port, _ := net.SplitHostPort(ln.Addr().String())
	svc := checkClient("slow", `check: { timeout: "300ms" }`)
	r := one(t, runCheck(t, map[string]string{"D": "https://example.com:" + port + "?auth=bearer&token=t"},
		[]CheckTarget{{Service: svc, Env: "D"}}))
	wantStatus(t, r, stUnavailable, "client slow in prod", "tls: handshake")
}

func TestCheckConfiguration(t *testing.T) {
	svc := checkClient("acme", "")
	// Unset: deliberately not configured here — reported, nothing checked,
	// nothing failed.
	r := one(t, runCheck(t, nil, []CheckTarget{{Service: svc, Env: "W17_EGRESS_ACME_DSN"}}))
	wantStatus(t, r, checkpb.EgressCheckStatus_EGRESS_CHECK_STATUS_UNCONFIGURED)
	if !strings.Contains(strings.Join(r.GetNotes(), "\n"), "W17_EGRESS_ACME_DSN is empty") {
		t.Fatalf("notes %q", r.GetNotes())
	}
	// A DSN that does not parse; its value never printed.
	r = one(t, runCheck(t, map[string]string{"D": "https://example.com?auth=bearer&token=t&tokn=leak"}, []CheckTarget{{Service: svc, Env: "D"}}))
	wantStatus(t, r, stFailed, "D: egress DSN: unknown parameter")
	if strings.Contains(r.GetReason(), "leak") {
		t.Fatal("the reason carries a value")
	}
	// A client whose check is configuration only contacts nothing.
	cfg := checkClient("cfg", `check: { mode: EGRESS_CHECK_MODE_CONFIG }`)
	r = one(t, runCheck(t, map[string]string{"D": "https://unresolvable.invalid?auth=bearer&token=t"}, []CheckTarget{{Service: cfg, Env: "D"}}))
	wantStatus(t, r, stOK)
}

func TestCheckPerCallDestinationIsConfigurationOnly(t *testing.T) {
	svc := checkClient("hooks", `per_call_destination: true`)
	r := one(t, runCheck(t, map[string]string{"D": "dynamic?timeout=5s"}, []CheckTarget{{Service: svc, Env: "D"}}))
	wantStatus(t, r, stOK)
	if !strings.Contains(strings.Join(r.GetNotes(), "\n"), "no fixed host") {
		t.Fatalf("notes %q", r.GetNotes())
	}
	// A fixed base URL for it is the configuration's failure.
	r = one(t, runCheck(t, map[string]string{"D": "https://example.com"}, []CheckTarget{{Service: svc, Env: "D"}}))
	wantStatus(t, r, stFailed, "dynamic")
}

func TestCheckOperation(t *testing.T) {
	resolve(t, loopbackResolver)
	svc := checkClient("acme", `check: { mode: EGRESS_CHECK_MODE_OPERATION operation: "GetMe" }`)
	v := newVendor(t, map[string]int{"GET /v1/me": http.StatusOK})
	v.body = `{"id":"me"}`
	env := map[string]string{"D": "https://example.com:" + v.port() + "/v1?auth=bearer&token=t"}
	r := one(t, runCheck(t, env, []CheckTarget{{Service: svc, Env: "D"}}, v.opts()...))
	wantStatus(t, r, stOK)
	if len(v.reqs) != 1 || v.reqs[0].URL.Path != "/v1/me" || v.reqs[0].Header.Get("Authorization") != "Bearer t" {
		t.Fatalf("requests %v", v.reqs)
	}

	v = newVendor(t, map[string]int{"GET /v1/me": http.StatusUnauthorized})
	env["D"] = "https://example.com:" + v.port() + "/v1?auth=bearer&token=t"
	r = one(t, runCheck(t, env, []CheckTarget{{Service: svc, Env: "D"}}, v.opts()...))
	wantStatus(t, r, stFailed, "GetMe: HTTP 401")

	v = newVendor(t, map[string]int{"GET /v1/me": http.StatusNotFound})
	env["D"] = "https://example.com:" + v.port() + "/v1?auth=bearer&token=t"
	r = one(t, runCheck(t, env, []CheckTarget{{Service: svc, Env: "D"}}, v.opts()...))
	wantStatus(t, r, stFailed, "GetMe: HTTP 404")

	// An operation the client does not have.
	bad := checkClient("bad", `check: { mode: EGRESS_CHECK_MODE_OPERATION operation: "Nope" }`)
	r = one(t, runCheck(t, env, []CheckTarget{{Service: bad, Env: "D"}}, v.opts()...))
	wantStatus(t, r, stFailed, "Nope")
}

func TestCheckConnectModeSendsNothing(t *testing.T) {
	resolve(t, loopbackResolver)
	svc := checkClient("acme", `check: { mode: EGRESS_CHECK_MODE_CONNECT }`)
	v := newVendor(t, nil)
	r := one(t, runCheck(t, map[string]string{"D": "https://example.com:" + v.port() + "?auth=bearer&token=t"},
		[]CheckTarget{{Service: svc, Env: "D"}}, v.opts()...))
	wantStatus(t, r, stOK)
	if len(v.reqs) != 0 {
		t.Fatalf("requests %v", v.reqs)
	}
}

func TestCheckUnknownClientIsRefused(t *testing.T) {
	conn := inprocgrpc.New()
	if err := RegisterCheck(conn, []CheckTarget{{Service: checkClient("acme", ""), Env: "D"}}, func(string) (string, bool) { return "", false }); err != nil {
		t.Fatal(err)
	}
	_, err := checkpb.NewEgressCheckClient(conn).Check(context.Background(), &checkpb.EgressCheckRequest{Clients: []string{"other"}})
	if err == nil || !strings.Contains(err.Error(), `no client "other"`) {
		t.Fatalf("%v", err)
	}
}

func TestDispatchCheck(t *testing.T) {
	resolve(t, loopbackResolver)
	v := newVendor(t, map[string]int{"HEAD": http.StatusOK})
	good := checkClient("good", "")
	unset := checkClient("unset", "")
	env := map[string]string{"G": "https://example.com:" + v.port() + "?auth=bearer&token=t", "U": "https://example.com?auth=bearer"}
	register := func() func(grpc.ServiceRegistrar) error {
		return func(reg grpc.ServiceRegistrar) error {
			ts := []CheckTarget{{Service: good, Env: "G"}, {Service: unset, Env: "U"}}
			return RegisterCheck(reg, ts, func(k string) (string, bool) { x, ok := env[k]; return x, ok },
				append([]Option{WithEnvironment("staging")}, v.opts()...)...)
		}
	}
	if handled, _ := DispatchCheck(context.Background(), []string{"health"}, register(), &bytes.Buffer{}); handled {
		t.Fatal("another word was taken")
	}
	var out bytes.Buffer
	handled, code := DispatchCheck(context.Background(), []string{CheckCommand}, register(), &out)
	if !handled || code != CheckExitFailed {
		t.Fatalf("%v %d\n%s", handled, code, out.String())
	}
	for _, want := range []string{"environment staging", "ok          good", "FAILED      unset", "client unset in staging: U: egress DSN: auth=bearer needs token="} {
		if !strings.Contains(out.String(), want) {
			t.Fatalf("report lacks %q:\n%s", want, out.String())
		}
	}
	out.Reset()
	if _, code := DispatchCheck(context.Background(), []string{CheckCommand, "--client", "good", "--json"}, register(), &out); code != CheckExitOK ||
		!strings.Contains(out.String(), `"EGRESS_CHECK_STATUS_OK"`) {
		t.Fatalf("%d\n%s", code, out.String())
	}
	out.Reset()
	if _, code := DispatchCheck(context.Background(), []string{CheckCommand, "--client", "nobody"}, register(), &out); code != CheckExitFailed {
		t.Fatalf("%d\n%s", code, out.String())
	}
	if c := CheckExitCode(&checkpb.EgressCheckResponse{Results: []*checkpb.EgressCheckResult{{Status: stOK}, {Status: stUnavailable}}}); c != CheckExitUnavailable {
		t.Fatalf("exit %d", c)
	}
}

// An AWS endpoint answers a request for no action 403 however well it is
// signed: the check proves there is a key to sign with and sends nothing.
func TestCheckSigV4ResolvesTheKeyAndSendsNothing(t *testing.T) {
	resolve(t, loopbackResolver)
	v := newVendor(t, map[string]int{"HEAD": http.StatusForbidden})
	svc := checkClient("acme", "")
	r := one(t, runCheck(t, map[string]string{"D": "https://example.com:" + v.port() + "?auth=aws_sigv4&region=eu-central-1&service=ses&access_key_id=AKID&secret_access_key=hunter2"},
		[]CheckTarget{{Service: svc, Env: "D"}}, v.opts()...))
	wantStatus(t, r, stOK)
	notes := strings.Join(r.GetNotes(), "\n")
	if !strings.Contains(notes, "aws_sigv4: AWS credentials resolved (the DSN's key) — signing for ses in eu-central-1; no request sent") {
		t.Fatalf("notes:\n%s", notes)
	}
	if strings.Contains(notes, "hunter2") || strings.Contains(notes, "AKID") {
		t.Fatal("a note carries the key")
	}
	if len(v.reqs) != 0 {
		t.Fatalf("requests %v, want none", v.reqs)
	}
}
