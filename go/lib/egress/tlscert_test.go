package egress

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/pem"
	"fmt"
	"math/big"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"software.sslmate.com/src/go-pkcs12"

	"github.com/wandering-compiler/sdk/go/service/inprocgrpc"
)

// clientCA issues TLS client certificates for the mutual-TLS tests.
type clientCA struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
	pool *x509.CertPool
}

func newClientCA(t *testing.T) *clientCA {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "bank client CA"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	cert, _ := x509.ParseCertificate(der)
	pool := x509.NewCertPool()
	pool.AddCert(cert)
	return &clientCA{cert: cert, key: key, pool: pool}
}

// issue is a client certificate of the CA and its key.
func (ca *clientCA) issue(t *testing.T, cn string) (*x509.Certificate, *ecdsa.PrivateKey) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano()), Subject: pkix.Name{CommonName: cn},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca.cert, &key.PublicKey, ca.key)
	if err != nil {
		t.Fatal(err)
	}
	cert, _ := x509.ParseCertificate(der)
	return cert, key
}

// p12 is the client certificate as a password-protected PKCS#12 file, in the
// modern (AES) encryption.
func (ca *clientCA) p12(t *testing.T, cn, password string) []byte {
	t.Helper()
	cert, key := ca.issue(t, cn)
	b, err := pkcs12.Modern.Encode(key, cert, []*x509.Certificate{ca.cert}, password)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// mtlsUpstream is an upstream that admits only client certificates of ca,
// recording the common name of each request's certificate; roots trusts its
// server certificate.
func mtlsUpstream(t *testing.T, ca *clientCA, replies ...reply) (*httptest.Server, *upstream, *x509.CertPool) {
	t.Helper()
	up := &upstream{t: t, replies: replies}
	srv := httptest.NewUnstartedServer(up)
	srv.TLS = &tls.Config{ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: ca.pool, MinVersion: tls.VersionTLS12}
	srv.StartTLS()
	t.Cleanup(srv.Close)
	roots := x509.NewCertPool()
	roots.AddCert(srv.Certificate())
	return srv, up, roots
}

func commonName(t *testing.T, up *upstream, i int) string {
	t.Helper()
	r := up.reqs[i]
	if r.TLS == nil || len(r.TLS.PeerCertificates) == 0 {
		return ""
	}
	return r.TLS.PeerCertificates[0].Subject.CommonName
}

func TestParseClientCertificate(t *testing.T) {
	ca := newClientCA(t)
	cert, key := ca.issue(t, "customer")
	for name, enc := range map[string]*pkcs12.Encoder{"modern (AES)": pkcs12.Modern, "legacy (3DES)": pkcs12.Legacy} {
		b, err := enc.Encode(key, cert, []*x509.Certificate{ca.cert}, "s3cret")
		if err != nil {
			t.Fatal(err)
		}
		c, err := ParseClientCertificate(b, "s3cret")
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if c.Leaf.Subject.CommonName != "customer" || len(c.Certificate) != 2 {
			t.Errorf("%s: leaf %q, %d certificates (want the chain too)", name, c.Leaf.Subject.CommonName, len(c.Certificate))
		}
		if _, err := ParseClientCertificate(b, "wrong"); err == nil {
			t.Errorf("%s: a wrong password was taken", name)
		}
	}
	der, _ := x509.MarshalECPrivateKey(key)
	c, err := ParseClientCertificatePEM(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert.Raw}), pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: der}))
	if err != nil || c.Leaf.Subject.CommonName != "customer" {
		t.Errorf("PEM: %v", err)
	}
}

// The deployment's own certificate (the DSN's) is presented in every
// handshake; an upstream that refuses it answers CLIENT_CERT_REJECTED, the
// deployment's to fix (Internal), and is not retried.
func TestClientCertificate_InTheDSN(t *testing.T) {
	ca := newClientCA(t)
	srv, up, roots := mtlsUpstream(t, ca, reply{status: 200, body: `{"id":"o1","status":"paid","customer":"c"}`})
	s := shopWith(t, "")
	in := msgOf(t, s, "GetOrdersByOrderId", `{"orderId":"o1"}`)
	dsnOf := func(p12 []byte) *DSN {
		d, err := ParseDSN(srv.URL + "/v2?tls_p12=" + url.QueryEscape(base64.StdEncoding.EncodeToString(p12)) + "&tls_p12_password=pw")
		if err != nil {
			t.Fatal(err)
		}
		return d
	}
	conn := inprocgrpc.New()
	if err := RegisterClient(conn, s, "", dsnOf(ca.p12(t, "the app", "pw")), WithTLSConfig(&tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12})); err != nil {
		t.Fatal(err)
	}
	if err := conn.Invoke(context.Background(), svcPath+"GetOrdersByOrderId", in, outOf(s, "GetOrdersByOrderId")); err != nil {
		t.Fatal(err)
	}
	if got := commonName(t, up, 0); got != "the app" {
		t.Errorf("presented %q, want the DSN's certificate", got)
	}

	other := newClientCA(t) // a certificate the upstream does not know
	conn = inprocgrpc.New()
	if err := RegisterClient(conn, s, "", dsnOf(other.p12(t, "stranger", "pw")), WithTLSConfig(&tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12})); err != nil {
		t.Fatal(err)
	}
	takeSlept()
	err := conn.Invoke(context.Background(), svcPath+"GetOrdersByOrderId", in, outOf(s, "GetOrdersByOrderId"))
	if status.Code(err) != codes.Internal || info(t, err).GetReason() != ReasonClientCertRejected {
		t.Errorf("a refused DSN certificate: %v", err)
	}
	if len(takeSlept()) != 0 {
		t.Error("a refused certificate was retried")
	}
}

// A customer's certificate comes with the call: each call presents its own,
// over connections kept per certificate, beside the DSN's own API key. A
// call without one, or with one the DSN does not take, is refused before
// anything is sent; a refused one is the caller's to renew.
func TestClientCertificate_PerCall(t *testing.T) {
	ca := newClientCA(t)
	srv, up, roots := mtlsUpstream(t, ca,
		reply{status: 200, body: `{"id":"o1","status":"paid","customer":"c"}`},
		reply{status: 200, body: `{"id":"o1","status":"paid","customer":"c"}`},
		reply{status: 200, body: `{"id":"o1","status":"paid","customer":"c"}`})
	s := shopWith(t, "per_call_credential: true")
	d, err := ParseDSN(srv.URL + "/v2?auth=api_key&key=app-id-1&key_name=X-IBM-Client-Id&tls_cert=per_call")
	if err != nil {
		t.Fatal(err)
	}
	conn := inprocgrpc.New()
	if err := RegisterClient(conn, s, "", d, WithTLSConfig(&tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12})); err != nil {
		t.Fatal(err)
	}
	in := msgOf(t, s, "GetOrdersByOrderId", `{"orderId":"o1"}`)
	call := func(cred *Credential) error {
		return Bind(conn, nil, cred).Invoke(context.Background(), svcPath+"GetOrdersByOrderId", in, outOf(s, "GetOrdersByOrderId"))
	}
	for i, cn := range []string{"alice", "bob", "alice"} {
		c, err := ParseClientCertificate(ca.p12(t, cn, "pw"), "pw")
		if err != nil {
			t.Fatal(err)
		}
		cred := ClientCertificate(c)
		if err := call(&cred); err != nil {
			t.Fatalf("%s: %v", cn, err)
		}
		if got := commonName(t, up, i); got != cn {
			t.Errorf("call %d presented %q, want %q", i, got, cn)
		}
		if got := up.reqs[i].Header.Get("X-IBM-Client-Id"); got != "app-id-1" {
			t.Errorf("call %d: X-IBM-Client-Id = %q, want the DSN's", i, got)
		}
		if s := fmt.Sprintf("%v %+v %#v", cred, cred, cred); strings.Contains(s, cn) || !strings.Contains(s, "client certificate") {
			t.Errorf("the credential printed as %s", s)
		}
	}

	sent := len(up.reqs)
	err = conn.Invoke(context.Background(), svcPath+"GetOrdersByOrderId", in, outOf(s, "GetOrdersByOrderId"))
	if status.Code(err) != codes.FailedPrecondition || info(t, err).GetReason() != ReasonNoCredential {
		t.Errorf("no certificate: %v", err)
	}
	key := APIKey("k")
	if err := call(&key); status.Code(err) != codes.InvalidArgument {
		t.Errorf("an API key for a DSN that has its own: %v", err)
	}
	if len(up.reqs) != sent {
		t.Error("a refused call sent a request")
	}

	stranger, err := ParseClientCertificate(newClientCA(t).p12(t, "stranger", "pw"), "pw")
	if err != nil {
		t.Fatal(err)
	}
	bad := ClientCertificate(stranger)
	err = call(&bad)
	if status.Code(err) != codes.InvalidArgument || info(t, err).GetReason() != ReasonClientCertRejected {
		t.Errorf("a refused customer certificate: %v", err)
	}
}

// A client that takes no certificate with the call refuses one rather than
// drop it.
func TestClientCertificate_NotTakenIsRefused(t *testing.T) {
	conn, up := serve(t, "auth=bearer&token=sk_1")
	c, err := ParseClientCertificate(newClientCA(t).p12(t, "x", "pw"), "pw")
	if err != nil {
		t.Fatal(err)
	}
	cred := ClientCertificate(c)
	err = Bind(conn, nil, &cred).Invoke(context.Background(), svcPath+"GetOrdersByOrderId", msgOf(t, svc, "GetOrdersByOrderId", `{"orderId":"o1"}`), outOf(svc, "GetOrdersByOrderId"))
	if status.Code(err) != codes.InvalidArgument {
		t.Errorf("a certificate for a client that takes none: %v", err)
	}
	if len(up.reqs) != 0 {
		t.Error("it was sent")
	}
}

func TestDSN_ClientCertificateParameters(t *testing.T) {
	ca := newClientCA(t)
	p12 := base64.RawURLEncoding.EncodeToString(ca.p12(t, "app", "pw"))
	if d, err := ParseDSN("https://bank.example?tls_p12=" + p12 + "&tls_p12_password=pw"); err != nil || d.ClientCert == nil {
		t.Errorf("unpadded URL-safe base64: %v", err)
	}
	// A `+` the DSN did not escape reads back as a space.
	std := base64.StdEncoding.EncodeToString(ca.p12(t, "app", "pw"))
	if d, err := ParseDSN("https://bank.example?tls_p12=" + std + "&tls_p12_password=pw"); err != nil || d.ClientCert == nil {
		t.Errorf("standard base64, unescaped: %v", err)
	}
	if d, err := ParseDSN("https://bank.example?auth=bearer&token=per_call&tls_cert=per_call"); err != nil || !d.CertPerCall || !d.PerCall {
		t.Errorf("per call both: %v", err)
	}
	for q, want := range map[string]string{
		"tls_p12=" + p12 + "&tls_p12_password=nope": "tls_p12",
		"tls_p12=!!!":                          "not base64",
		"tls_p12=" + p12 + "&tls_cert=x":       "both tls_p12= and tls_cert=",
		"tls_cert=per_call&tls_p12_password=x": "tls_cert=per_call with a certificate",
		"tls_cert=abc":                         "needs tls_key=",
		"tls_cert=abc&tls_key=def":             "tls_cert",
		"tls_key=def":                          "without a certificate",
		"tls_p12=" + p12 + "&tls_key=x":        "the PKCS#12 file holds the key",
	} {
		if _, err := ParseDSN("https://bank.example?" + q); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: err = %v, want %q", q, err, want)
		}
	}
	d, _ := ParseDSN("https://bank.example?tls_p12=" + p12 + "&tls_p12_password=pw")
	if strings.Contains(d.String(), p12[:20]) || strings.Contains(d.String(), "pw") {
		t.Errorf("the DSN printed its certificate: %s", d)
	}
}

// The boot holds a per-call certificate to the client's declaration.
func TestRegister_PerCallCertificateMustMatch(t *testing.T) {
	if _, err := register(t, shopWith(t, "per_call_credential: true"), "https://x.example?tls_cert=per_call"); err != nil {
		t.Errorf("a client taking a credential, a DSN taking the certificate alone: %v", err)
	}
	if _, err := register(t, shopWith(t, ""), "https://x.example?tls_cert=per_call"); err == nil || !strings.Contains(err.Error(), "tls_cert=per_call") {
		t.Errorf("a client taking nothing with the call: %v", err)
	}
}
