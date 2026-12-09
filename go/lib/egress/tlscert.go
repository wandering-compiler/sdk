package egress

import (
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"

	"software.sslmate.com/src/go-pkcs12"
)

// A TLS client certificate (mutual TLS): the upstream asks the client to
// prove who it is in the handshake. The certificate is either the
// deployment's own, in the DSN (`tls_p12=` + `tls_p12_password=`, or
// `tls_cert=` + `tls_key=` in PEM), or a customer's, brought with each call
// (`tls_cert=per_call` and a [Credential] carrying one). Nothing prints a
// certificate's key; spans and logs see neither.

// ParseClientCertificate reads a PKCS#12 file (.p12 / .pfx) protected by
// password: its key, its certificate and the chain it carries. AES-encrypted
// files (what OpenSSL 3 and the banks' portals write) and the legacy ones
// alike.
func ParseClientCertificate(p12 []byte, password string) (*tls.Certificate, error) {
	key, leaf, chain, err := pkcs12.DecodeChain(p12, password)
	if err != nil {
		return nil, fmt.Errorf("egress: the PKCS#12 client certificate cannot be read: %w", err)
	}
	return certificateOf(key, leaf, chain)
}

// ParseClientCertificatePEM reads a client certificate and its key in PEM:
// the certificate block may be followed by its chain.
func ParseClientCertificatePEM(certPEM, keyPEM []byte) (*tls.Certificate, error) {
	c, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		return nil, fmt.Errorf("egress: the PEM client certificate cannot be read: %w", err)
	}
	if c.Leaf == nil && len(c.Certificate) > 0 {
		if c.Leaf, err = x509.ParseCertificate(c.Certificate[0]); err != nil {
			return nil, fmt.Errorf("egress: the PEM client certificate cannot be read: %w", err)
		}
	}
	return &c, nil
}

func certificateOf(key any, leaf *x509.Certificate, chain []*x509.Certificate) (*tls.Certificate, error) {
	if leaf == nil || key == nil {
		return nil, errors.New("egress: the PKCS#12 file holds no certificate with its key")
	}
	c := &tls.Certificate{Certificate: [][]byte{leaf.Raw}, PrivateKey: key, Leaf: leaf}
	for _, ca := range chain {
		c.Certificate = append(c.Certificate, ca.Raw)
	}
	return c, nil
}

// certID is a certificate's identity, for pooling connections per
// certificate and keying tokens: the hash of its chain, never its key.
func certID(c *tls.Certificate) string {
	if c == nil {
		return ""
	}
	h := sha256.New()
	for _, der := range c.Certificate {
		_, _ = h.Write(der)
		_, _ = h.Write([]byte{0})
	}
	return hex.EncodeToString(h.Sum(nil))
}

// maxCertClients bounds the clients kept per certificate: one customer's
// connections are reused across their calls, and an unused one is dropped
// first.
const maxCertClients = 256

// certClients are a caller's HTTP clients, one per client certificate a call
// brought, each over a copy of the caller's transport presenting it.
type certClients struct {
	mu      sync.Mutex
	base    *http.Transport
	byCert  map[string]*http.Client
	order   []string // least recently used first
	redirct func(*http.Request, []*http.Request) error
}

func (cc *certClients) client(c *tls.Certificate) *http.Client {
	id := certID(c)
	cc.mu.Lock()
	defer cc.mu.Unlock()
	if hc, ok := cc.byCert[id]; ok {
		for i, o := range cc.order {
			if o == id {
				cc.order = append(append(cc.order[:i:i], cc.order[i+1:]...), id)
				break
			}
		}
		return hc
	}
	if len(cc.order) >= maxCertClients {
		old := cc.order[0]
		cc.order = cc.order[1:]
		if t, ok := cc.byCert[old].Transport.(*http.Transport); ok {
			t.CloseIdleConnections()
		}
		delete(cc.byCert, old)
	}
	t := cc.base.Clone()
	t.TLSClientConfig = withCertificate(t.TLSClientConfig, c)
	hc := &http.Client{Transport: t, CheckRedirect: cc.redirct}
	cc.byCert[id] = hc
	cc.order = append(cc.order, id)
	return hc
}

// withCertificate is cfg (nil: the defaults) presenting c.
func withCertificate(cfg *tls.Config, c *tls.Certificate) *tls.Config {
	if cfg == nil {
		cfg = &tls.Config{MinVersion: tls.VersionTLS12}
	} else {
		cfg = cfg.Clone()
	}
	cfg.Certificates = []tls.Certificate{*c}
	return cfg
}

// certRejected says whether err is the upstream refusing the client
// certificate in the handshake: a TLS alert about the certificate, which
// TLS 1.3 delivers on the first read rather than in the handshake itself.
// crypto/tls reports a received alert as `remote error: tls: <alert>` with
// a type of its own, so the alert is read from that text too.
func certRejected(err error) bool {
	if err == nil {
		return false
	}
	var alert tls.AlertError
	if errors.As(err, &alert) {
		switch alert {
		case 42, 43, 44, 45, 46, 48, 49, 116:
			return true
		}
		return false
	}
	msg := err.Error()
	for _, a := range certAlerts {
		if strings.Contains(msg, "remote error: tls: "+a) {
			return true
		}
	}
	return false
}

// certAlerts are crypto/tls's texts of the alerts about a certificate:
// bad_certificate (42), unsupported_certificate (43), certificate_revoked
// (44), certificate_expired (45), certificate_unknown (46), unknown_ca (48),
// access_denied (49), certificate_required (116).
var certAlerts = []string{
	"bad certificate", "unsupported certificate", "revoked certificate", "expired certificate",
	"unknown certificate", "unknown certificate authority", "access denied", "certificate required",
}
