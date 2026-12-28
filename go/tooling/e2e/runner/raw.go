package runner

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"mime/multipart"
	"net"
	"net/http"
	"net/textproto"
	"net/url"
	"os"
	"strings"
	"time"
)

// RawCaller sends a request exactly as given: the verb, the path (never
// cleaned, so `//`, `%2e`, `;` and a trailing `/` reach the server as
// written), the headers and the body. It is the transport of probes that
// must control what an ordinary caller normalizes — an undeclared verb, a
// method-override header, a path variant, a content type the route does
// not declare, a spoofed Host. It judges nothing.
type RawCaller struct {
	BaseURL string
	Client  *http.Client

	signer Signer
}

// NewRawCaller builds a raw caller against baseURL. A nil client uses
// http.DefaultClient. Redirects are never followed: a probe reads the
// redirect itself.
func NewRawCaller(baseURL string, client *http.Client) *RawCaller {
	gateHost(baseURL)
	if client == nil {
		client = http.DefaultClient
	}
	noFollow := *client
	noFollow.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return &RawCaller{BaseURL: strings.TrimRight(baseURL, "/"), Client: &noFollow}
}

// WithSigner makes a request carrying a token carry a device proof for it
// (see RESTCaller.WithSigner). It returns c.
func (c *RawCaller) WithSigner(s Signer) *RawCaller {
	c.Client = s.Client(c.Client, c.BaseURL)
	c.signer = s
	return c
}

// RawRequest is a request as it goes on the wire.
type RawRequest struct {
	// Method is sent as written ("PROPFIND", "get" and "" — GET — all
	// reach the server).
	Method string
	// Path is the request target's path and query, sent verbatim
	// (`/api//v1/notes/%2e%2e/x;y?limit=-1`).
	Path string
	// Host, when set, replaces the Host header (the connection still goes
	// to BaseURL).
	Host string
	// Header are sent as given; an Authorization here wins over Token.
	Header http.Header
	// Body is sent as given; nil sends none.
	Body []byte
	// Token is the bearer the request carries ("" for none); on a signing
	// caller it goes out as DPoP with its proof.
	Token string
}

// RawResponse is what came back, unparsed.
type RawResponse struct {
	Status int
	Header http.Header
	Body   []byte
	Proto  string
}

// Do sends req and returns the answer, whatever its status. The error is a
// transport failure only.
func (c *RawCaller) Do(ctx context.Context, req RawRequest) (*RawResponse, error) {
	base, err := url.Parse(c.BaseURL)
	if err != nil {
		return nil, fmt.Errorf("raw: base URL %q: %w", c.BaseURL, err)
	}
	method := req.Method
	if method == "" {
		method = http.MethodGet
	}
	path := req.Path
	if !strings.HasPrefix(path, "/") {
		path = "/" + path
	}
	var body io.Reader
	if req.Body != nil {
		body = bytes.NewReader(req.Body)
	}
	if c.signer != nil {
		ctx = withCallAuth(ctx, req.Token, false)
	}
	hr, err := http.NewRequestWithContext(ctx, method, base.Scheme+"://"+base.Host+"/", body)
	if err != nil {
		return nil, fmt.Errorf("raw %s %s: %w", method, path, err)
	}
	// Opaque keeps the path byte for byte: net/http writes it as the
	// request target without cleaning or re-escaping it. A target starting
	// with `//` it would take for `//host/path`, so that one goes out in
	// absolute form with the host named: the server reads the path as
	// written.
	rawPath, rawQuery, _ := strings.Cut(path, "?")
	hr.URL.Opaque = strings.TrimRight(base.Path, "/") + rawPath
	if strings.HasPrefix(hr.URL.Opaque, "//") {
		host := base.Host
		if req.Host != "" {
			host = req.Host
		}
		hr.URL.Opaque = "//" + host + hr.URL.Opaque
	}
	hr.URL.RawQuery = rawQuery
	for k, vs := range req.Header {
		for _, v := range vs {
			hr.Header.Add(k, v)
		}
	}
	if req.Token != "" && c.signer == nil && hr.Header.Get("Authorization") == "" {
		hr.Header.Set("Authorization", "Bearer "+req.Token)
	}
	if req.Host != "" {
		hr.Host = req.Host
	}
	resp, err := c.Client.Do(hr)
	if err != nil {
		return nil, fmt.Errorf("raw %s %s: %w", method, path, err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	return &RawResponse{Status: resp.StatusCode, Header: resp.Header, Body: raw, Proto: resp.Proto}, nil
}

// MultipartPart is one part of a multipart body, every byte of it the
// caller's: the field name, the filename (sent as written, traversal
// sequences included), the part's own Content-Type and the content. A part
// without a Filename is an ordinary form field.
type MultipartPart struct {
	Field       string
	Filename    string
	ContentType string
	Data        []byte
}

// MultipartBody encodes parts as `multipart/form-data`, in order, and
// returns the body and its Content-Type. Unlike a scenario's file parts,
// nothing is rendered or normalized: an upload probe sends the magic bytes
// and the declared type it chooses.
func MultipartBody(parts []MultipartPart) ([]byte, string, error) {
	var buf bytes.Buffer
	w := multipart.NewWriter(&buf)
	for _, p := range parts {
		h := textproto.MIMEHeader{}
		disp := fmt.Sprintf(`form-data; name=%q`, p.Field)
		if p.Filename != "" {
			disp += fmt.Sprintf(`; filename=%q`, p.Filename)
		}
		h.Set("Content-Disposition", disp)
		if p.ContentType != "" {
			h.Set("Content-Type", p.ContentType)
		} else if p.Filename != "" {
			h.Set("Content-Type", "application/octet-stream")
		}
		pw, err := w.CreatePart(h)
		if err != nil {
			return nil, "", fmt.Errorf("multipart part %q: %w", p.Field, err)
		}
		if _, err := pw.Write(p.Data); err != nil {
			return nil, "", fmt.Errorf("multipart part %q: %w", p.Field, err)
		}
	}
	if err := w.Close(); err != nil {
		return nil, "", err
	}
	return buf.Bytes(), w.FormDataContentType(), nil
}

// Upload sends parts to a multipart route of the surface (a REST endpoint
// with Multipart routing) as the REST caller sends a call: the path and
// query from input, the credential and the device proof as on Call. The
// answer is decoded like Call's, and a refusal is a *CallError.
func (c *RESTCaller) Upload(ctx context.Context, ep Endpoint, input map[string]any, token string, headers map[string]string, parts []MultipartPart) (map[string]any, error) {
	body, ct, err := MultipartBody(parts)
	if err != nil {
		return nil, fmt.Errorf("rest %s: %w", ep.Ref, err)
	}
	h := map[string]string{}
	for k, v := range headers {
		h[k] = v
	}
	h["Content-Type"] = ct
	return c.call(ctx, ep, input, token, h, "", nil, body)
}

// TLSProbe is one TLS handshake attempt against a listener: the versions it
// offers and whom it verifies the certificate for.
type TLSProbe struct {
	// Addr is host:port.
	Addr string
	// ServerName is the SNI and the name the certificate is verified for
	// ("" = Addr's host).
	ServerName string
	// MinVersion and MaxVersion bound what the client offers
	// (tls.VersionTLS10 … tls.VersionTLS13; 0 = the library's default).
	MinVersion, MaxVersion uint16
	// RootCAs verifies the chain (nil = the system's).
	RootCAs *x509.CertPool
	// Timeout bounds the dial and the handshake (0: 10 s).
	Timeout time.Duration
}

// TLSResult is what a handshake showed.
type TLSResult struct {
	// Handshake: the server completed a handshake with the offered
	// versions.
	Handshake bool
	// Version and CipherSuite are the negotiated ones.
	Version     uint16
	CipherSuite uint16
	// Certificates are the server's chain, leaf first.
	Certificates []*x509.Certificate
	// VerifyError is why the chain does not verify for ServerName (nil:
	// it does).
	VerifyError error
}

// ProbeTLS makes one handshake offering exactly the probe's versions and
// reports what the server accepted. The handshake itself skips chain
// verification so that a server answering an old version is seen as doing
// so; the chain is then verified explicitly against RootCAs for
// ServerName, and the outcome is VerifyError — never silently accepted.
// The error is a dial failure or a handshake that timed out; a refused
// handshake is Handshake false.
func ProbeTLS(ctx context.Context, p TLSProbe) (TLSResult, error) {
	timeout := p.Timeout
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	host, _, err := net.SplitHostPort(p.Addr)
	if err != nil {
		return TLSResult{}, fmt.Errorf("tls probe %s: %w", p.Addr, err)
	}
	name := p.ServerName
	if name == "" {
		name = host
	}
	d := &net.Dialer{Timeout: timeout}
	raw, err := d.DialContext(ctx, "tcp", p.Addr)
	if err != nil {
		return TLSResult{}, fmt.Errorf("tls probe %s: %w", p.Addr, err)
	}
	defer func() { _ = raw.Close() }()
	_ = raw.SetDeadline(time.Now().Add(timeout))
	// #nosec G402 -- the probe must see what an old or misconfigured server answers; the chain is verified explicitly below and reported, never trusted.
	conn := tls.Client(raw, &tls.Config{
		ServerName:         name,
		MinVersion:         p.MinVersion,
		MaxVersion:         p.MaxVersion,
		InsecureSkipVerify: true,
	})
	if err := conn.HandshakeContext(ctx); err != nil {
		// Silence is no refusal: a server that stalled was not seen to
		// refuse the offered versions.
		var ne net.Error
		if ctx.Err() != nil || errors.Is(err, os.ErrDeadlineExceeded) || errors.As(err, &ne) && ne.Timeout() {
			return TLSResult{}, fmt.Errorf("tls probe %s: the handshake did not finish: %w", p.Addr, err)
		}
		// Whatever the server said (an alert, a reset), it completed no
		// handshake with the offered versions.
		return TLSResult{}, nil
	}
	st := conn.ConnectionState()
	res := TLSResult{Handshake: true, Version: st.Version, CipherSuite: st.CipherSuite, Certificates: st.PeerCertificates}
	if len(st.PeerCertificates) == 0 {
		res.VerifyError = errors.New("the server sent no certificate")
		return res, nil
	}
	inter := x509.NewCertPool()
	for _, c := range st.PeerCertificates[1:] {
		inter.AddCert(c)
	}
	_, res.VerifyError = st.PeerCertificates[0].Verify(x509.VerifyOptions{DNSName: name, Roots: p.RootCAs, Intermediates: inter})
	return res, nil
}
