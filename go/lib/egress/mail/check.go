package mail

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/smtp"
	"net/textproto"
	"net/url"
	"strconv"
	"strings"
	"time"

	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"

	"github.com/wandering-compiler/sdk/go/lib/httpheader"
)

// CheckError is a mail client's check that did not pass. Unavailable: the
// server or the API did not answer in a way that tells (a timeout, a
// refused connection, an SMTP 4xx, an HTTP 5xx or 429) — not proof of a
// misconfiguration. Otherwise the configuration is wrong: a host that does
// not exist, a certificate that does not verify, a login or key the
// provider refused. The message never carries the credential.
type CheckError struct {
	Unavailable bool
	Msg         string
}

func (f *CheckError) Error() string { return f.Msg }

func checkFailed(format string, args ...any) *CheckError {
	return &CheckError{Msg: fmt.Sprintf(format, args...)}
}

func checkUnavailable(format string, args ...any) *CheckError {
	return &CheckError{Unavailable: true, Msg: fmt.Sprintf(format, args...)}
}

// Check proves dsn works without sending anything: an SMTP server is
// connected to, greeted (EHLO), upgraded to TLS (STARTTLS, or smtps://'s
// implicit TLS) and logged in to (AUTH) when the DSN carries a login, then
// left (QUIT) — no MAIL FROM. An API provider is asked for its account or
// identity: Postmark GET /server, SendGrid GET /v3/scopes, Mailgun GET
// /v3/domains/<domain>, Resend GET /domains, Brevo GET /v3/account, SES
// GET /v2/email/account (signed). A 401 or 403 fails the check — except
// where a key the provider restricts to sending is refused only for reading
// (Resend's restricted_api_key, SES's AccessDenied on an identity without
// ses:GetAccount), which passes with a note.
//
// notes say what was done, one step a line; the error is a *CheckError.
// ctx bounds the whole check.
func Check(ctx context.Context, dsn *DSN, opts ...Option) (notes []string, err error) {
	var o options
	for _, opt := range opts {
		opt(&o)
	}
	switch dsn.Provider {
	case SMTP, SMTPS:
		dial := o.dial
		if dial == nil {
			d := &net.Dialer{}
			dial = d.DialContext
		}
		s := &smtpSender{dsn: dsn, tls: o.tls, dial: dial}
		return s.check(ctx)
	case Postmark, SendGrid, Mailgun, Resend, Brevo, SES:
		rt := o.transport
		if rt == nil {
			t := http.DefaultTransport.(*http.Transport).Clone()
			if o.tls != nil {
				t.TLSClientConfig = o.tls.Clone()
			}
			rt = t
		}
		a := &apiSender{dsn: dsn, http: &http.Client{Transport: rt,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}
		if dsn.Provider == SES {
			creds, err := sesCredentials(dsn)
			if err != nil {
				return nil, checkFailed("ses://: %v", err)
			}
			a.creds = creds
		}
		return a.check(ctx)
	}
	return nil, checkFailed("unknown provider %q", dsn.Provider)
}

// check is the SMTP conversation up to AUTH.
func (s *smtpSender) check(ctx context.Context) ([]string, error) {
	var notes []string
	addr := net.JoinHostPort(s.dsn.Host, s.dsn.Port)
	conn, err := s.dial(ctx, "tcp", addr)
	if err != nil {
		return notes, netFailure("connect to "+addr, err)
	}
	defer func() { _ = conn.Close() }()
	notes = append(notes, "tcp: connected to "+addr)
	if dl, ok := ctx.Deadline(); ok {
		_ = conn.SetDeadline(dl)
	}
	stopWatch := context.AfterFunc(ctx, func() { _ = conn.SetDeadline(time.Unix(1, 0)) })
	defer stopWatch()
	if s.dsn.Provider == SMTPS {
		tc := tls.Client(conn, s.tlsConfig())
		if err := tc.HandshakeContext(ctx); err != nil {
			return notes, netFailure("TLS with "+addr, err)
		}
		conn = tc
		notes = append(notes, "tls: implicit TLS with "+addr)
	}
	c, err := smtp.NewClient(conn, s.dsn.Host)
	if err != nil {
		return notes, smtpFailure("greeting", err)
	}
	defer func() { _ = c.Close() }()
	helo := s.dsn.HELO
	if helo == "" {
		helo = "localhost"
	}
	if err := c.Hello(helo); err != nil {
		return notes, smtpFailure("EHLO", err)
	}
	notes = append(notes, "smtp: EHLO answered")
	if s.dsn.Provider == SMTP && !s.dsn.PlainText {
		if ok, _ := c.Extension("STARTTLS"); !ok {
			return notes, checkFailed("%s does not offer STARTTLS, which smtp:// requires (smtps:// for implicit TLS)", addr)
		}
		if err := c.StartTLS(s.tlsConfig()); err != nil {
			return notes, netFailure("STARTTLS with "+addr, err)
		}
		notes = append(notes, "tls: STARTTLS with "+addr)
	}
	if s.dsn.User == "" {
		notes = append(notes, "auth: the DSN carries no login — none presented")
	} else {
		if err := c.Auth(smtp.PlainAuth("", s.dsn.User, s.dsn.Password, s.dsn.Host)); err != nil {
			return notes, smtpFailure("AUTH", err)
		}
		notes = append(notes, "auth: the server accepted the login")
	}
	_ = c.Quit()
	return notes, nil
}

// smtpFailure is an SMTP reply's failure: a 4xx is temporary (the server
// may answer differently in a minute), anything else — a 535 to AUTH above
// all — is the configuration.
func smtpFailure(stage string, err error) error {
	var tp *textproto.Error
	if errors.As(err, &tp) {
		if tp.Code >= 400 && tp.Code < 500 {
			return checkUnavailable("%s: the server answered %d (temporary)", stage, tp.Code)
		}
		if stage == "AUTH" {
			return checkFailed("AUTH: the server refused the login (%d)", tp.Code)
		}
		return checkFailed("%s: the server answered %d", stage, tp.Code)
	}
	return netFailure(stage, err)
}

// accountEndpoint is the read-only request whose answer says the key is
// the account's.
func (d *DSN) accountEndpoint() string {
	base := d.baseURL()
	switch d.Provider {
	case Postmark:
		return base + "/server"
	case SendGrid:
		return base + "/v3/scopes"
	case Mailgun:
		return base + "/v3/domains/" + url.PathEscape(d.Host)
	case Resend:
		return base + "/domains"
	case Brevo:
		return base + "/v3/account"
	case SES:
		return base + "/v2/email/account"
	}
	return base
}

// check asks the provider for the account its key belongs to.
func (a *apiSender) check(ctx context.Context) ([]string, error) {
	target := a.dsn.accountEndpoint()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return nil, checkFailed("the API's URL: %v", err)
	}
	req.Header.Set(httpheader.Accept, "application/json")
	switch a.dsn.Provider {
	case Postmark:
		req.Header.Set("X-Postmark-Server-Token", a.dsn.Password)
	case SendGrid, Resend:
		req.Header.Set(httpheader.Authorization, "Bearer "+a.dsn.Password)
	case Mailgun:
		req.SetBasicAuth("api", a.dsn.Password)
	case Brevo:
		req.Header.Set("api-key", a.dsn.Password)
	case SES:
		creds, err := a.creds.Retrieve(ctx)
		if err != nil {
			return nil, checkFailed("ses://: no AWS credentials: %v", err)
		}
		sum := sha256.Sum256(nil)
		if err := v4.NewSigner().SignHTTP(ctx, creds, req, hex.EncodeToString(sum[:]), "ses", a.dsn.Region, time.Now()); err != nil {
			return nil, checkFailed("ses://: signing the request: %v", err)
		}
	}
	what := "GET " + req.URL.Path
	resp, err := a.http.Do(req)
	if err != nil {
		return nil, netFailure(what+" on "+req.URL.Host, unwrapURL(err))
	}
	defer func() { _ = resp.Body.Close() }()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, maxErrorBody))
	st := resp.StatusCode
	switch {
	case st/100 == 2:
		return []string{what + ": HTTP " + strconv.Itoa(st) + " — the provider accepted the key"}, nil
	case st == http.StatusUnauthorized && a.dsn.Provider == Resend && strings.Contains(string(body), "restricted_api_key"):
		return []string{what + ": HTTP 401 restricted_api_key — a sending-only key, which may not read the account; the key itself was recognised"}, nil
	case st == http.StatusForbidden && a.dsn.Provider == SES && strings.Contains(string(body), "AccessDenied"):
		return []string{what + ": HTTP 403 AccessDenied — the signature was accepted; the identity may not call ses:GetAccount"}, nil
	case st == http.StatusUnauthorized || st == http.StatusForbidden:
		return nil, checkFailed("%s: HTTP %d — the provider refused the key", what, st)
	case st == http.StatusTooManyRequests || st >= 500:
		return nil, checkUnavailable("%s: HTTP %d", what, st)
	}
	return nil, checkFailed("%s: HTTP %d", what, st)
}

// unwrapURL drops net/http's *url.Error, whose text is the whole URL.
func unwrapURL(err error) error {
	var ue *url.Error
	for errors.As(err, &ue) {
		err = ue.Err
	}
	return err
}

// netFailure classifies a network error: a name that does not exist or a
// certificate that does not verify is the configuration; anything else (a
// timeout, a refused or reset connection, a resolver that did not answer)
// may be the other side's.
func netFailure(what string, err error) error {
	err = unwrapURL(err)
	if ConfigurationError(err) {
		return checkFailed("%s: %s", what, transportText(err))
	}
	return checkUnavailable("%s: %s", what, transportText(err))
}

// ConfigurationError reports a network error that is the configuration's
// and not the network's: a host name that does not exist (NXDOMAIN) or a
// certificate that does not verify for it.
func ConfigurationError(err error) bool {
	var dns *net.DNSError
	if errors.As(err, &dns) {
		return dns.IsNotFound
	}
	var verify *tls.CertificateVerificationError
	var unknown x509.UnknownAuthorityError
	var host x509.HostnameError
	var invalid x509.CertificateInvalidError
	return errors.As(err, &verify) || errors.As(err, &unknown) || errors.As(err, &host) || errors.As(err, &invalid)
}
