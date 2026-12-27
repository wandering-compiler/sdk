package egress

import (
	"crypto/tls"
	"encoding/base64"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// Auth is how a client authenticates to its upstream.
type Auth string

const (
	AuthNone   Auth = "none"
	AuthBearer Auth = "bearer"
	AuthBasic  Auth = "basic"
	AuthAPIKey Auth = "api_key"
	// AuthOAuth2CC is the OAuth 2.0 client-credentials grant (RFC 6749,
	// section 4.4): the client trades its id and secret at token_url for a
	// bearer token, which oauth2.go caches, renews ahead of expiry and
	// replaces once on a 401.
	AuthOAuth2CC Auth = "oauth2_cc"
	// AuthAWSSigV4 signs every request with AWS Signature Version 4
	// (sigv4.go): region= and service= name the scope, and the key is the
	// DSN's (access_key_id=, secret_access_key=, optional session_token=)
	// or else the default AWS credential chain, as ses:// mail finds it.
	AuthAWSSigV4 Auth = "aws_sigv4"
)

// DSN is a client's connection string, parsed:
//
//	https://api.example.com/v1?auth=bearer&token=…&timeout=10s&max_attempts=3&deadline=30s&max_parallel=32
//
// The base URL is everything but the query; the query holds the connection
// parameters. The whole string is a secret (it carries the credential), so
// nothing here prints it: [DSN.String] masks it.
type DSN struct {
	Base *url.URL // scheme, host, optional port and path prefix; no query

	Auth Auth
	// Token is the bearer token.
	Token string
	// User and Password are basic auth — from the parameters or the URL's
	// userinfo.
	User, Password string
	// Key is the API key, sent in the header (default), the query parameter
	// or the path parameter KeyName — in the path only for a key that comes
	// with the call (the client's proto names the parameter,
	// credential_path_param).
	Key, KeyName string
	KeyInQuery   bool
	KeyInPath    bool

	// The client-credentials grant (auth=oauth2_cc): where the token comes
	// from, the client's id and secret (per_call: they come with the call),
	// scope / audience when the token endpoint wants them, and further form
	// fields of the token request (token_param.<name>=<value>, e.g. an
	// application_id). ClientAuthInBody sends the id and secret as form
	// fields instead of HTTP Basic (client_auth=body).
	TokenURL               *url.URL
	ClientID, ClientSecret string
	Scope, Audience        string
	TokenParams            url.Values
	ClientAuthInBody       bool

	// AWS Signature Version 4 (auth=aws_sigv4): the signing scope, and the
	// key when the DSN carries one (empty: the default AWS credential chain).
	Region, Service                            string
	AccessKeyID, SecretAccessKey, SessionToken string

	// Timeout bounds one attempt; zero = the default.
	Timeout time.Duration
	// MaxAttempts bounds the attempts of a retryable call; zero = the default.
	MaxAttempts int
	// Deadline bounds the whole call, every attempt and back-off included
	// (deadline=); zero = TotalTimeout. How long an upstream slow by nature
	// may take is the deployment's call; the caller's own deadline still
	// applies when it is shorter.
	Deadline time.Duration
	// Proxy is a static egress proxy; nil = none (not even the environment's).
	Proxy *url.URL

	// PerCall: the credential is written `per_call` — it comes with each
	// call (a client declaring per_call_credential), never from the DSN.
	PerCall bool

	// ClientCert is the deployment's own TLS client certificate, presented
	// to the upstream in every handshake (`tls_p12=` + `tls_p12_password=`,
	// or `tls_cert=` + `tls_key=` in PEM). CertPerCall: `tls_cert=per_call`,
	// a customer's certificate comes with each call (tlscert.go).
	ClientCert  *tls.Certificate
	CertPerCall bool

	// Dynamic: the DSN is `dynamic?…`, a policy without an address — the
	// destination comes with each call (per_call_destination). Base is nil.
	Dynamic bool
	// Allow are the address classes a dynamic destination may resolve to
	// beyond the public internet: "private", "loopback", "link_local".
	Allow map[string]bool
	// Budget is how many consecutive failures suspend one destination;
	// Cooldown how long the first suspension lasts (it doubles, to
	// MaxCooldown, while the destination keeps failing). Zero = defaults.
	Budget   int
	Cooldown time.Duration

	// MaxParallel is the ceiling of each destination host's adaptive
	// concurrency limit (`max_parallel=`): attempts beyond the current
	// limit wait for a slot, and the limit falls when the upstream slows
	// down, refuses (429, 502, 503, 504) or cannot be reached. Zero =
	// DefaultMaxParallel. Unlimited: `max_parallel=0`, no limit at all.
	MaxParallel int
	Unlimited   bool
	// Headers are fixed request headers (`header.<Name>=<value>`), sent on
	// every call and on the oauth2_cc token request (headers.go).
	Headers http.Header

	// LoadService names the upstream as the load store knows it
	// (`load_service=`, e.g. another w17 binary): when this process reports
	// its load, that service's pressure holds the limit too, so calls back
	// off a saturated upstream before its answers slow down.
	LoadService string
}

// PerCallValue is how a DSN writes a credential that comes with the call.
const PerCallValue = "per_call"

// The address classes a dynamic DSN's allow= may name.
var allowClasses = map[string]bool{"private": true, "loopback": true, "link_local": true}

// ParseDSN reads a DSN. An unknown parameter, or one that does not belong to
// the auth scheme, is an error: a misspelt `tokn=` must not quietly send
// requests without a credential.
func ParseDSN(s string) (*DSN, error) {
	u, err := url.Parse(s)
	if err != nil {
		return nil, fmt.Errorf("egress DSN: not a URL")
	}
	dynamic := u.Scheme == "" && u.Host == "" && u.Path == "dynamic"
	if !dynamic {
		if u.Scheme != "https" && u.Scheme != "http" {
			return nil, fmt.Errorf("egress DSN: scheme %q, want https (or http), or `dynamic?…` for a client whose destination comes with the call", u.Scheme)
		}
		if u.Host == "" {
			return nil, fmt.Errorf("egress DSN: no host")
		}
	}
	q := u.Query()
	d := &DSN{Auth: AuthNone, Dynamic: dynamic}
	if a := q.Get("auth"); a != "" {
		d.Auth = Auth(a)
	}
	allowed := map[string]bool{"auth": true, "timeout": true, "max_attempts": true, "deadline": true, "proxy": true,
		"tls_p12": true, "tls_p12_password": true, "tls_cert": true, "tls_key": true,
		"max_parallel": true, "load_service": true}
	if dynamic {
		allowed["allow"], allowed["budget"], allowed["cooldown"] = true, true, true
	}
	switch d.Auth {
	case AuthNone:
	case AuthBearer:
		allowed["token"] = true
		if d.Token = q.Get("token"); d.Token == "" {
			return nil, fmt.Errorf("egress DSN: auth=bearer needs token= (token=per_call when it comes with the call)")
		}
		if d.Token == PerCallValue {
			d.Token, d.PerCall = "", true
		}
	case AuthBasic:
		allowed["user"], allowed["password"] = true, true
		d.User, d.Password = q.Get("user"), q.Get("password")
		if u.User != nil {
			if d.User != "" {
				return nil, fmt.Errorf("egress DSN: basic credentials in both the URL and user=")
			}
			d.User = u.User.Username()
			d.Password, _ = u.User.Password()
		}
		if d.User == "" {
			return nil, fmt.Errorf("egress DSN: auth=basic needs user= (or userinfo in the URL; user=per_call when it comes with the call)")
		}
		if d.User == PerCallValue {
			if d.Password != "" && d.Password != PerCallValue {
				return nil, fmt.Errorf("egress DSN: user=per_call with a password — both come with the call")
			}
			d.User, d.Password, d.PerCall = "", "", true
		} else if d.Password == PerCallValue {
			return nil, fmt.Errorf("egress DSN: password=per_call with a fixed user — write user=per_call, and the call brings both")
		}
	case AuthAPIKey:
		allowed["key"], allowed["in"], allowed["key_name"] = true, true, true
		if d.Key = q.Get("key"); d.Key == "" {
			return nil, fmt.Errorf("egress DSN: auth=api_key needs key= (key=per_call when it comes with the call)")
		}
		if d.Key == PerCallValue {
			d.Key, d.PerCall = "", true
		}
		switch in := q.Get("in"); in {
		case "", "header":
		case "query":
			d.KeyInQuery = true
		case "path":
			d.KeyInPath = true
		default:
			return nil, fmt.Errorf("egress DSN: in=%q, want header, query or path", in)
		}
		d.KeyName = q.Get("key_name")
		switch {
		case d.KeyInPath && d.KeyName == "":
			return nil, fmt.Errorf("egress DSN: in=path needs key_name= (the path parameter the key fills, as the client's proto names it)")
		case d.KeyInPath && !d.PerCall:
			// A fixed key in the path is a path, not a credential: write the
			// base URL with it, or take it with the call.
			return nil, fmt.Errorf("egress DSN: in=path is for a key that comes with the call (key=per_call)")
		case d.KeyName == "":
			d.KeyName = "X-API-Key"
		}
	case AuthOAuth2CC:
		for _, k := range []string{"token_url", "client_id", "client_secret", "scope", "audience", "client_auth"} {
			allowed[k] = true
		}
		if err := d.parseOAuth2CC(q, allowed); err != nil {
			return nil, err
		}
	case AuthAWSSigV4:
		for _, k := range []string{"region", "service", "access_key_id", "secret_access_key", "session_token"} {
			allowed[k] = true
		}
		if err := d.parseSigV4(q); err != nil {
			return nil, err
		}
	default:
		return nil, fmt.Errorf("egress DSN: auth=%q, want none, bearer, basic, api_key, oauth2_cc or aws_sigv4", d.Auth)
	}
	if err := d.parseHeaders(q, allowed); err != nil {
		return nil, err
	}
	if u.User != nil && d.Auth != AuthBasic {
		return nil, fmt.Errorf("egress DSN: userinfo in the URL is basic auth — set auth=basic")
	}
	for k := range q {
		if !allowed[k] {
			return nil, fmt.Errorf("egress DSN: unknown parameter %q for auth=%s", k, d.Auth)
		}
	}
	if err := d.parseClientCert(q); err != nil {
		return nil, err
	}
	if t := q.Get("deadline"); t != "" {
		if d.Deadline, err = time.ParseDuration(t); err != nil || d.Deadline <= 0 {
			return nil, fmt.Errorf("egress DSN: deadline=%q is not a positive Go duration", t)
		}
	}
	if t := q.Get("timeout"); t != "" {
		if d.Timeout, err = time.ParseDuration(t); err != nil || d.Timeout <= 0 {
			return nil, fmt.Errorf("egress DSN: timeout=%q is not a positive Go duration", t)
		}
		// Every attempt runs inside the call's total deadline; a longer
		// attempt timeout would never apply.
		if d.Timeout >= d.CallDeadline() {
			return nil, fmt.Errorf("egress DSN: timeout=%s is not below the call's total deadline (%s; deadline= raises it)", d.Timeout, d.CallDeadline())
		}
	}
	if m := q.Get("max_attempts"); m != "" {
		if d.MaxAttempts, err = strconv.Atoi(m); err != nil || d.MaxAttempts < 1 {
			return nil, fmt.Errorf("egress DSN: max_attempts=%q is not a positive integer", m)
		}
	}
	if m := q.Get("max_parallel"); m != "" {
		if d.MaxParallel, err = strconv.Atoi(m); err != nil || d.MaxParallel < 0 {
			return nil, fmt.Errorf("egress DSN: max_parallel=%q is not a non-negative integer (0 turns the limit off)", m)
		}
		d.Unlimited = d.MaxParallel == 0
	}
	d.LoadService = q.Get("load_service")
	if p := q.Get("proxy"); p != "" {
		if d.Proxy, err = url.Parse(p); err != nil || d.Proxy.Host == "" {
			return nil, fmt.Errorf("egress DSN: proxy is not a URL")
		}
	}
	if dynamic {
		if a := q.Get("allow"); a != "" {
			d.Allow = map[string]bool{}
			for _, c := range strings.Split(a, ",") {
				if !allowClasses[c] {
					return nil, fmt.Errorf("egress DSN: allow=%q — want private, loopback or link_local (a comma list)", c)
				}
				d.Allow[c] = true
			}
		}
		if b := q.Get("budget"); b != "" {
			if d.Budget, err = strconv.Atoi(b); err != nil || d.Budget < 1 {
				return nil, fmt.Errorf("egress DSN: budget=%q is not a positive integer", b)
			}
		}
		if c := q.Get("cooldown"); c != "" {
			if d.Cooldown, err = time.ParseDuration(c); err != nil || d.Cooldown <= 0 || d.Cooldown > MaxCooldown {
				return nil, fmt.Errorf("egress DSN: cooldown=%q is not a positive Go duration of at most %s", c, MaxCooldown)
			}
		}
		return d, nil
	}
	base := *u
	base.User, base.RawQuery, base.ForceQuery, base.Fragment = nil, "", false, ""
	base.Path = strings.TrimSuffix(base.Path, "/")
	base.RawPath = ""
	d.Base = &base
	return d, nil
}

// parseClientCert reads the TLS client certificate parameters. The PKCS#12
// file is base64 (standard or URL-safe, padded or not); PEM is written as
// is, URL-encoded.
func (d *DSN) parseClientCert(q url.Values) error {
	p12, p12pw := q.Get("tls_p12"), q.Get("tls_p12_password")
	cert, key := q.Get("tls_cert"), q.Get("tls_key")
	switch {
	case cert == PerCallValue:
		if p12 != "" || p12pw != "" || key != "" {
			return fmt.Errorf("egress DSN: tls_cert=per_call with a certificate of the DSN's own — the call brings the certificate")
		}
		d.CertPerCall = true
	case p12 != "" && cert != "":
		return fmt.Errorf("egress DSN: both tls_p12= and tls_cert= — one client certificate, as PKCS#12 or as PEM")
	case p12 != "":
		if key != "" {
			return fmt.Errorf("egress DSN: tls_key= beside tls_p12= — the PKCS#12 file holds the key")
		}
		raw, err := decodeBase64(p12)
		if err != nil {
			return fmt.Errorf("egress DSN: tls_p12 is not base64")
		}
		if d.ClientCert, err = ParseClientCertificate(raw, p12pw); err != nil {
			return fmt.Errorf("egress DSN: tls_p12: %w", errors.Unwrap(err))
		}
	case cert != "":
		if key == "" {
			return fmt.Errorf("egress DSN: tls_cert= needs tls_key= (PEM), or write the certificate as tls_p12=")
		}
		if p12pw != "" {
			return fmt.Errorf("egress DSN: tls_p12_password= beside a PEM certificate")
		}
		c, err := ParseClientCertificatePEM([]byte(cert), []byte(key))
		if err != nil {
			return fmt.Errorf("egress DSN: tls_cert: %w", errors.Unwrap(err))
		}
		d.ClientCert = c
	case key != "" || p12pw != "":
		return fmt.Errorf("egress DSN: tls_key= or tls_p12_password= without a certificate (tls_cert= or tls_p12=)")
	}
	return nil
}

// decodeBase64 reads standard or URL-safe base64, padded or not.
func decodeBase64(s string) ([]byte, error) {
	// A `+` written unescaped in the query reads back as a space.
	s = strings.ReplaceAll(s, " ", "+")
	for _, enc := range []*base64.Encoding{base64.StdEncoding, base64.RawStdEncoding, base64.URLEncoding, base64.RawURLEncoding} {
		if b, err := enc.DecodeString(s); err == nil {
			return b, nil
		}
	}
	return nil, errors.New("not base64")
}

// tokenParamPrefix marks a DSN parameter that is a form field of the token
// request: token_param.application_id=… sends application_id=….
const tokenParamPrefix = "token_param." //nolint:gosec // G101: a DSN parameter prefix, not a credential

// parseOAuth2CC reads auth=oauth2_cc's parameters and marks every
// token_param.<name> allowed.
func (d *DSN) parseOAuth2CC(q url.Values, allowed map[string]bool) error {
	raw := q.Get("token_url")
	if raw == "" {
		return fmt.Errorf("egress DSN: auth=oauth2_cc needs token_url= (the token endpoint, URL-encoded)")
	}
	tu, err := url.Parse(raw)
	if err != nil || (tu.Scheme != "https" && tu.Scheme != "http") || tu.Host == "" {
		return fmt.Errorf("egress DSN: token_url is not an https (or http) URL")
	}
	if tu.User != nil || tu.Fragment != "" {
		return fmt.Errorf("egress DSN: token_url carries a credential or a fragment — the client's id and secret go in client_id= / client_secret=")
	}
	d.TokenURL = tu
	d.ClientID, d.ClientSecret = q.Get("client_id"), q.Get("client_secret")
	switch {
	case d.ClientID == "":
		return fmt.Errorf("egress DSN: auth=oauth2_cc needs client_id= (client_id=per_call when the client's id and secret come with the call)")
	case d.ClientID == PerCallValue:
		if d.ClientSecret != "" && d.ClientSecret != PerCallValue {
			return fmt.Errorf("egress DSN: client_id=per_call with a client_secret — both come with the call")
		}
		d.ClientID, d.ClientSecret, d.PerCall = "", "", true
	case d.ClientSecret == PerCallValue:
		return fmt.Errorf("egress DSN: client_secret=per_call with a fixed client_id — write client_id=per_call, and the call brings both")
	case d.ClientSecret == "":
		return fmt.Errorf("egress DSN: auth=oauth2_cc needs client_secret= (the client-credentials grant is for a confidential client)")
	}
	d.Scope, d.Audience = q.Get("scope"), q.Get("audience")
	switch ca := q.Get("client_auth"); ca {
	case "", "basic":
	case "body":
		d.ClientAuthInBody = true
	default:
		return fmt.Errorf("egress DSN: client_auth=%q, want basic (HTTP Basic, the default) or body", ca)
	}
	for k, vs := range q {
		name, ok := strings.CutPrefix(k, tokenParamPrefix)
		if !ok {
			continue
		}
		switch name {
		case "", "grant_type", "client_id", "client_secret", "scope", "audience":
			return fmt.Errorf("egress DSN: %s is not a token_param — set it with its own parameter", k)
		}
		if d.TokenParams == nil {
			d.TokenParams = url.Values{}
		}
		d.TokenParams[name] = append([]string(nil), vs...)
		allowed[k] = true
	}
	return nil
}

// String is the DSN with its credentials masked: the base URL and the auth
// scheme. It is what logs, spans and errors may print.
func (d *DSN) String() string {
	if d.Dynamic {
		return "dynamic (auth=" + string(d.Auth) + ")"
	}
	return d.Base.String() + " (auth=" + string(d.Auth) + ")"
}

// CallDeadline is how long one call may take, every attempt and back-off
// included: the DSN's deadline=, or TotalTimeout.
func (d *DSN) CallDeadline() time.Duration {
	if d == nil || d.Deadline <= 0 {
		return TotalTimeout
	}
	return d.Deadline
}
