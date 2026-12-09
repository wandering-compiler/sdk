package egress

import (
	"context"
	"crypto/tls"
	"fmt"
	"net/url"
	"strings"

	"google.golang.org/grpc"
)

// Credential is a credential that comes with the call — a customer's own
// token for their account at the upstream — for a client declaring
// per_call_credential. Make one with [Bearer], [Basic] or [APIKey]; it must
// match the DSN's auth scheme. Nothing prints it.
type Credential struct {
	auth                       Auth
	token, user, password, key string
	// The client-credentials grant: the customer's client id and secret,
	// and form fields of their token request (With).
	clientID, clientSecret string
	tokenParams            url.Values
	// cert is a customer's TLS client certificate, for a DSN with
	// tls_cert=per_call (tlscert.go).
	cert *tls.Certificate
}

// Bearer is a per-call bearer token.
func Bearer(token string) Credential { return Credential{auth: AuthBearer, token: token} }

// Basic is a per-call user and password.
func Basic(user, password string) Credential {
	return Credential{auth: AuthBasic, user: user, password: password}
}

// APIKey is a per-call API key, sent where the DSN's in= / key_name= say.
func APIKey(key string) Credential { return Credential{auth: AuthAPIKey, key: key} }

// ClientCredentials is a per-call OAuth 2.0 client id and secret, for a DSN
// with auth=oauth2_cc&client_id=per_call: the runtime trades them at the
// DSN's token_url for a token, cached per credential (keyed by a hash, never
// the secret) and renewed ahead of expiry.
func ClientCredentials(clientID, clientSecret string) Credential {
	return Credential{auth: AuthOAuth2CC, clientID: clientID, clientSecret: clientSecret}
}

// With adds a form field to this credential's token request, for a token
// endpoint that wants one per customer (an application_id). A field the DSN
// also sets (token_param.<name>) is replaced by the call's.
func (c Credential) With(name, value string) Credential {
	p := url.Values{}
	for k, v := range c.tokenParams {
		p[k] = append([]string(nil), v...)
	}
	p.Set(name, value)
	c.tokenParams = p
	return c
}

// ClientCertificate is a per-call TLS client certificate alone, for a DSN
// whose auth scheme needs nothing from the call (auth=none, or a credential
// of its own) and that says tls_cert=per_call. Read the certificate with
// [ParseClientCertificate] (a customer's .p12 and its password) or
// [ParseClientCertificatePEM].
func ClientCertificate(cert *tls.Certificate) Credential { return Credential{cert: cert} }

// WithClientCertificate adds a customer's TLS client certificate to this
// credential, for a DSN that takes both with the call.
func (c Credential) WithClientCertificate(cert *tls.Certificate) Credential {
	c.cert = cert
	return c
}

// String masks the credential: a format verb never prints it.
func (c Credential) String() string {
	what := string(c.auth)
	if c.cert != nil {
		what = strings.TrimPrefix(what+"+client certificate", "+")
	}
	return "egress.Credential(" + what + ", masked)"
}

// GoString masks it for %#v too.
func (c Credential) GoString() string { return c.String() }

func (c Credential) empty() bool {
	switch c.auth {
	case AuthBearer:
		return c.token == ""
	case AuthBasic:
		return c.user == ""
	case AuthAPIKey:
		return c.key == ""
	case AuthOAuth2CC:
		return c.clientID == ""
	}
	return true
}

// Destination is the base URL a call goes to, for a client declaring
// per_call_destination: `https://hooks.example.com/w17` — scheme, host,
// optional port and path prefix, nothing else. Make one with [To].
//
// An operation whose path is `/` goes to the destination EXACTLY as it was
// given, trailing slash or none: that is a webhook to the URL a customer
// registered. Every other operation's path is appended to the destination
// (its trailing slash dropped), so `/events` on `https://h.example/w17` is
// `https://h.example/w17/events`.
type Destination struct {
	base  *url.URL // the path without a trailing slash: the prefix operations append to
	exact *url.URL // as given: where an operation at `/` goes
}

// To checks a destination chosen at run time (a customer's webhook URL).
// It refuses a URL that is not https or http, names no host, carries a
// credential, a query or a fragment. Whether the HOST may be reached is
// decided when it is dialled, against the client's DSN policy.
func To(raw string) (Destination, error) {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil {
		return Destination{}, fmt.Errorf("egress destination: not a URL")
	}
	if u.Scheme != "https" && u.Scheme != "http" {
		return Destination{}, fmt.Errorf("egress destination: scheme %q, want https (or http)", u.Scheme)
	}
	if u.Hostname() == "" {
		return Destination{}, fmt.Errorf("egress destination: no host")
	}
	if u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
		return Destination{}, fmt.Errorf("egress destination: a credential, query or fragment in the URL — it is a base URL; the call brings the rest")
	}
	exact := *u
	b := *u
	b.Path = strings.TrimSuffix(b.Path, "/")
	b.RawPath = ""
	return Destination{base: &b, exact: &exact}, nil
}

// String is the destination's URL (it carries no credential).
func (d Destination) String() string {
	if d.base == nil {
		return ""
	}
	return d.base.String()
}

type callKey struct{}

type callValues struct {
	dest *Destination
	cred *Credential
}

// Bind is the connection a per-call client's getter calls through: every
// call on it carries dest and cred (either may be nil) to the client served
// in-process. The project's generated getters call it; a caller does not.
//
// They travel in the call's context, not its metadata, so they never leave
// the process and no interceptor logs them. A client served by hand on a
// connection of its own does not receive them, and refuses the call.
func Bind(cc grpc.ClientConnInterface, dest *Destination, cred *Credential) grpc.ClientConnInterface {
	return bound{cc: cc, v: callValues{dest: dest, cred: cred}}
}

type bound struct {
	cc grpc.ClientConnInterface
	v  callValues
}

func (b bound) Invoke(ctx context.Context, method string, args, reply any, opts ...grpc.CallOption) error {
	return b.cc.Invoke(context.WithValue(ctx, callKey{}, b.v), method, args, reply, opts...)
}

func (b bound) NewStream(ctx context.Context, desc *grpc.StreamDesc, method string, opts ...grpc.CallOption) (grpc.ClientStream, error) {
	return b.cc.NewStream(context.WithValue(ctx, callKey{}, b.v), desc, method, opts...)
}

func callValuesOf(ctx context.Context) callValues {
	v, _ := ctx.Value(callKey{}).(callValues)
	return v
}
