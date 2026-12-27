package egress

import (
	"fmt"
	"net/http"
	"net/url"
	"strings"
)

// headerParamPrefix declares a fixed request header for every call of a
// client and for its oauth2_cc token request: header.User-Agent=… sends
// User-Agent: …. An upstream that wants a header naming the deployment
// (Fakturoid's User-Agent: "App (contact@example.com)") is served by the
// DSN, which is per deployment, rather than by a request field every caller
// fills — and a request field would never reach the token request, which
// the runtime makes.
const headerParamPrefix = "header."

// runtimeHeaders are the headers the runtime itself writes or the transport
// owns: a fixed header may not set one. Authorization and the API key's
// header carry the credential, which comes from auth= alone.
var runtimeHeaders = map[string]bool{
	"Accept": true, "Authorization": true, "Connection": true, "Content-Length": true,
	"Content-Type": true, "Host": true, "Keep-Alive": true, "Proxy-Authorization": true,
	"Proxy-Connection": true, "Soapaction": true, "Te": true, "Trailer": true,
	"Transfer-Encoding": true, "Upgrade": true,
}

// parseHeaders reads every header.<Name> parameter into d.Headers and marks
// it allowed. A name repeated sends every value, in order.
func (d *DSN) parseHeaders(q url.Values, allowed map[string]bool) error {
	for k, vs := range q {
		raw, ok := strings.CutPrefix(k, headerParamPrefix)
		if !ok {
			continue
		}
		if !validHeaderName(raw) {
			return fmt.Errorf("egress DSN: %s — %q is not an HTTP header name", k, raw)
		}
		name := http.CanonicalHeaderKey(raw)
		if runtimeHeaders[name] {
			return fmt.Errorf("egress DSN: %s — the runtime writes %s itself (a credential comes from auth=)", k, name)
		}
		if d.Auth == AuthAPIKey && !d.KeyInQuery && !d.KeyInPath && name == http.CanonicalHeaderKey(d.KeyName) {
			return fmt.Errorf("egress DSN: %s — %s carries the API key (key=)", k, name)
		}
		if d.Auth == AuthAWSSigV4 && strings.HasPrefix(name, "X-Amz-") {
			// X-Amz-Date and X-Amz-Security-Token are the signature's.
			return fmt.Errorf("egress DSN: %s — the AWS signature writes the X-Amz- headers (auth=aws_sigv4)", k)
		}
		for _, v := range vs {
			if v == "" || !validHeaderValue(v) {
				return fmt.Errorf("egress DSN: %s has an empty value or one with a control character", k)
			}
		}
		if d.Headers == nil {
			d.Headers = http.Header{}
		}
		d.Headers[name] = append([]string(nil), vs...)
		allowed[k] = true
	}
	return nil
}

// applyHeaders writes the fixed headers into h, each only where h does not
// already carry it: a header the call itself sends (an OpenAPI `in: header`
// parameter, an idempotency key) wins.
func (d *DSN) applyHeaders(h http.Header) {
	for name, vs := range d.Headers {
		if len(h.Values(name)) == 0 {
			h[name] = append([]string(nil), vs...)
		}
	}
}

// validHeaderName is RFC 9110's token.
func validHeaderName(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9':
		case strings.IndexByte("!#$%&'*+-.^_`|~", c) >= 0:
		default:
			return false
		}
	}
	return true
}

// validHeaderValue refuses what would split or corrupt the header: CR, LF,
// NUL and the other control characters but tab.
func validHeaderValue(s string) bool {
	for i := 0; i < len(s); i++ {
		if c := s[i]; (c < 0x20 && c != '\t') || c == 0x7f {
			return false
		}
	}
	return true
}
