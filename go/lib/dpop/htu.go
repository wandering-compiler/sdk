package dpop

import (
	"net/url"
	"strings"
)

// htuOrigin is one configured origin taken apart once, at construction, for
// [Verifier.htuFast]: the request's side of the htu comparison is never
// built per request.
type htuOrigin struct {
	scheme  string // lower case, as normalised
	host    string // lower case, IPv6 in brackets, no port
	port    string // "" when it is the scheme's default
	defPort string // the scheme's default port: 443 or 80
	// fast is false when the host holds anything but [a-z0-9.-] (or an IPv6
	// literal's hex digits, colons and dots): such an origin is compared by
	// the full path only.
	fast bool
}

// newHTUOrigin takes apart o, an origin [NewVerifier] normalised (no
// trailing slash).
func newHTUOrigin(o string) htuOrigin {
	u, err := url.Parse(o)
	if err != nil {
		return htuOrigin{} // unreachable: o is NormalizeHTU's output
	}
	h := htuOrigin{scheme: u.Scheme, host: u.Hostname(), port: u.Port(), defPort: "443", fast: true}
	if h.scheme == "http" {
		h.defPort = "80"
	}
	if strings.Contains(h.host, ":") {
		for i := 0; i < len(h.host); i++ {
			if c := h.host[i]; !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f' || c == ':' || c == '.') {
				h.fast = false
			}
		}
		h.host = "[" + h.host + "]"
	} else {
		for i := 0; i < len(h.host); i++ {
			if c := h.host[i]; !(c >= '0' && c <= '9' || c >= 'a' && c <= 'z' || c == '.' || c == '-') {
				h.fast = false
			}
		}
	}
	for i := 0; i < len(h.port); i++ {
		if c := h.port[i]; c < '0' || c > '9' {
			h.fast = false
		}
	}
	if h.host == "" || h.port == h.defPort {
		h.fast = false // unreachable: normalised away
	}
	return h
}

// htuFast reports whether claim is, exactly, one of the configured origins
// followed by path: the scheme and the host in any ASCII letter case, the
// port absent, the origin's own, or the scheme's default when the origin has
// none, then path byte for byte, then the end or a query. It allocates
// nothing.
//
// It only ever accepts: false means "not this canonical form", and the full
// comparison ([Verifier.checkHTUFull]) decides. Every claim it accepts is
// one the full comparison accepts too, because both sides normalise to the
// same string: path holds only characters [NormalizeHTU] leaves as they are
// ([fastPath]), the host and port are the normalised origin's, and a query
// is dropped. A fragment, an empty path, a userinfo, percent-encoding
// variants or any other spelling falls through to the full comparison.
func (v *Verifier) htuFast(claim, path string) bool {
	if !fastPath(path) {
		return false
	}
	for i := range v.htu {
		if o := &v.htu[i]; o.fast && o.matches(claim, path) {
			return true
		}
	}
	return false
}

func (o *htuOrigin) matches(claim, path string) bool {
	rest, ok := cutPrefixFold(claim, o.scheme)
	if !ok {
		return false
	}
	if rest, ok = strings.CutPrefix(rest, "://"); !ok {
		return false
	}
	if rest, ok = cutPrefixFold(rest, o.host); !ok {
		return false
	}
	if p, hasPort := strings.CutPrefix(rest, ":"); hasPort {
		want := o.port
		if want == "" {
			want = o.defPort
		}
		if rest, ok = strings.CutPrefix(p, want); !ok {
			return false
		}
	} else if o.port != "" {
		return false
	}
	if rest, ok = strings.CutPrefix(rest, path); !ok {
		return false
	}
	if rest == "" {
		return true
	}
	if rest[0] != '?' {
		return false
	}
	// A query is ignored, but url.Parse refuses a control character
	// anywhere, and a fragment is parsed: those go the full way.
	for i := 0; i < len(rest); i++ {
		if c := rest[i]; c < 0x20 || c == 0x7f || c == '#' {
			return false
		}
	}
	return true
}

// cutPrefixFold is strings.CutPrefix with prefix, lower-case ASCII, matched
// in either ASCII letter case. Not strings.EqualFold, which folds Unicode:
// it would match "ſ" (U+017F) to "s", which url.Parse does not.
func cutPrefixFold(s, prefix string) (string, bool) {
	if len(s) < len(prefix) {
		return s, false
	}
	for i := 0; i < len(prefix); i++ {
		c := s[i]
		if c >= 'A' && c <= 'Z' {
			c += 'a' - 'A'
		}
		if c != prefix[i] {
			return s, false
		}
	}
	return s[len(prefix):], true
}

// fastPath reports whether path is made only of characters url.Parse and
// EscapedPath leave exactly as written: unreserved, sub-delims, ':', '@',
// '/', and percent-encoded octets (two hex digits).
func fastPath(path string) bool {
	if path == "" || path[0] != '/' {
		return false
	}
	for i := 0; i < len(path); i++ {
		switch c := path[i]; {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9':
		case strings.IndexByte("-._~!$&'()*+,;=:@/", c) >= 0:
		case c == '%':
			if i+2 >= len(path) || !isHex(path[i+1]) || !isHex(path[i+2]) {
				return false
			}
			i += 2
		default:
			return false
		}
	}
	return true
}

func isHex(c byte) bool {
	return c >= '0' && c <= '9' || c >= 'a' && c <= 'f' || c >= 'A' && c <= 'F'
}
