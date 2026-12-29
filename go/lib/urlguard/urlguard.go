// Package urlguard holds the checks the w17 codegen emits for a URL the
// caller supplies and the server then acts on: `(w17.field).fetched_url`
// (the server fetches it) and `(w17.field).redirect_target` (the server
// sends a browser to it). Generated validation calls [Fetchable] and
// [RedirectTarget]; a hand-written handler may call them too.
//
// Both judge the TEXT of the URL. That is the whole story for a redirect
// target, whose host is compared with a list; it is not for a fetched URL,
// whose host name can resolve to an internal address now or after the check
// (DNS rebinding), and whose server can redirect the fetch. A fetched URL is
// therefore fetched through the egress client declared with
// `per_call_destination` (package egress: `egress.To(url)`), which checks
// every address it dials after resolution and never follows a redirect. The
// check here refuses early what can be refused from the text alone, so a
// stored URL is never one the server will certainly refuse to call.
package urlguard

import (
	"net/netip"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
)

// Fetchable reports whether raw is a URL the server may fetch, judged from
// its text: an http or https URL with a host, no credential, and a host that
// is neither a loopback name nor an IP literal in a refused range, in any
// spelling. An empty raw is not judged here (true): emptiness is the field's
// `required` rule.
func Fetchable(raw string) bool {
	if raw == "" {
		return true
	}
	return CheckFetchable(raw) == ""
}

// CheckFetchable is [Fetchable] with the reason: "" when raw passes, else a
// short English phrase naming what is wrong (for logs and tests; generated
// validation answers with the field's catalog message instead).
func CheckFetchable(raw string) string {
	if hasControlOrSpace(raw) || strings.ContainsRune(raw, '\\') {
		return "control character, space or backslash"
	}
	u, err := url.Parse(raw)
	if err != nil {
		return "not a URL"
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme != "http" && scheme != "https" {
		return "scheme is not http or https"
	}
	if u.Opaque != "" || !strings.HasPrefix(strings.ToLower(raw), scheme+"://") {
		return "not an absolute URL"
	}
	if u.User != nil {
		return "credential in the URL"
	}
	host := u.Hostname()
	if host == "" {
		return "no host"
	}
	if c := HostClass(host); c != "" {
		return "host is " + c
	}
	return ""
}

// HostClass names why a host may not be fetched — "loopback", "private",
// "link_local", "unspecified", "multicast", "reserved", or "malformed" —
// and is "" for a host the text check admits (a public IP literal, or a
// name the egress client will resolve and check when it dials). host is a
// URL's Hostname(): brackets removed, port gone.
func HostClass(host string) string {
	h := strings.ToLower(strings.TrimSuffix(host, "."))
	if h == "" {
		return "malformed"
	}
	if h == "localhost" || strings.HasSuffix(h, ".localhost") {
		return "loopback"
	}
	if strings.Contains(h, ":") {
		// An IPv6 literal (the brackets are gone). A zone (`fe80::1%eth0`)
		// is link-local by construction.
		if i := strings.IndexByte(h, '%'); i >= 0 {
			h = h[:i]
		}
		a, err := netip.ParseAddr(h)
		if err != nil {
			return "malformed"
		}
		return addrClass(a)
	}
	if strings.ContainsAny(h, "%[]@") {
		return "malformed"
	}
	if a, ok := parseIPv4Loose(h); ok {
		return addrClass(a)
	}
	return ""
}

// parseIPv4Loose parses the IPv4 spellings a URL parser accepts (the
// WHATWG URL standard, and inet_aton before it): one to four dot-separated
// parts, each decimal, octal (a leading 0) or hexadecimal (0x), the last
// part filling the remaining bytes — `127.1`, `2130706433`, `0177.0.0.1`,
// `0x7f.0.0.1`. ok is false for a host that is a name; a host whose last
// part is numeric but does not parse is reported as the zero address, which
// addrClass refuses, because a browser or an HTTP library would not treat it
// as a name either.
func parseIPv4Loose(h string) (netip.Addr, bool) {
	parts := strings.Split(h, ".")
	if len(parts) > 4 {
		if isNumericPart(parts[len(parts)-1]) {
			return netip.Addr{}, true
		}
		return netip.Addr{}, false
	}
	if !isNumericPart(parts[len(parts)-1]) {
		return netip.Addr{}, false
	}
	vals := make([]uint64, len(parts))
	for i, p := range parts {
		v, ok := parseIPv4Part(p)
		if !ok {
			return netip.Addr{}, true
		}
		vals[i] = v
	}
	for _, v := range vals[:len(vals)-1] {
		if v > 255 {
			return netip.Addr{}, true
		}
	}
	last := vals[len(vals)-1]
	if last >= 1<<(8*(5-len(vals))) {
		return netip.Addr{}, true
	}
	n := last
	for i, v := range vals[:len(vals)-1] {
		n |= v << (8 * (3 - i))
	}
	return netip.AddrFrom4([4]byte{byte(n >> 24), byte(n >> 16), byte(n >> 8), byte(n)}), true
}

// isNumericPart: the part looks like a number to a URL parser (decimal
// digits, or 0x followed by hex digits, or a bare 0x).
func isNumericPart(p string) bool {
	if p == "" {
		return false
	}
	if strings.HasPrefix(p, "0x") {
		for _, c := range p[2:] {
			if !isHex(c) {
				return false
			}
		}
		return true
	}
	for _, c := range p {
		if c < '0' || c > '9' {
			return false
		}
	}
	return true
}

func parseIPv4Part(p string) (uint64, bool) {
	switch {
	case p == "":
		return 0, false
	case strings.HasPrefix(p, "0x"):
		if len(p) == 2 {
			return 0, true
		}
		v, err := strconv.ParseUint(p[2:], 16, 64)
		return v, err == nil
	case len(p) > 1 && p[0] == '0':
		v, err := strconv.ParseUint(p[1:], 8, 64)
		return v, err == nil
	}
	v, err := strconv.ParseUint(p, 10, 64)
	return v, err == nil
}

func isHex(c rune) bool {
	return ('0' <= c && c <= '9') || ('a' <= c && c <= 'f') || ('A' <= c && c <= 'F')
}

// The ranges no server-side fetch may reach, beyond what netip classifies.
var (
	cgnat       = netip.MustParsePrefix("100.64.0.0/10")  // RFC 6598
	thisNet     = netip.MustParsePrefix("0.0.0.0/8")      // "this network": Linux dials it locally
	ietf        = netip.MustParsePrefix("192.0.0.0/24")   // IETF protocol assignments
	benchmark   = netip.MustParsePrefix("198.18.0.0/15")  // RFC 2544
	reserved4   = netip.MustParsePrefix("240.0.0.0/4")    // reserved, and the broadcast address
	siteLocal6  = netip.MustParsePrefix("fec0::/10")      // deprecated site-local
	nat64       = netip.MustParsePrefix("64:ff9b::/96")   // RFC 6052: embeds an IPv4 address
	nat64Local  = netip.MustParsePrefix("64:ff9b:1::/48") // RFC 8215
	sixToFour   = netip.MustParsePrefix("2002::/16")      // RFC 3056: embeds an IPv4 address
	compatible6 = netip.MustParsePrefix("::/96")          // IPv4-compatible (deprecated)
)

// addrClass names a refused address's class, "" for a public one. An IPv6
// address carrying an IPv4 one (mapped, compatible, NAT64, 6to4) is judged
// by the IPv4 address it carries.
func addrClass(a netip.Addr) string {
	if !a.IsValid() {
		return "malformed"
	}
	if a.Is6() && !a.Is4In6() {
		b := a.As16()
		switch {
		case a.IsUnspecified() || a.IsLoopback():
		case compatible6.Contains(a), nat64.Contains(a):
			return addrClass(netip.AddrFrom4([4]byte{b[12], b[13], b[14], b[15]}))
		case nat64Local.Contains(a):
			return "reserved"
		case sixToFour.Contains(a):
			return addrClass(netip.AddrFrom4([4]byte{b[2], b[3], b[4], b[5]}))
		}
	}
	a = a.Unmap()
	switch {
	case a.IsUnspecified() || thisNet.Contains(a):
		return "unspecified"
	case a.IsLoopback():
		return "loopback"
	case a.IsLinkLocalUnicast() || a.IsLinkLocalMulticast():
		return "link_local"
	case a.IsMulticast() || a.IsInterfaceLocalMulticast():
		return "multicast"
	case a.IsPrivate() || cgnat.Contains(a) || siteLocal6.Contains(a):
		return "private"
	case ietf.Contains(a) || benchmark.Contains(a) || reserved4.Contains(a):
		return "reserved"
	}
	return ""
}

// RedirectHostsEnv names the variable holding the allow-list of hosts a
// redirect target may name: comma-separated host names, `*.example.com`
// admitting the subdomains of example.com (not example.com itself). The
// deployment renderers fill it from the hosts the environment serves.
const RedirectHostsEnv = "W17_REDIRECT_HOSTS"

var (
	hostsOnce sync.Once
	hostsMu   sync.RWMutex
	hosts     hostList
)

type hostList struct {
	exact    map[string]bool
	suffixes []string // ".example.com" for `*.example.com`
}

func parseHosts(list []string) hostList {
	out := hostList{exact: map[string]bool{}}
	for _, h := range list {
		h = strings.ToLower(strings.TrimSuffix(strings.TrimSpace(h), "."))
		switch {
		case h == "" || h == "*" || h == "*.":
			// `*` would admit every host: refused rather than honoured.
		case strings.HasPrefix(h, "*."):
			out.suffixes = append(out.suffixes, h[1:])
		default:
			out.exact[h] = true
		}
	}
	return out
}

func (l hostList) allows(host string) bool {
	h := strings.ToLower(strings.TrimSuffix(host, "."))
	if h == "" {
		return false
	}
	if l.exact[h] {
		return true
	}
	for _, s := range l.suffixes {
		if len(h) > len(s) && strings.HasSuffix(h, s) {
			return true
		}
	}
	return false
}

func currentHosts() hostList {
	hostsOnce.Do(func() {
		l := parseHosts(strings.Split(os.Getenv(RedirectHostsEnv), ","))
		hostsMu.Lock()
		if hosts.exact == nil {
			hosts = l
		}
		hostsMu.Unlock()
	})
	hostsMu.RLock()
	defer hostsMu.RUnlock()
	return hosts
}

// SetRedirectHosts replaces the allow-list read from [RedirectHostsEnv]
// (a test, or a binary that configures it otherwise). It takes the same
// spellings as the variable.
func SetRedirectHosts(list []string) {
	hostsOnce.Do(func() {})
	l := parseHosts(list)
	hostsMu.Lock()
	hosts = l
	hostsMu.Unlock()
}

// RedirectTarget reports whether raw is a target the server may send a
// browser to: a path on the same site (it starts with one `/`, never `//`,
// `/\` or an encoded slash), an absolute https URL whose host is on the
// allow-list, or an http(s) URL to a loopback host (a native app's callback,
// RFC 8252: on no allow-list). An empty raw is not judged here
// (true): emptiness is the field's `required` rule.
func RedirectTarget(raw string) bool {
	if raw == "" {
		return true
	}
	return CheckRedirectTarget(raw) == ""
}

// CheckRedirectTarget is [RedirectTarget] with the reason ("" when raw
// passes).
func CheckRedirectTarget(raw string) string {
	if hasControlOrSpace(raw) {
		return "control character or space"
	}
	if strings.ContainsRune(raw, '\\') {
		return "backslash"
	}
	if strings.HasPrefix(raw, "/") {
		rest := strings.ToLower(raw[1:])
		if strings.HasPrefix(rest, "/") || strings.HasPrefix(rest, "%2f") || strings.HasPrefix(rest, "%5c") {
			return "another host (a path starting with two slashes)"
		}
		return ""
	}
	u, err := url.Parse(raw)
	if err != nil {
		return "not a URL"
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme != "https" && scheme != "http" {
		return "not a path, and not an http(s) URL"
	}
	if u.Opaque != "" || !strings.HasPrefix(strings.ToLower(raw), scheme+"://") {
		return "not an absolute URL"
	}
	if u.User != nil {
		return "credential in the URL"
	}
	host := u.Hostname()
	if host == "" {
		return "no host"
	}
	loopback := HostClass(host) == "loopback"
	if scheme == "http" && !loopback {
		return "http to a host that is not loopback"
	}
	// A loopback host is the caller's own machine: a native app's callback
	// (RFC 8252 §7.3, any port, never registered — as the auth plugin's CLI
	// login admits it). No deployment serves it, so the allow-list, built
	// from what a deployment serves, never names it.
	if loopback {
		return ""
	}
	if !currentHosts().allows(host) {
		return "host is not on the allow-list (" + RedirectHostsEnv + ")"
	}
	return ""
}

// hasControlOrSpace: ASCII controls and spaces, which browsers strip or
// reinterpret (a tab inside `/\t/evil.example` turns it into `//`), and the
// Unicode spaces and controls a copy-paste brings along.
func hasControlOrSpace(s string) bool {
	for _, c := range s {
		if c <= 0x20 || c == 0x7f || (c >= 0x80 && c <= 0x9f) || c == 0xa0 || c == 0x2028 || c == 0x2029 || c == 0xfeff {
			return true
		}
	}
	return false
}
