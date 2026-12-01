// Package devhost tells a development host from any other: the hosts a
// developer's own machine or a private network reaches, where a dev escape
// hatch such as skipping certificate verification may apply.
package devhost

import (
	"net"
	"strings"
)

// IsLocal reports whether addr (`host`, `host:port`, `[v6]:port`, or any of
// them after a `scheme://`) names a development host:
//
//   - loopback (`localhost`, `*.localhost`, 127.0.0.0/8, ::1);
//   - a private, link-local or unique-local address (10/8, 172.16/12,
//     192.168/16, 169.254/16, fc00::/7, fe80::/10);
//   - a single-label name (a compose service, `console-tls`), which no public
//     DNS resolves;
//   - a name under `.local`, `.internal`, `.test`, `.lan` or `.home.arpa`.
//
// Everything else is treated as a production host, whatever it resolves to:
// the decision is made on the name the user gave, so DNS cannot widen it.
func IsLocal(addr string) bool {
	host := addr
	if i := strings.Index(host, "://"); i >= 0 {
		host = host[i+3:]
	}
	host = strings.TrimSuffix(host, "/")
	if h, _, err := net.SplitHostPort(host); err == nil {
		host = h
	}
	host = strings.ToLower(strings.TrimSuffix(strings.TrimPrefix(host, "["), "]"))
	if host == "" {
		return false
	}
	if ip := net.ParseIP(host); ip != nil {
		return ip.IsLoopback() || ip.IsPrivate() || ip.IsLinkLocalUnicast()
	}
	host = strings.TrimSuffix(host, ".")
	if host == "localhost" || !strings.Contains(host, ".") {
		return true
	}
	for _, suffix := range []string{".localhost", ".local", ".internal", ".test", ".lan", ".home.arpa"} {
		if strings.HasSuffix(host, suffix) {
			return true
		}
	}
	return false
}
