package egress

import (
	"errors"
	"fmt"
	"net/http"
	"sort"
	"strings"
	"time"
)

// GuardedHTTPClient is an *http.Client for a hand-written outbound call
// whose destination came from data rather than from the deployment's own
// configuration — an OAuth provider's token and userinfo endpoints, read
// from a row an administrator edits; a URL a customer registered. It is the
// address policy of a dynamic egress client (`per_call_destination`) without
// the rest of one:
//
//   - every dial is checked on the address actually dialled, after
//     resolution, so a name that resolves — or re-resolves (DNS rebinding) —
//     to a loopback, private, link-local, CGNAT, unspecified or multicast
//     address is refused, unless allow names its class ("private",
//     "loopback", "link_local"; unspecified and multicast never);
//   - a redirect is never followed: it is the upstream's answer (the 3xx
//     comes back as the response), not a second request to wherever it
//     points;
//   - no proxy from the environment: HTTP_PROXY is not this client's
//     configuration, and a proxy would make the dial — and so the check —
//     the proxy's.
//
// timeout bounds each request whole (0 = no bound; give one). An unknown
// class in allow is an error, so a typo cannot silently widen nothing — or
// be read as widening something.
//
// A refused dial fails the request with an error whose text names the
// address class; [IsRefusedAddress] tells it from another transport failure.
func GuardedHTTPClient(timeout time.Duration, allow ...string) (*http.Client, error) {
	classes := map[string]bool{}
	for _, c := range allow {
		c = strings.TrimSpace(strings.ToLower(c))
		if c == "" {
			continue
		}
		if !allowClasses[c] {
			known := make([]string, 0, len(allowClasses))
			for k := range allowClasses {
				known = append(known, k)
			}
			sort.Strings(known)
			return nil, fmt.Errorf("egress: address class %q is not one of %s", c, strings.Join(known, ", "))
		}
		classes[c] = true
	}
	t := defaultTransport()
	t.Proxy = nil
	t.DialContext = guardedDialer(classes).DialContext
	return &http.Client{
		Timeout:       timeout,
		Transport:     t,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}, nil
}

// IsRefusedAddress reports an error from a [GuardedHTTPClient] request (or
// any egress dial) that the address policy refused.
func IsRefusedAddress(err error) bool {
	var r refusedAddressError
	return errors.As(err, &r)
}

// defaultTransport is a copy of net/http's default transport, or a plain one
// when the program replaced it with a type of its own (a tracing wrapper).
func defaultTransport() *http.Transport {
	if t, ok := http.DefaultTransport.(*http.Transport); ok {
		return t.Clone()
	}
	return &http.Transport{
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          100,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: time.Second,
	}
}
