package ssr

import (
	"crypto/sha256"
	"encoding/hex"
	"net"
	"net/http"
	"net/url"
	"path"
	"sort"
	"strings"
)

// MaxURL is the longest canonical URL rendered; a longer one gets the shell
// (a crawler has no reason to send one, and each distinct URL is a stored
// page).
const MaxURL = 2048

// trackingParams are dropped from the canonical URL: they name where a link
// was shared, not what the page shows, and would store one page per share.
var trackingParams = map[string]bool{
	"fbclid": true, "gclid": true, "dclid": true, "gbraid": true, "wbraid": true,
	"msclkid": true, "yclid": true, "igshid": true, "twclid": true, "ttclid": true,
	"li_fat_id": true, "mc_cid": true, "mc_eid": true, "_ga": true, "_gl": true,
	"_hsenc": true, "_hsmi": true, "mkt_tok": true, "oly_anon_id": true, "oly_enc_id": true,
	"vero_id": true, "rb_clickid": true, "s_cid": true, "srsltid": true,
}

func tracking(k string) bool {
	l := strings.ToLower(k)
	return trackingParams[l] || strings.HasPrefix(l, "utm_")
}

// Page is a request's canonical form.
type Page struct {
	// Canonical is `<host><path>[?<query>]`: the host in lower case without
	// its port or a trailing dot, the path cleaned, the query without the
	// tracking parameters and sorted by name (a name's values keep their
	// order).
	Canonical string
	// Key is the hex SHA-256 of Canonical: the page's cache key.
	Key string
	// URL is what the render gets: https://<Canonical>.
	URL string
	// Host and Path are the canonical host and path.
	Host, Path string
}

// Canonical returns the canonical form of a request, and false when it is
// not one to render (a URL longer than MaxURL, a query that does not parse).
func Canonical(r *http.Request) (Page, bool) {
	host := strings.ToLower(r.Host)
	if h, _, err := net.SplitHostPort(host); err == nil {
		host = h
	}
	host = strings.TrimSuffix(strings.Trim(host, "[]"), ".")
	if strings.ContainsAny(host, "/?#@ \\") {
		return Page{}, false
	}
	if strings.Contains(host, ":") {
		host = "[" + host + "]"
	}
	p := r.URL.EscapedPath()
	if p == "" {
		p = "/"
	}
	p = path.Clean(p)
	if !strings.HasPrefix(p, "/") {
		p = "/" + p
	}
	c := host + p
	if r.URL.RawQuery != "" {
		vals, err := url.ParseQuery(r.URL.RawQuery)
		if err != nil {
			return Page{}, false
		}
		keys := make([]string, 0, len(vals))
		for k := range vals {
			if !tracking(k) {
				keys = append(keys, k)
			}
		}
		sort.Strings(keys)
		var q strings.Builder
		for _, k := range keys {
			for _, v := range vals[k] {
				if q.Len() > 0 {
					q.WriteByte('&')
				}
				q.WriteString(url.QueryEscape(k))
				q.WriteByte('=')
				q.WriteString(url.QueryEscape(v))
			}
		}
		if q.Len() > 0 {
			c += "?" + q.String()
		}
	}
	if len(c) > MaxURL {
		return Page{}, false
	}
	sum := sha256.Sum256([]byte(c))
	return Page{Canonical: c, Key: hex.EncodeToString(sum[:]), URL: "https://" + c, Host: host, Path: p}, true
}
