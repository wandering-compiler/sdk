package restgw

import (
	"net/url"
	"os"
	"strings"
)

// QueryValue is the first value r.URL.Query() gives key, and whether it gives
// one at all — `vs, ok := r.URL.Query()[key]; v := vs[0]` — read from the raw
// query (r.URL.RawQuery) without parsing the rest of it into a map. The
// generated handlers read their declared query parameters with it, one call
// per parameter.
//
// The answer is url.ParseQuery's, piece by piece: the query splits on '&'; a
// piece holding ';' is dropped, and so is an empty one; key and value split
// on the first '='; a piece whose key or value does not unescape
// (url.QueryUnescape: '+' is a space, '%' takes two hex digits) is dropped;
// and a query of more pieces than ParseQuery takes gives nothing. The first
// piece left whose unescaped key is key is the answer.
//
// It allocates only to unescape a value that holds '%' or '+'; a key is
// compared with key as it unescapes, in place.
func QueryValue(rawQuery, key string) (string, bool) {
	if rawQuery == "" {
		return "", false
	}
	if queryParseFallback || strings.Count(rawQuery, "&")+1 > maxQueryParams {
		// Past the limit ParseQuery answers an empty map (or the limit is
		// configured: let ParseQuery read it).
		all, _ := url.ParseQuery(rawQuery)
		vs, ok := all[key]
		if !ok {
			return "", false
		}
		return vs[0], true
	}
	for q := rawQuery; q != ""; {
		var piece string
		piece, q, _ = strings.Cut(q, "&")
		if piece == "" || strings.IndexByte(piece, ';') >= 0 {
			continue
		}
		k, v, _ := strings.Cut(piece, "=")
		if !escapedKeyIs(k, key) {
			continue
		}
		if strings.IndexByte(v, '%') < 0 && strings.IndexByte(v, '+') < 0 {
			return v, true
		}
		u, err := url.QueryUnescape(v)
		if err != nil {
			continue // ParseQuery drops the piece; a later one may answer
		}
		return u, true
	}
	return "", false
}

// QueryGet is url.Values.Get over [QueryValue]: the first value, "" when
// there is none.
func QueryGet(rawQuery, key string) string {
	v, _ := QueryValue(rawQuery, key)
	return v
}

// maxQueryParams is net/url's default limit on the pieces ParseQuery takes
// (defaultMaxParams): a query with more parses to nothing.
const maxQueryParams = 10000

// queryParseFallback: the process sets GODEBUG urlmaxqueryparams, so the
// limit is not the default and ParseQuery itself answers.
var queryParseFallback = strings.Contains(os.Getenv("GODEBUG"), "urlmaxqueryparams")

// escapedKeyIs reports whether url.QueryUnescape(k) succeeds and equals key,
// unescaping k as it compares instead of into a new string. A mismatch is
// answered as soon as it shows: a k that does not unescape is dropped by
// ParseQuery, and one that unescapes to another key is another key, so
// either way it is not key. A match has unescaped all of k.
func escapedKeyIs(k, key string) bool {
	if strings.IndexByte(k, '%') < 0 && strings.IndexByte(k, '+') < 0 {
		return k == key
	}
	j := 0
	for i := 0; i < len(k); i++ {
		c := k[i]
		switch c {
		case '+':
			c = ' '
		case '%':
			if i+2 >= len(k) || !isHex(k[i+1]) || !isHex(k[i+2]) {
				return false
			}
			c = unhex(k[i+1])<<4 | unhex(k[i+2])
			i += 2
		}
		if j >= len(key) || key[j] != c {
			return false
		}
		j++
	}
	return j == len(key)
}

func isHex(c byte) bool {
	return '0' <= c && c <= '9' || 'a' <= c && c <= 'f' || 'A' <= c && c <= 'F'
}

func unhex(c byte) byte {
	switch {
	case '0' <= c && c <= '9':
		return c - '0'
	case 'a' <= c && c <= 'f':
		return c - 'a' + 10
	default:
		return c - 'A' + 10
	}
}
