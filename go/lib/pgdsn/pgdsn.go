// Package pgdsn reads a PostgreSQL connection string exactly the way pgx
// (v5.13, github.com/jackc/pgx/v5/pgconn) reads it, so code that inspects
// or rewrites a DSN before handing it to pgx sees what pgx will see.
//
// Since v5.11 pgx parses a connection URI with a port of libpq's own parser
// (conninfo_uri_parse_options / conninfo_uri_decode), not with net/url, and
// the two disagree in ways an operator notices:
//
//   - `+` is a literal plus sign, never a space; a space is `%20`.
//     `options=-c+search_path=x` reaches the server as `-c+search_path=x`.
//   - A query parameter named twice takes its LAST value.
//   - A query pair must hold exactly one raw `=`; `options=-c search_path=x`
//     (a second raw `=`) is refused — encode it as `%3D`.
//   - Percent-decoding accepts `%` plus exactly two hex digits only and
//     refuses `%00`; leading and trailing spaces of a component are dropped
//     and an inner raw space is refused.
//   - There is no fragment: `#` is an ordinary character of whatever
//     component it is in.
//   - The userinfo ends at the first `@` before the first `/`, even an `@`
//     inside what looks like a query; `postgres://h1:5432,h2:5433/db` names
//     two hosts.
//   - `ssl=true` (and only `true`) is an alias of `sslmode=require` when it
//     comes after any explicit `sslmode`.
//
// The keyword/value form (`host=db options='-c search_path=x'`) follows
// libpq: a backslash takes the next character literally, in a bare value
// and in a single-quoted one, so a Windows path is written `C:\\dir` or
// `'C:\\dir'`; a backslash at the very end of a bare value is dropped.
//
// Only the connection string is read here: pgx's environment (PGHOST, …),
// defaults and service file are not merged in, and values are not
// validated (a port need not be a number). `options` is returned as the
// single string pgx sends; splitting it into settings is the server's rule,
// not pgx's.
package pgdsn

import (
	"errors"
	"fmt"
	"strings"
)

// IsURL reports whether pgx reads dsn as a URI rather than as keyword/value
// pairs: it does for exactly the prefixes `postgres://` and `postgresql://`.
func IsURL(dsn string) bool {
	return strings.HasPrefix(dsn, "postgres://") || strings.HasPrefix(dsn, "postgresql://")
}

// Parse returns the settings pgx reads from dsn, keyed the way pgx keys them
// (`dbname` is `database`), or the error for a string pgx refuses to parse.
func Parse(dsn string) (map[string]string, error) {
	if IsURL(dsn) {
		u, err := parseURL(dsn)
		if err != nil {
			return nil, err
		}
		return u.settings, nil
	}
	return parseKeywordValue(dsn)
}

// Append adds the setting name=value to dsn in dsn's own form, after
// everything the operator wrote, so a later occurrence of name would win in
// both forms; callers append only what dsn does not name. The URL form
// percent-encodes name and value, the keyword form quotes the value when
// libpq needs it to. ok is false, and dsn is returned unchanged, when dsn
// does not parse.
func Append(dsn, name, value string) (string, bool) {
	if IsURL(dsn) {
		u, err := parseURL(dsn)
		if err != nil {
			return dsn, false
		}
		entry := Escape(name) + "=" + Escape(value)
		switch {
		case !u.hasQuery:
			return dsn + "?" + entry, true
		case strings.HasSuffix(dsn, "?") || strings.HasSuffix(dsn, "&"):
			// An empty pair is a parse error in libpq ("missing key/value
			// separator"), so no `&` after a `?` or `&` already there.
			return dsn + entry, true
		default:
			return dsn + "&" + entry, true
		}
	}
	if _, err := parseKeywordValue(dsn); err != nil {
		return dsn, false
	}
	entry := name + "=" + quoteKeywordValue(value)
	if strings.TrimRight(dsn, " \t\n\r\v\f") == "" {
		return entry, true
	}
	// A trailing backslash in a bare value escapes the end of the string;
	// a separating space after it would become part of the value.
	if strings.HasSuffix(dsn, `\`) {
		return dsn, false
	}
	return dsn + " " + entry, true
}

// Escape percent-encodes s for a URI component pgx decodes: every byte
// outside RFC 3986's unreserved set is written `%XX`, so `+`, space, `=`,
// `&`, `#` and `%` all survive as themselves.
func Escape(s string) string {
	const hex = "0123456789ABCDEF"
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '-' || c == '.' || c == '_' || c == '~' {
			b.WriteByte(c)
			continue
		}
		b.WriteByte('%')
		b.WriteByte(hex[c>>4])
		b.WriteByte(hex[c&15])
	}
	return b.String()
}

// WithoutPassword returns a URL-form dsn with its userinfo password removed
// and the decoded password, for a client that should get the password
// another way (PGPASSWORD) than on its command line. ok is false for a DSN
// that is not a URL, does not parse, or carries no password; dsn then comes
// back unchanged.
func WithoutPassword(dsn string) (stripped, password string, ok bool) {
	if !IsURL(dsn) {
		return dsn, "", false
	}
	u, err := parseURL(dsn)
	if err != nil || u.passwordStart < 0 {
		return dsn, "", false
	}
	pw, has := u.settings["password"]
	if !has {
		return dsn, "", false
	}
	// passwordStart is the `:` before the password; the `@` follows it.
	return dsn[:u.passwordStart] + dsn[u.passwordEnd:], pw, true
}

// parsedURL is what parseURL learns beyond the settings: whether the URI
// has a query part (so an appended setting needs `&` rather than `?`) and
// where the raw password sits.
type parsedURL struct {
	settings                   map[string]string
	hasQuery                   bool
	passwordStart, passwordEnd int // dsn[passwordStart:passwordEnd] is `:password`; -1 when none
}

// parseURL mirrors pgconn.parseURLSettings.
func parseURL(dsn string) (parsedURL, error) {
	out := parsedURL{settings: map[string]string{}, passwordStart: -1, passwordEnd: -1}
	if strings.IndexByte(dsn, 0) >= 0 {
		return out, errors.New("forbidden NUL byte in connection string")
	}
	p, ok := strings.CutPrefix(dsn, "postgresql://")
	if !ok {
		p, ok = strings.CutPrefix(dsn, "postgres://")
	}
	if !ok {
		return out, errors.New("not a postgres:// or postgresql:// URI")
	}
	// The userinfo ends at the first '@' before the first '/', as in libpq.
	if i := strings.IndexAny(p, "@/"); i >= 0 && p[i] == '@' {
		base := len(dsn) - len(p)
		user, password, hasPassword := strings.Cut(p[:i], ":")
		p = p[i+1:]
		if user != "" {
			v, err := uriDecode(user)
			if err != nil {
				return out, err
			}
			out.settings["user"] = v
		}
		if hasPassword {
			out.passwordStart = base + len(user)
			out.passwordEnd = base + i
			if password != "" {
				v, err := uriDecode(password)
				if err != nil {
					return out, errors.New("invalid percent-encoding in password")
				}
				out.settings["password"] = v
			}
		}
	}

	var hosts, ports strings.Builder
	for {
		if strings.HasPrefix(p, "[") {
			end := strings.IndexByte(p, ']')
			if end < 0 {
				return out, errors.New(`end of string reached when looking for matching "]" in IPv6 host address in URI`)
			}
			if end == 1 {
				return out, errors.New("IPv6 host address may not be empty in URI")
			}
			hosts.WriteString(p[1:end])
			p = p[end+1:]
			if c := peek(p); c != 0 && c != ':' && c != '/' && c != '?' && c != ',' {
				return out, fmt.Errorf("unexpected character %q after an IPv6 host address in URI", c)
			}
		} else {
			i := strings.IndexAny(p, ":/?,")
			if i < 0 {
				i = len(p)
			}
			hosts.WriteString(p[:i])
			p = p[i:]
		}
		if peek(p) == ':' {
			p = p[1:]
			i := strings.IndexAny(p, "/?,")
			if i < 0 {
				i = len(p)
			}
			ports.WriteString(p[:i])
			p = p[i:]
		}
		if peek(p) != ',' {
			break
		}
		p = p[1:]
		hosts.WriteByte(',')
		ports.WriteByte(',')
	}
	if hosts.Len() > 0 {
		v, err := uriDecode(hosts.String())
		if err != nil {
			return out, err
		}
		out.settings["host"] = v
	}
	if ports.Len() > 0 {
		v, err := uriDecode(ports.String())
		if err != nil {
			return out, err
		}
		out.settings["port"] = v
	}

	if peek(p) == '/' {
		db := p[1:]
		p = ""
		if i := strings.IndexByte(db, '?'); i >= 0 {
			p, db = db[i:], db[:i]
		}
		if db != "" {
			v, err := uriDecode(db)
			if err != nil {
				return out, err
			}
			out.settings["database"] = v
		}
	}
	if peek(p) == '?' {
		out.hasQuery = true
		query := map[string]string{}
		if err := parseQuery(p[1:], query); err != nil {
			return out, err
		}
		for k, v := range query {
			out.settings[k] = v
		}
	}
	return out, nil
}

// parseQuery mirrors pgconn.parseURLQueryParams: `&`-separated pairs, one
// raw `=` each, both halves percent-decoded, the last occurrence wins, and
// `ssl=true` stands for `sslmode=require` when no later sslmode follows.
func parseQuery(params string, settings map[string]string) error {
	sslWasLast := false
	for params != "" {
		pair := params
		if i := strings.IndexByte(params, '&'); i >= 0 {
			pair, params = params[:i], params[i+1:]
		} else {
			params = ""
		}
		rawKey, rawValue, found := strings.Cut(pair, "=")
		if !found {
			return fmt.Errorf("missing key/value separator \"=\" in URI query parameter %q", rawKey)
		}
		if strings.IndexByte(rawValue, '=') >= 0 {
			return fmt.Errorf("extra key/value separator \"=\" in URI query parameter %q (encode it as %%3D)", rawKey)
		}
		key, err := uriDecode(rawKey)
		if err != nil {
			return err
		}
		key = canonicalKey(key)
		value, err := uriDecode(rawValue)
		if err != nil {
			if key == "password" || key == "sslpassword" {
				return fmt.Errorf("invalid percent-encoding in %s", key)
			}
			return err
		}
		switch key {
		case "ssl":
			sslWasLast = true
		case "sslmode":
			sslWasLast = false
		}
		settings[key] = value
	}
	if v, ok := settings["ssl"]; ok && v == "true" {
		delete(settings, "ssl")
		if sslWasLast {
			settings["sslmode"] = "require"
		}
	}
	return nil
}

// uriDecode mirrors pgconn.uriDecode (libpq's conninfo_uri_decode).
func uriDecode(raw string) (string, error) {
	var b strings.Builder
	b.Grow(len(raw))
	i := 0
	for i < len(raw) && raw[i] == ' ' {
		i++
	}
	for i < len(raw) && raw[i] != ' ' {
		if raw[i] != '%' {
			b.WriteByte(raw[i])
			i++
			continue
		}
		var hi, lo byte
		var ok1, ok2 bool
		if i+1 < len(raw) {
			hi, ok1 = hexDigit(raw[i+1])
		}
		if i+2 < len(raw) {
			lo, ok2 = hexDigit(raw[i+2])
		}
		if !ok1 || !ok2 {
			return "", errors.New("invalid percent-encoded token in URI")
		}
		c := hi<<4 | lo
		if c == 0 {
			return "", errors.New("forbidden value %00 in percent-encoded value in URI")
		}
		b.WriteByte(c)
		i += 3
	}
	for i < len(raw) && raw[i] == ' ' {
		i++
	}
	if i < len(raw) {
		return "", errors.New("unexpected spaces found in URI, use percent-encoded spaces (%20) instead")
	}
	return b.String(), nil
}

func hexDigit(c byte) (byte, bool) {
	switch {
	case c >= '0' && c <= '9':
		return c - '0', true
	case c >= 'A' && c <= 'F':
		return c - 'A' + 10, true
	case c >= 'a' && c <= 'f':
		return c - 'a' + 10, true
	}
	return 0, false
}

func peek(s string) byte {
	if s == "" {
		return 0
	}
	return s[0]
}

// canonicalKey mirrors pgconn.canonicalConnStringKey.
func canonicalKey(k string) string {
	if k == "dbname" {
		return "database"
	}
	return k
}

const spaces = " \t\n\r\v\f"

func isSpace(c byte) bool { return strings.IndexByte(spaces, c) >= 0 }

// parseKeywordValue mirrors pgconn.parseKeywordValueSettings.
func parseKeywordValue(s string) (map[string]string, error) {
	settings := map[string]string{}
	if strings.IndexByte(s, 0) >= 0 {
		return nil, errors.New("forbidden NUL byte in connection string")
	}
	s = strings.TrimLeft(s, spaces)
	for len(s) > 0 {
		eq := strings.IndexByte(s, '=')
		if eq < 0 {
			return nil, errors.New("invalid keyword/value")
		}
		key := strings.Trim(s[:eq], spaces)
		if i := strings.IndexAny(key, spaces); i >= 0 {
			return nil, fmt.Errorf("missing \"=\" after %q in connection info string", key[:i])
		}
		s = strings.TrimLeft(s[eq+1:], spaces)
		var val string
		switch {
		case len(s) == 0:
		case s[0] != '\'':
			end := 0
			for ; end < len(s); end++ {
				if isSpace(s[end]) {
					break
				}
				if s[end] == '\\' {
					end++
					if end == len(s) {
						break
					}
				}
			}
			val = unescapeKeywordValue(s[:end])
			s = strings.TrimLeft(s[end:], spaces)
		default:
			s = s[1:]
			end := 0
			for ; end < len(s); end++ {
				if s[end] == '\'' {
					break
				}
				if s[end] == '\\' {
					end++
					if end == len(s) {
						return nil, errors.New("unterminated quoted string in connection info string")
					}
				}
			}
			if end == len(s) {
				return nil, errors.New("unterminated quoted string in connection info string")
			}
			val = unescapeKeywordValue(s[:end])
			s = strings.TrimLeft(s[end+1:], spaces)
		}
		key = canonicalKey(key)
		if key == "" {
			return nil, errors.New("invalid keyword/value")
		}
		if key == "user" && val == "" {
			continue
		}
		settings[key] = val
	}
	return settings, nil
}

// unescapeKeywordValue mirrors pgconn.unescapeKeywordValue: a backslash is
// dropped and the next character taken literally; one at the very end is
// dropped.
func unescapeKeywordValue(s string) string {
	if !strings.Contains(s, `\`) {
		return s
	}
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); i++ {
		if s[i] == '\\' {
			i++
			if i == len(s) {
				break
			}
		}
		b.WriteByte(s[i])
	}
	return b.String()
}

// quoteKeywordValue writes v so parseKeywordValue reads it back as v: bare
// when it is non-empty and holds no space, quote or backslash, otherwise
// single-quoted with `'` and `\` backslash-escaped.
func quoteKeywordValue(v string) string {
	if v != "" && !strings.ContainsAny(v, spaces+`'\`) {
		return v
	}
	var b strings.Builder
	b.WriteByte('\'')
	for i := 0; i < len(v); i++ {
		if v[i] == '\'' || v[i] == '\\' {
			b.WriteByte('\\')
		}
		b.WriteByte(v[i])
	}
	b.WriteByte('\'')
	return b.String()
}
