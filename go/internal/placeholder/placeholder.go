// Package placeholder fills the `{name}` holes of a msgid. It is shared by
// lib/i18n (which fills a translated sentence) and core/grpcerr (which fills
// the untranslated operator's copy), so both read a placeholder the same way.
package placeholder

import "strings"

// Fill walks `msg` once, left to right, replacing each `{name}` token with
// `params[name]`. Cheap early-out when the message has no `{` or params is
// empty. Unknown placeholder names pass through verbatim — a translation that
// referenced `{foo}` the caller didn't supply renders as literal `{foo}`
// rather than crashing.
//
// Single pass: a substituted value is copied to the output and never scanned
// again, so a parameter value that itself contains `{other}` (user input,
// typically) stays literal. The result depends only on `msg` and `params`,
// never on map iteration order.
func Fill(msg string, params map[string]string) string {
	if len(params) == 0 || !strings.ContainsRune(msg, '{') {
		return msg
	}
	var b strings.Builder
	b.Grow(len(msg))
	for i := 0; i < len(msg); {
		if msg[i] == '{' {
			if end := strings.IndexByte(msg[i+1:], '}'); end >= 0 {
				name := msg[i+1 : i+1+end]
				if v, ok := params[name]; ok && !strings.ContainsRune(name, '{') {
					b.WriteString(v)
					i += end + 2
					continue
				}
			}
		}
		b.WriteByte(msg[i])
		i++
	}
	return b.String()
}
