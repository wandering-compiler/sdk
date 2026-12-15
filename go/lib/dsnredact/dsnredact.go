// Package dsnredact masks the credentials a connection string can carry, so
// an error or log line that has to name the DSN it is about does not also
// print the password.
//
// It is deliberately textual rather than a URL round-trip: the strings it is
// handed are often the ones that FAILED to parse (a misspelt scheme, a stray
// character), and those are exactly the ones that end up in an error message.
package dsnredact

import (
	"errors"
	"net/url"
	"regexp"
	"strings"
)

// Mask is what a redacted secret is replaced with.
const Mask = "xxxxx"

var (
	// `scheme://user:secret@host` — everything between the first `:` after
	// the user and the LAST `@` is treated as the password. Greedy on
	// purpose: a password containing a literal `@` must not leave its tail
	// behind, and masking a few extra characters of a broken DSN costs
	// nothing.
	userinfo = regexp.MustCompile(`(://[^:/@\s]*:)[^\s]*@`)
	// `nats://secret@host` — NATS reads a userinfo with no `:` as a TOKEN,
	// the whole credential, where every other scheme here has a username
	// that is not a secret. A bus DSN of this shape printed by a failed
	// connect would otherwise land in the log whole.
	natsToken = regexp.MustCompile(`((?i:nats|tls)://)[^:/@\s]+@`)
	// `password=secret` in a libpq keyword DSN or a URL query, and the
	// other parameter names drivers use for a secret (secretParams). A
	// libpq value takes a backslash-escaped character literally, quoted
	// (`'it\'s'`) or bare (`a\ b`), so an escaped quote or space does not
	// end the mask early; an unterminated quote masks to the end.
	keyword = regexp.MustCompile(`(?i)\b(` + strings.Join(secretParams, "|") + `)=('(?:[^'\\]|\\.)*(?:'|\\?$)|(?:\\.|[^&\s\\])*\\?)`)
)

// secretParams are the parameter names whose value is a credential: a
// libpq keyword, a URL query parameter (an Azure Blob `key` or `sas`, a SAS
// token's own `sig`, a client secret) or an Azure connection-string field.
// Longest first, so the regexp prefers `secret_key` to `secret`.
var secretParams = []string{
	"secret_access_key", "sharedaccesssignature", "client_secret", "access_token",
	"sslpassword", "account_key", "accountkey", "access_key", "secret_key",
	"authtoken", "password", "passwd", "secret", "token", "auth", "pass",
	"pwd", "sas", "sig", "key",
}

// SecretParam reports whether a parameter of this name (any case) carries a
// credential, by the rule String masks `name=value` with.
func SecretParam(name string) bool {
	for _, p := range secretParams {
		if strings.EqualFold(name, p) {
			return true
		}
	}
	return false
}

// String returns s with every credential it recognises replaced by [Mask].
// Strings with no credentials come back unchanged.
func String(s string) string {
	s = userinfo.ReplaceAllString(s, "${1}"+Mask+"@")
	s = natsToken.ReplaceAllString(s, "${1}"+Mask+"@")
	return keyword.ReplaceAllString(s, "${1}="+Mask)
}

// Err redacts the URL a *url.Error carries, in place, and returns err. The
// standard library quotes the whole input in that error, password included,
// and every DSN parse in this tree surfaces it.
func Err(err error) error {
	var ue *url.Error
	if errors.As(err, &ue) {
		ue.URL = String(ue.URL)
	}
	return err
}
