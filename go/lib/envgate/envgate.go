// Package envgate closes an environment behind HTTP basic auth: a test or
// staging server before launch, which must not be open to the internet. Every
// listener a generated binary publishes wraps it (the REST gateway, the admin,
// the MCP endpoint), so the gate holds on every target, an AWS ALB or a cloud
// ingress included; the swarm edge closes the static sites and node frontends
// with the same credentials.
//
// It is off unless the environment sets a password ([EnvPassword]); infra.yaml's
// `basic_auth` on an environment makes the deploy set it from the console.
//
// A request passes when it carries any one of:
//
//   - `Authorization: Basic` with the gate's credentials — what a browser sends
//     after its login prompt. The header is removed before the application
//     sees it, so the auth plugin's own Basic method never reads the gate's
//     password as an account's.
//   - the cookie the gate set on that answer ([CookieName]) — so a browser app
//     whose API calls carry `Authorization: Bearer` keeps passing. Its value is
//     an HMAC of the credentials: changing the password signs every browser out.
//   - `W17-Basic-Auth: <base64 user:password>` — for a program whose
//     Authorization header is already its bearer token (tests, an MCP client).
//
// Always open: [healthz.Path] (the orchestrator's probe), ACME HTTP challenges,
// and a CORS preflight, which a browser sends without credentials. More paths
// open with [EnvOpen] — a payment provider's webhook, typically.
package envgate

import (
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"net/http"
	"os"
	"path"
	"strings"

	"github.com/wandering-compiler/sdk/go/core/healthz"
	"github.com/wandering-compiler/sdk/go/lib/httpheader"
)

// The environment the gate reads.
const (
	// EnvPassword turns the gate on; empty leaves the listener open.
	EnvPassword = "W17_BASIC_AUTH_PASSWORD" //nolint:gosec // G101: a variable's name, not a credential
	// EnvUser is the user name; empty means [DefaultUser].
	EnvUser = "W17_BASIC_AUTH_USER"
	// EnvOpen lists more open paths, comma-separated. An entry ending in `/`
	// opens everything under it; any other opens the path and what is under it.
	EnvOpen = "W17_BASIC_AUTH_OPEN"
	// EnvRealm names the realm the browser's prompt shows; empty means "w17".
	EnvRealm = "W17_BASIC_AUTH_REALM"
)

const (
	// DefaultUser is the user name when [EnvUser] is empty.
	DefaultUser = "w17"
	// Header carries the credentials for a client whose Authorization header
	// is taken.
	Header = httpheader.W17BasicAuth
	// CookieName is the cookie a passed browser keeps.
	CookieName = "w17_basic_auth"
)

// alwaysOpen are open whatever the configuration.
var alwaysOpen = []string{healthz.Path, "/.well-known/acme-challenge/"}

// Config is one gate. The zero Config (no password) lets everything through.
type Config struct {
	User     string
	Password string
	Realm    string
	// Open are more open paths, as [EnvOpen].
	Open []string
}

// FromEnv reads the gate from the process environment.
func FromEnv() Config {
	c := Config{
		User:     os.Getenv(EnvUser),
		Password: os.Getenv(EnvPassword),
		Realm:    os.Getenv(EnvRealm),
	}
	for _, p := range strings.Split(os.Getenv(EnvOpen), ",") {
		if p = strings.TrimSpace(p); p != "" {
			c.Open = append(c.Open, p)
		}
	}
	return c
}

// Middleware is FromEnv().Wrap — what a generated listener calls.
func Middleware(next http.Handler) http.Handler { return FromEnv().Wrap(next) }

// On reports whether the gate checks anything.
func (c Config) On() bool { return c.Password != "" }

// Wrap returns next behind the gate, or next itself when the gate is off.
func (c Config) Wrap(next http.Handler) http.Handler {
	if !c.On() {
		return next
	}
	if c.User == "" {
		c.User = DefaultUser
	}
	if c.Realm == "" {
		c.Realm = "w17"
	}
	token := c.cookieValue()
	challenge := `Basic realm="` + strings.ReplaceAll(c.Realm, `"`, "") + `", charset="UTF-8"`
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if c.open(r) {
			next.ServeHTTP(w, r)
			return
		}
		if ck, err := r.Cookie(CookieName); err == nil && hmac.Equal([]byte(ck.Value), []byte(token)) {
			next.ServeHTTP(w, r)
			return
		}
		if v := httpheader.First(r.Header, Header); v != "" && c.matches(strings.TrimPrefix(strings.TrimSpace(v), "Basic ")) {
			delete(r.Header, Header)
			next.ServeHTTP(w, r)
			return
		}
		if v, ok := basicPayload(httpheader.First(r.Header, httpheader.Authorization)); ok && c.matches(v) {
			delete(r.Header, httpheader.Authorization)
			http.SetCookie(w, &http.Cookie{
				Name: CookieName, Value: token, Path: "/",
				HttpOnly: true, Secure: true, SameSite: http.SameSiteLaxMode,
			})
			next.ServeHTTP(w, r)
			return
		}
		w.Header()[httpheader.WWWAuthenticate] = []string{challenge}
		w.Header()[httpheader.ContentType] = []string{"text/plain; charset=utf-8"}
		w.Header()[httpheader.CacheControl] = []string{"no-store"}
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte("this environment is closed: sign in with its basic auth credentials\n"))
	})
}

func (c Config) open(r *http.Request) bool {
	// A CORS preflight never carries credentials; the request it announces does.
	if r.Method == http.MethodOptions && httpheader.First(r.Header, httpheader.Origin) != "" && httpheader.First(r.Header, httpheader.AccessControlRequestMethod) != "" {
		return true
	}
	// Only a clean path opens: `/healthz/../api/…` or an escaped slash must
	// not reach a router that resolves it differently from this check.
	p := r.URL.Path
	if r.URL.RawPath != "" || (path.Clean(p) != p && path.Clean(p)+"/" != p) {
		return false
	}
	for _, list := range [][]string{alwaysOpen, c.Open} {
		for _, o := range list {
			if strings.HasSuffix(o, "/") {
				if strings.HasPrefix(p, o) {
					return true
				}
			} else if p == o || strings.HasPrefix(p, o+"/") {
				return true
			}
		}
	}
	return false
}

// matches compares a base64 `user:password` with the gate's in constant time.
func (c Config) matches(b64 string) bool {
	raw, err := base64.StdEncoding.DecodeString(strings.TrimSpace(b64))
	if err != nil {
		return false
	}
	user, pass, ok := strings.Cut(string(raw), ":")
	if !ok {
		return false
	}
	// Hashed first, so the comparison's time says nothing of the lengths.
	gu, gp := sha256.Sum256([]byte(c.User)), sha256.Sum256([]byte(c.Password))
	u, p := sha256.Sum256([]byte(user)), sha256.Sum256([]byte(pass))
	return subtle.ConstantTimeCompare(gu[:], u[:])&subtle.ConstantTimeCompare(gp[:], p[:]) == 1
}

// cookieValue is an HMAC of the credentials under a fixed label: the same on
// every replica, void once the password changes.
func (c Config) cookieValue() string {
	m := hmac.New(sha256.New, []byte(c.Password))
	m.Write([]byte("w17 basic auth\x00" + c.User))
	return base64.RawURLEncoding.EncodeToString(m.Sum(nil))
}

func basicPayload(h string) (string, bool) {
	const prefix = "basic "
	if len(h) < len(prefix) || !strings.EqualFold(h[:len(prefix)], prefix) {
		return "", false
	}
	return h[len(prefix):], true
}
