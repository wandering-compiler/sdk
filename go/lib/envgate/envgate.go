// Package envgate closes an environment behind HTTP basic auth: a test or
// staging server before launch, which must not be open to the internet. Every
// listener a generated binary publishes wraps it (the REST gateway with its
// SSE and WebSocket streams and its static frontend, the admin, the MCP
// endpoint, the rpc surface's gRPC), so the gate holds on every target, an AWS
// ALB or a cloud ingress included; the swarm edge closes the routed workloads
// (node frontends, static websites) with the same credentials.
//
// It is off unless the environment sets a password ([EnvPassword]); infra.yaml's
// `basic_auth` on an environment makes the deploy set it from the console.
//
// An HTTP request passes when it carries any one of:
//
//   - `Authorization: Basic` with the gate's credentials — what a browser sends
//     after its login prompt.
//   - the cookie the gate set on that answer ([CookieName]) — so a browser app
//     whose API calls carry `Authorization: Bearer` or `DPoP` keeps passing.
//     Its value is an HMAC of the credentials: changing the password signs
//     every browser out.
//   - `W17-Basic-Auth: <base64 user:password>` — for a program whose
//     Authorization header is already its bearer token (tests, an MCP client).
//
// A gRPC call passes with the `w17-basic-auth` metadata alone ([GRPCMetadata]):
// a gRPC caller's `authorization` is the surface's own credential.
//
// The gate's credential is consumed here: `W17-Basic-Auth` never reaches the
// application, nor does an `Authorization: Basic` that carries the gate's
// credentials — a browser repeats them on every request once it signed in,
// beside the cookie. Another Basic credential (an account's, which the auth
// plugin's Basic method reads) is the application's and passes untouched.
//
// Wrong credentials are guesses: with a limiter ([Config.Limit],
// [MiddlewareScope]) each failed attempt spends a token of the caller's
// per-address bucket and a correct one gives it back, so a caller out of
// tokens is answered 429 before its credentials are looked at. A request
// without any credential (a browser's first, which draws the prompt) and a
// stale cookie (unguessable, left over from an earlier password) spend
// nothing.
//
// Always open: [healthz.Path] (the orchestrator's probe), ACME HTTP challenges,
// a CORS preflight, which a browser sends without credentials, and the gRPC
// health service. More paths open with [EnvOpen] — a payment provider's
// webhook, typically.
package envgate

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"net/http"
	"os"
	"path"
	"strings"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/wandering-compiler/sdk/go/core/healthz"
	"github.com/wandering-compiler/sdk/go/internal/callmeta"
	"github.com/wandering-compiler/sdk/go/lib/httpheader"
	"github.com/wandering-compiler/sdk/go/lib/ratelimit"
)

// The environment the gate reads.
const (
	// EnvPassword turns the gate on; empty leaves the listener open.
	EnvPassword = "W17_BASIC_AUTH_PASSWORD" //nolint:gosec // G101: a variable's name, not a credential
	// EnvUser is the user name; empty means [DefaultUser].
	EnvUser = "W17_BASIC_AUTH_USER"
	// EnvOpen lists more open paths, comma-separated. An entry ending in `/`
	// opens everything under it; any other opens the path and what is under it.
	// On a gRPC listener an entry matches the full method name
	// (`/pkg.Service/` opens a service).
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
	// GRPCMetadata is [Header] as gRPC metadata.
	GRPCMetadata = "w17-basic-auth"
	// CookieName is the cookie a passed browser keeps.
	CookieName = "w17_basic_auth"
	// LimitTransport names the gate's failed attempts in the limiter's
	// variables: `<PREFIX>_<SCOPE>_RATELIMIT_BASIC_AUTH_PER_MINUTE` / `_BURST`
	// override the scope's rate for the gate alone ([MiddlewareScope]).
	LimitTransport = "BASIC_AUTH"
)

// alwaysOpen are open whatever the configuration.
var alwaysOpen = []string{healthz.Path, "/.well-known/acme-challenge/"}

// grpcHealth is the gRPC health service: `<binary> health` and an
// orchestrator's probe ask it without credentials.
const grpcHealth = "/grpc.health.v1.Health/"

// Config is one gate. The zero Config (no password) lets everything through.
type Config struct {
	User     string
	Password string
	Realm    string
	// Open are more open paths, as [EnvOpen].
	Open []string
	// Limit bounds the failed attempts of one client address (its
	// [ratelimit.Limiter.ReserveRequest] / Reserve): nil limits nothing.
	Limit *ratelimit.Limiter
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

// FromEnvScope is [FromEnv] with its failed attempts limited per client
// address by the scope's limiter of a surface (ratelimit.FromEnvScope with
// [LimitTransport]): the scope's trusted proxies resolve the caller, so a
// listener behind the edge keys each client by its own address, and the
// scope's rate applies unless `<PREFIX>_<SCOPE>_RATELIMIT_BASIC_AUTH_*`
// overrides it. The gateway's scope is PUBLIC, the admin's LOGIN.
func FromEnvScope(prefix, scope string) Config {
	c := FromEnv()
	if c.On() {
		c.Limit = ratelimit.New(ratelimit.FromEnvScope(prefix, scope, LimitTransport))
	}
	return c
}

// Middleware is FromEnv().Wrap: the gate without a limit on failed attempts.
// A generated listener calls [MiddlewareScope].
func Middleware(next http.Handler) http.Handler { return FromEnv().Wrap(next) }

// MiddlewareScope is FromEnvScope(prefix, scope).Wrap — what a generated
// listener calls.
func MiddlewareScope(prefix, scope string) func(http.Handler) http.Handler {
	return FromEnvScope(prefix, scope).Wrap
}

// On reports whether the gate checks anything.
func (c Config) On() bool { return c.Password != "" }

func (c Config) defaulted() Config {
	if c.User == "" {
		c.User = DefaultUser
	}
	if c.Realm == "" {
		c.Realm = "w17"
	}
	return c
}

// Wrap returns next behind the gate, or next itself when the gate is off.
func (c Config) Wrap(next http.Handler) http.Handler {
	if !c.On() {
		return next
	}
	c = c.defaulted()
	token := c.cookieValue()
	challenge := `Basic realm="` + strings.ReplaceAll(c.Realm, `"`, "") + `", charset="UTF-8"`
	refuse := func(w http.ResponseWriter, code int, msg string) {
		if code == http.StatusUnauthorized {
			w.Header()[httpheader.WWWAuthenticate] = []string{challenge}
		} else {
			w.Header()[httpheader.RetryAfter] = []string{"60"}
		}
		w.Header()[httpheader.ContentType] = []string{"text/plain; charset=utf-8"}
		w.Header()[httpheader.CacheControl] = []string{"no-store"}
		w.WriteHeader(code)
		_, _ = w.Write([]byte(msg))
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hdr := httpheader.First(r.Header, Header)
		authz, isBasic := basicPayload(httpheader.First(r.Header, httpheader.Authorization))
		// pass consumes the gate's credentials and hands the request on.
		pass := func() {
			delete(r.Header, Header)
			if isBasic && c.matches(authz) {
				delete(r.Header, httpheader.Authorization)
			}
			next.ServeHTTP(w, r)
		}
		if c.open(r) {
			pass()
			return
		}
		if ck, err := r.Cookie(CookieName); err == nil && hmac.Equal([]byte(ck.Value), []byte(token)) {
			pass()
			return
		}
		if hdr == "" && !isBasic {
			refuse(w, http.StatusUnauthorized, "this environment is closed: sign in with its basic auth credentials\n")
			return
		}
		ok, done := c.Limit.ReserveRequest(r)
		if !ok {
			refuse(w, http.StatusTooManyRequests, "too many failed sign-ins from this address: try again later\n")
			return
		}
		if hdr != "" && c.matches(strings.TrimPrefix(strings.TrimSpace(hdr), "Basic ")) {
			done(false)
			pass()
			return
		}
		if isBasic && c.matches(authz) {
			done(false)
			http.SetCookie(w, &http.Cookie{
				Name: CookieName, Value: token, Path: "/",
				HttpOnly: true, Secure: true, SameSite: http.SameSiteLaxMode,
			})
			pass()
			return
		}
		done(true)
		refuse(w, http.StatusUnauthorized, "this environment is closed: sign in with its basic auth credentials\n")
	})
}

// UnaryServerInterceptor is the gate of a gRPC listener for unary calls, a
// pass-through when the gate is off.
func (c Config) UnaryServerInterceptor() grpc.UnaryServerInterceptor {
	if !c.On() {
		return func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
			return handler(ctx, req)
		}
	}
	c = c.defaulted()
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		ctx, err := c.checkGRPC(ctx, info.FullMethod)
		if err != nil {
			return nil, err
		}
		return handler(ctx, req)
	}
}

// StreamServerInterceptor is the gate of a gRPC listener for streams, a
// pass-through when the gate is off.
func (c Config) StreamServerInterceptor() grpc.StreamServerInterceptor {
	if !c.On() {
		return func(srv any, ss grpc.ServerStream, _ *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
			return handler(srv, ss)
		}
	}
	c = c.defaulted()
	return func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		ctx, err := c.checkGRPC(ss.Context(), info.FullMethod)
		if err != nil {
			return err
		}
		return handler(srv, &gatedStream{ServerStream: ss, ctx: ctx})
	}
}

type gatedStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (s *gatedStream) Context() context.Context { return s.ctx }

// checkGRPC admits a call carrying the gate's credentials in [GRPCMetadata],
// and returns its context without them.
func (c Config) checkGRPC(ctx context.Context, method string) (context.Context, error) {
	// Taken off the client's metadata whatever the outcome: the gate runs
	// before anything else reads the call (the rpc surface's untrusted
	// parse, its auth method's input), so nothing past it sees the
	// credential.
	consumed, vals := callmeta.TakeClientValues(ctx, GRPCMetadata)
	if strings.HasPrefix(method, grpcHealth) || c.openPath(method) {
		return consumed, nil
	}
	if len(vals) == 0 {
		return nil, status.Error(codes.Unauthenticated, "this environment is closed: send its basic auth credentials in the "+GRPCMetadata+" metadata")
	}
	ok, done := c.Limit.Reserve(ctx)
	if !ok {
		return nil, status.Error(codes.ResourceExhausted, "too many failed sign-ins from this address: try again later")
	}
	// One value: a repeated credential is refused, not chosen from.
	if len(vals) == 1 && c.matches(strings.TrimPrefix(strings.TrimSpace(vals[0]), "Basic ")) {
		done(false)
		return consumed, nil
	}
	done(true)
	return nil, status.Error(codes.Unauthenticated, "this environment is closed: the "+GRPCMetadata+" credentials are wrong")
}

func (c Config) open(r *http.Request) bool {
	// A CORS preflight never carries credentials; the request it announces does.
	if r.Method == http.MethodOptions && httpheader.First(r.Header, httpheader.Origin) != "" && httpheader.First(r.Header, httpheader.AccessControlRequestMethod) != "" {
		return true
	}
	// Only a clean path opens: `/healthz/../api/…` or an escaped character
	// must not reach a router that resolves it differently from this check.
	return c.openPath(r.URL.EscapedPath())
}

func (c Config) openPath(p string) bool {
	if strings.Contains(p, "%") || (path.Clean(p) != p && path.Clean(p)+"/" != p) {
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
