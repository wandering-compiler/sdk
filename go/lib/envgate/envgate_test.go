package envgate_test

import (
	"context"
	"encoding/base64"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"

	"github.com/wandering-compiler/sdk/go/lib/envgate"
	"github.com/wandering-compiler/sdk/go/lib/ratelimit"
)

// echo answers 200 with what the application saw of the credentials.
var echo = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("X-Saw-Authorization", r.Header.Get("Authorization"))
	w.Header().Set("X-Saw-Gate-Header", r.Header.Get(envgate.Header))
	w.WriteHeader(http.StatusOK)
})

func basic(user, pass string) string {
	return base64.StdEncoding.EncodeToString([]byte(user + ":" + pass))
}

func serve(h http.Handler, method, target string, hdr map[string]string, cookies ...*http.Cookie) *httptest.ResponseRecorder {
	r := httptest.NewRequest(method, target, nil)
	for k, v := range hdr {
		r.Header.Set(k, v)
	}
	for _, c := range cookies {
		r.AddCookie(c)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, r)
	return rec
}

func TestOff_WithoutAPassword(t *testing.T) {
	h := envgate.Config{User: "ops"}.Wrap(echo)
	if rec := serve(h, "GET", "/api/v1/x", nil); rec.Code != 200 {
		t.Fatalf("an environment without a password is open: %d", rec.Code)
	}
}

func TestBrowserSignsInOnceThenTheCookieCarries(t *testing.T) {
	h := envgate.Config{Password: "s3cret", Realm: "orange"}.Wrap(echo)

	rec := serve(h, "GET", "/", nil)
	if rec.Code != 401 || rec.Header().Get("WWW-Authenticate") != `Basic realm="orange", charset="UTF-8"` {
		t.Fatalf("no credentials: %d %q", rec.Code, rec.Header().Get("WWW-Authenticate"))
	}
	if rec := serve(h, "GET", "/", map[string]string{"Authorization": "Basic " + basic("w17", "nope")}); rec.Code != 401 {
		t.Fatalf("a wrong password passes: %d", rec.Code)
	}

	rec = serve(h, "GET", "/", map[string]string{"Authorization": "Basic " + basic("w17", "s3cret")})
	if rec.Code != 200 {
		t.Fatalf("the default user with the password: %d", rec.Code)
	}
	if got := rec.Header().Get("X-Saw-Authorization"); got != "" {
		t.Errorf("the gate's Authorization reached the application: %q", got)
	}
	var ck *http.Cookie
	for _, c := range rec.Result().Cookies() {
		if c.Name == envgate.CookieName {
			ck = c
		}
	}
	if ck == nil || !ck.HttpOnly || !ck.Secure || ck.SameSite != http.SameSiteLaxMode {
		t.Fatalf("cookie: %+v", ck)
	}

	// The app's API call: its own bearer token, the gate's cookie.
	rec = serve(h, "POST", "/api/v1/orders", map[string]string{"Authorization": "Bearer tok"}, &http.Cookie{Name: envgate.CookieName, Value: ck.Value})
	if rec.Code != 200 || rec.Header().Get("X-Saw-Authorization") != "Bearer tok" {
		t.Fatalf("bearer + cookie: %d %q", rec.Code, rec.Header().Get("X-Saw-Authorization"))
	}

	// A new password voids every cookie.
	h2 := envgate.Config{Password: "rotated"}.Wrap(echo)
	if rec := serve(h2, "GET", "/", nil, &http.Cookie{Name: envgate.CookieName, Value: ck.Value}); rec.Code != 401 {
		t.Fatalf("the old cookie passes a new password: %d", rec.Code)
	}
}

func TestAnotherBasicIsTheApplications(t *testing.T) {
	h := envgate.Config{Password: "s3cret"}.Wrap(echo)
	cookie := serve(h, "GET", "/", map[string]string{"Authorization": "Basic " + basic("w17", "s3cret")}).Result().Cookies()[0]
	// Past the gate by its cookie, an account's own Basic credentials go through untouched.
	app := "Basic " + basic("alice", "pw")
	rec := serve(h, "GET", "/api/v1/me", map[string]string{"Authorization": app}, cookie)
	if rec.Code != 200 || rec.Header().Get("X-Saw-Authorization") != app {
		t.Fatalf("%d %q", rec.Code, rec.Header().Get("X-Saw-Authorization"))
	}
}

func TestAProgramUsesTheHeader(t *testing.T) {
	h := envgate.Config{User: "ops", Password: "s3cret"}.Wrap(echo)
	for _, v := range []string{basic("ops", "s3cret"), "Basic " + basic("ops", "s3cret")} {
		rec := serve(h, "GET", "/mcp", map[string]string{envgate.Header: v, "Authorization": "Bearer tok"})
		if rec.Code != 200 || rec.Header().Get("X-Saw-Gate-Header") != "" || rec.Header().Get("X-Saw-Authorization") != "Bearer tok" {
			t.Fatalf("%q: %d", v, rec.Code)
		}
		if len(rec.Result().Cookies()) != 0 {
			t.Errorf("a program gets no cookie")
		}
	}
	if rec := serve(h, "GET", "/mcp", map[string]string{envgate.Header: basic("w17", "s3cret")}); rec.Code != 401 {
		t.Fatalf("the wrong user passes: %d", rec.Code)
	}
}

func TestOpenPaths(t *testing.T) {
	h := envgate.Config{Password: "s3cret", Open: []string{"/api/v1/webhooks/stripe", "/hooks/"}}.Wrap(echo)
	for target, want := range map[string]int{
		"/healthz":                                200,
		"/.well-known/acme-challenge/tok":         200,
		"/api/v1/webhooks/stripe":                 200,
		"/api/v1/webhooks/stripe/events":          200,
		"/api/v1/webhooks/stripexyz":              401,
		"/hooks/a":                                200,
		"/hooks":                                  401,
		"/healthzx":                               401,
		"/healthz/../api/v1/orders":               401,
		"/hooks/%2e%2e%2fapi":                     401,
		"/api/v1/webhooks/stripe/../../me":        401,
		"/api/v1/orders":                          401,
		"/.well-known/oauth-authorization-server": 401,
	} {
		if rec := serve(h, "GET", target, nil); rec.Code != want {
			t.Errorf("%s: %d, want %d", target, rec.Code, want)
		}
	}
	pre := serve(h, "OPTIONS", "/api/v1/orders", map[string]string{"Origin": "https://app.example", "Access-Control-Request-Method": "POST"})
	if pre.Code != 200 {
		t.Errorf("a CORS preflight is refused: %d", pre.Code)
	}
	if rec := serve(h, "OPTIONS", "/api/v1/orders", nil); rec.Code != 401 {
		t.Errorf("a bare OPTIONS passes: %d", rec.Code)
	}
}

func TestFromEnv(t *testing.T) {
	t.Setenv(envgate.EnvPassword, "pw")
	t.Setenv(envgate.EnvUser, "ops")
	t.Setenv(envgate.EnvOpen, " /a/ , /b ,,")
	c := envgate.FromEnv()
	if !c.On() || c.User != "ops" || strings.Join(c.Open, "|") != "/a/|/b" {
		t.Fatalf("%+v", c)
	}
	t.Setenv(envgate.EnvPassword, "")
	if envgate.FromEnv().On() {
		t.Fatal("on without a password")
	}
}

// A browser repeats the gate's Basic credentials on every request once it
// signed in, beside the cookie; a program may send the header on an open path.
// Neither ever reaches the application.
func TestTheGatesCredentialNeverReachesTheApplication(t *testing.T) {
	h := envgate.Config{Password: "s3cret", Open: []string{"/hooks/"}}.Wrap(echo)
	gate := "Basic " + basic("w17", "s3cret")
	cookie := serve(h, "GET", "/", map[string]string{"Authorization": gate}).Result().Cookies()[0]
	for name, tc := range map[string]struct {
		target  string
		hdr     map[string]string
		cookies []*http.Cookie
		authz   string
	}{
		"cookie + the gate's Basic":       {"/app", map[string]string{"Authorization": gate}, []*http.Cookie{cookie}, ""},
		"cookie + the header":             {"/app", map[string]string{envgate.Header: basic("w17", "s3cret")}, []*http.Cookie{cookie}, ""},
		"cookie + a wrong header":         {"/app", map[string]string{envgate.Header: "junk"}, []*http.Cookie{cookie}, ""},
		"header + the gate's Basic":       {"/app", map[string]string{envgate.Header: basic("w17", "s3cret"), "Authorization": gate}, nil, ""},
		"open path + the header":          {"/hooks/x", map[string]string{envgate.Header: basic("w17", "s3cret"), "Authorization": "Bearer tok"}, nil, "Bearer tok"},
		"open path + the gate's Basic":    {"/hooks/x", map[string]string{"Authorization": gate}, nil, ""},
		"open path + an account's Basic":  {"/hooks/x", map[string]string{"Authorization": "Basic " + basic("alice", "pw")}, nil, "Basic " + basic("alice", "pw")},
		"lower-case scheme of the gate's": {"/app", map[string]string{"Authorization": "basic " + basic("w17", "s3cret")}, nil, ""},
	} {
		rec := serve(h, "GET", tc.target, tc.hdr, tc.cookies...)
		if rec.Code != 200 {
			t.Errorf("%s: %d", name, rec.Code)
			continue
		}
		if got := rec.Header().Get("X-Saw-Gate-Header"); got != "" {
			t.Errorf("%s: the application saw %s %q", name, envgate.Header, got)
		}
		if got := rec.Header().Get("X-Saw-Authorization"); got != tc.authz {
			t.Errorf("%s: the application saw Authorization %q, want %q", name, got, tc.authz)
		}
	}
}

func limited(burst int) *ratelimit.Limiter {
	// A rate that refills nothing within a test.
	return ratelimit.New(ratelimit.Config{PerMinute: 0.0001, Burst: burst})
}

// Wrong credentials spend the caller's tokens; right ones give theirs back; a
// request without credentials, or with a stale cookie, spends nothing. Out of
// tokens, even the right password is answered 429 — its answer would tell a
// guesser it was right.
func TestFailedAttemptsAreLimitedPerAddress(t *testing.T) {
	h := envgate.Config{Password: "s3cret", Limit: limited(3)}.Wrap(echo)
	right := map[string]string{"Authorization": "Basic " + basic("w17", "s3cret")}
	for i := 0; i < 10; i++ {
		if rec := serve(h, "GET", "/", right); rec.Code != 200 {
			t.Fatalf("right attempt %d: %d", i, rec.Code)
		}
		if rec := serve(h, "GET", "/", nil); rec.Code != 401 {
			t.Fatalf("no credentials %d: %d", i, rec.Code)
		}
		if rec := serve(h, "GET", "/", nil, &http.Cookie{Name: envgate.CookieName, Value: "stale"}); rec.Code != 401 {
			t.Fatalf("stale cookie %d: %d", i, rec.Code)
		}
	}
	for i, hdr := range []map[string]string{
		{"Authorization": "Basic " + basic("w17", "a")},
		{envgate.Header: basic("w17", "b")},
		{"Authorization": "Basic !!!"},
	} {
		if rec := serve(h, "GET", "/", hdr); rec.Code != 401 {
			t.Fatalf("wrong attempt %d: %d", i, rec.Code)
		}
	}
	rec := serve(h, "GET", "/", right)
	if rec.Code != 429 || rec.Header().Get("Retry-After") == "" || rec.Header().Get("WWW-Authenticate") != "" {
		t.Fatalf("out of tokens: %d %v", rec.Code, rec.Header())
	}
	// Another address has its own bucket.
	r := httptest.NewRequest("GET", "/", nil)
	r.RemoteAddr = "198.51.100.7:4000"
	r.Header.Set("Authorization", right["Authorization"])
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, r)
	if rec.Code != 200 {
		t.Fatalf("another address: %d", rec.Code)
	}
	// The open paths and the cookie are not limited.
	if rec := serve(h, "GET", "/healthz", nil); rec.Code != 200 {
		t.Fatalf("healthz: %d", rec.Code)
	}
}

// The comparison hashes both sides first: a password of another length, a
// prefix of the right one, or the right one with the wrong user never passes.
func TestComparisonIsExact(t *testing.T) {
	h := envgate.Config{User: "ops", Password: "s3cret"}.Wrap(echo)
	for _, cred := range []string{
		basic("ops", "s3cre"), basic("ops", "s3cret "), basic("ops", "s3cretx"), basic("op", "s3cret"),
		basic("w17", "s3cret"), basic("", ""), base64.StdEncoding.EncodeToString([]byte("ops")),
		basic("ops", "s3cret:"), basic("ops:s3cret", ""),
	} {
		if rec := serve(h, "GET", "/", map[string]string{"Authorization": "Basic " + cred}); rec.Code != 401 {
			t.Errorf("%q passes", cred)
		}
	}
}

func TestFromEnvScope(t *testing.T) {
	t.Setenv("APP_PUBLIC_RATELIMIT_TRUSTED_PROXIES", "none")
	if envgate.FromEnvScope("APP", "PUBLIC").Limit != nil {
		t.Fatal("a limiter without a password")
	}
	t.Setenv(envgate.EnvPassword, "pw")
	if envgate.FromEnvScope("APP", "PUBLIC").Limit == nil {
		t.Fatal("the gate is not limited at the scope's defaults")
	}
	// The gate's own rate, switched off consciously, while the scope stays on.
	t.Setenv("APP_PUBLIC_RATELIMIT_BASIC_AUTH_PER_MINUTE", "0")
	if envgate.FromEnvScope("APP", "PUBLIC").Limit != nil {
		t.Fatal("BASIC_AUTH_PER_MINUTE=0 left a limiter")
	}
}

func grpcCtx(md metadata.MD) context.Context {
	ctx := peer.NewContext(context.Background(), &peer.Peer{Addr: &net.TCPAddr{IP: net.ParseIP("192.0.2.9"), Port: 5000}})
	if md != nil {
		ctx = metadata.NewIncomingContext(ctx, md)
	}
	return ctx
}

func TestGRPC(t *testing.T) {
	g := envgate.Config{User: "ops", Password: "s3cret", Open: []string{"/pkg.Hooks/"}, Limit: limited(2)}
	unary := g.UnaryServerInterceptor()
	var saw metadata.MD
	handler := func(ctx context.Context, _ any) (any, error) {
		saw, _ = metadata.FromIncomingContext(ctx)
		return "ok", nil
	}
	call := func(method string, md metadata.MD) codes.Code {
		saw = nil
		_, err := unary(grpcCtx(md), nil, &grpc.UnaryServerInfo{FullMethod: method}, handler)
		return status.Code(err)
	}
	good := basic("ops", "s3cret")
	if c := call("/pkg.Svc/Get", nil); c != codes.Unauthenticated {
		t.Fatalf("no metadata: %v", c)
	}
	// authorization is the surface's credential, never the gate's.
	if c := call("/pkg.Svc/Get", metadata.Pairs("authorization", "Basic "+good)); c != codes.Unauthenticated {
		t.Fatalf("authorization basic: %v", c)
	}
	for _, v := range []string{good, "Basic " + good} {
		if c := call("/pkg.Svc/Get", metadata.Pairs(envgate.GRPCMetadata, v, "authorization", "Bearer tok")); c != codes.OK {
			t.Fatalf("%q: %v", v, c)
		}
		if len(saw.Get(envgate.GRPCMetadata)) != 0 || saw.Get("authorization")[0] != "Bearer tok" {
			t.Fatalf("the handler saw %v", saw)
		}
	}
	if c := call("/grpc.health.v1.Health/Check", nil); c != codes.OK {
		t.Fatalf("health: %v", c)
	}
	if c := call("/pkg.Hooks/Push", metadata.Pairs(envgate.GRPCMetadata, good)); c != codes.OK || len(saw.Get(envgate.GRPCMetadata)) != 0 {
		t.Fatalf("open service: %v %v", c, saw)
	}
	if c := call("/pkg.Svc/Get", metadata.Pairs(envgate.GRPCMetadata, good, envgate.GRPCMetadata, good)); c != codes.Unauthenticated {
		t.Fatalf("repeated: %v", c)
	}
	if c := call("/pkg.Svc/Get", metadata.Pairs(envgate.GRPCMetadata, basic("ops", "x"))); c != codes.Unauthenticated {
		t.Fatalf("wrong: %v", c)
	}
	if c := call("/pkg.Svc/Get", metadata.Pairs(envgate.GRPCMetadata, good)); c != codes.ResourceExhausted {
		t.Fatalf("out of tokens: %v", c)
	}

	stream := g.StreamServerInterceptor()
	err := stream(nil, fakeStream{ctx: grpcCtx(metadata.Pairs(envgate.GRPCMetadata, good))}, &grpc.StreamServerInfo{FullMethod: "/pkg.Svc/Watch"},
		func(_ any, ss grpc.ServerStream) error {
			md, _ := metadata.FromIncomingContext(ss.Context())
			if len(md.Get(envgate.GRPCMetadata)) != 0 {
				t.Errorf("the stream saw %v", md)
			}
			return nil
		})
	// The address is out of tokens: even a right stream is refused.
	if status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("stream, out of tokens: %v", err)
	}
	g.Limit = nil
	stream = g.StreamServerInterceptor()
	ran := false
	err = stream(nil, fakeStream{ctx: grpcCtx(metadata.Pairs(envgate.GRPCMetadata, good))}, &grpc.StreamServerInfo{FullMethod: "/pkg.Svc/Watch"},
		func(_ any, ss grpc.ServerStream) error {
			ran = true
			md, _ := metadata.FromIncomingContext(ss.Context())
			if len(md.Get(envgate.GRPCMetadata)) != 0 {
				t.Errorf("the stream saw %v", md)
			}
			return nil
		})
	if err != nil || !ran {
		t.Fatalf("stream: %v %v", err, ran)
	}
	if err := stream(nil, fakeStream{ctx: grpcCtx(nil)}, &grpc.StreamServerInfo{FullMethod: "/pkg.Svc/Watch"}, func(any, grpc.ServerStream) error { return nil }); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("stream without metadata: %v", err)
	}

	// Off: both pass everything.
	off := envgate.Config{}
	if _, err := off.UnaryServerInterceptor()(grpcCtx(nil), nil, &grpc.UnaryServerInfo{FullMethod: "/pkg.Svc/Get"}, handler); err != nil {
		t.Fatal(err)
	}
}

type fakeStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (f fakeStream) Context() context.Context { return f.ctx }
