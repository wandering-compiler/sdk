package envgate_test

import (
	"encoding/base64"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/wandering-compiler/sdk/go/lib/envgate"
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
