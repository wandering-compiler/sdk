package runner

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
)

// A browser_redirect step asserts the redirect, never follows it: the
// target here is a host that does not resolve, and following it would fail
// the step on DNS rather than compare the target the handler returned.
func TestRESTCaller_BrowserRedirect_ReadsLocationWithoutFollowing(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/go/ext":
			http.Redirect(w, r, "https://partner.invalid/?utm=1", http.StatusFound)
		case "/go/login":
			http.Redirect(w, r, "/app#session=tok%2Fen", http.StatusFound)
		case "/go/plain":
			w.WriteHeader(http.StatusOK)
		}
	}))
	defer srv.Close()
	c := &RESTCaller{BaseURL: srv.URL, Client: srv.Client()}

	ep := Endpoint{Ref: "a.S.Go", Transport: "rest", HTTPMethod: "GET", PathTemplate: "/go/ext",
		BrowserRedirect: &BrowserRedirect{TargetField: "target"}}
	got, err := c.Call(context.Background(), ep, map[string]any{}, "", nil, "", nil)
	if err != nil {
		t.Fatalf("external: %v", err)
	}
	if got["target"] != "https://partner.invalid/?utm=1" {
		t.Errorf("external target = %v", got["target"])
	}

	ep.PathTemplate = "/go/login"
	ep.BrowserRedirect = &BrowserRedirect{TargetField: "redirect_after", TokenField: "token", TokenParam: "session"}
	got, err = c.Call(context.Background(), ep, map[string]any{}, "", nil, "", nil)
	if err != nil {
		t.Fatalf("with token: %v", err)
	}
	if got["redirect_after"] != "/app" || got["token"] != "tok/en" {
		t.Errorf("with token: target %v token %v, want /app and tok/en", got["redirect_after"], got["token"])
	}

	ep.PathTemplate = "/go/plain"
	if _, err := c.Call(context.Background(), ep, map[string]any{}, "", nil, "", nil); err == nil {
		t.Error("a 200 from a browser_redirect endpoint passed; want an error")
	}
}
