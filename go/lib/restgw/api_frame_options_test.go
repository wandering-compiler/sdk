package restgw_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/wandering-compiler/sdk/go/lib/restgw"
	"github.com/wandering-compiler/sdk/go/lib/secheaders"
)

// A JSON or protobuf API body — an answer, an error envelope, a refusal, the
// router's 404 — goes out without X-Frame-Options (secheaders.ForAPIBody) and
// still with `frame-ancestors 'none'` and the other security headers; HTML, a
// redirect and a plain-text body keep X-Frame-Options.
func TestAPIBody_HasNoFrameOptions_HTMLKeepsThem(t *testing.T) {
	asProto := func(r *http.Request) *http.Request {
		r.Header.Set("Accept", restgw.MIMEProtobuf)
		return r
	}
	cases := []struct {
		name    string
		req     *http.Request
		handler http.HandlerFunc
		xfo     bool
	}{
		{"JSON answer", httptest.NewRequest(http.MethodGet, "/v1/notes/1", nil), func(w http.ResponseWriter, r *http.Request) {
			restgw.WriteResponse(w, http.StatusOK, wrapperspb.String("ok"), r)
		}, false},
		{"protobuf answer", asProto(httptest.NewRequest(http.MethodGet, "/v1/notes/1", nil)), func(w http.ResponseWriter, r *http.Request) {
			restgw.WriteResponse(w, http.StatusOK, wrapperspb.String("ok"), r)
		}, false},
		{"answer without negotiation", httptest.NewRequest(http.MethodGet, "/v1/notes/1", nil), func(w http.ResponseWriter, _ *http.Request) {
			restgw.WriteResponse(w, http.StatusOK, wrapperspb.String("ok"))
		}, false},
		{"error envelope", httptest.NewRequest(http.MethodPost, "/v1/notes", nil), func(w http.ResponseWriter, _ *http.Request) {
			restgw.WriteError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "bad")
		}, false},
		{"refusal", httptest.NewRequest(http.MethodGet, "/v1/notes", nil), func(w http.ResponseWriter, r *http.Request) {
			restgw.WriteRefusal(r.Context(), w, codes.Unauthenticated, "no credential")
		}, false},
		{"router 404", httptest.NewRequest(http.MethodGet, "/nowhere", nil), restgw.NotFound(), false},
		{"HTML page", httptest.NewRequest(http.MethodGet, "/", nil), func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			_, _ = w.Write([]byte("<!doctype html><title>x</title>"))
		}, true},
		{"redirect", httptest.NewRequest(http.MethodGet, "/login", nil), func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, "/signed-in", http.StatusFound)
		}, true},
		{"plain text", httptest.NewRequest(http.MethodGet, "/healthz", nil), func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte("ok"))
		}, true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			secheaders.Middleware(c.handler).ServeHTTP(rec, c.req.WithContext(context.Background()))
			h := rec.Result().Header
			if got := h.Get("X-Frame-Options"); c.xfo && got != "DENY" {
				t.Errorf("X-Frame-Options = %q, want DENY", got)
			} else if !c.xfo && got != "" {
				t.Errorf("X-Frame-Options = %q on an API body (%s), want none", got, h.Get("Content-Type"))
			}
			for name, want := range secheaders.Defaults {
				if name == "X-Frame-Options" {
					continue
				}
				if got := h.Get(name); got != want {
					t.Errorf("%s = %q, want %q", name, got, want)
				}
			}
		})
	}
}

// The header the API path writes stays at eight fields with DPoP-Nonce:
// net/http copies the handler's header map when the status is written, and a
// map of eight entries or fewer copies in fewer allocations.
func TestAPIBody_HeaderStaysAtEightFields(t *testing.T) {
	rec := httptest.NewRecorder()
	h := secheaders.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Request-Id", "req-1")
		w.Header().Set("DPoP-Nonce", "n-1")
		restgw.WriteResponse(w, http.StatusOK, wrapperspb.String("ok"), r)
	}))
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/notes/1", nil))
	if n := len(rec.Result().Header); n != 8 {
		t.Errorf("%d header fields (%v), want 8", n, rec.Result().Header)
	}
}
