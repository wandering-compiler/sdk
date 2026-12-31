package restgw_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/wandering-compiler/sdk/go/lib/restgw"
	"github.com/wandering-compiler/sdk/go/lib/sysevents"
	syseventspb "github.com/wandering-compiler/sdk/go/pb/w17/sysevents"
)

const (
	pathSecret  = "cap-path-5f1e9c"
	querySecret = "cap-query-8a27d4"
)

// capabilityRoutes is the generated shape of a capability link: the route
// names the token, the handler injects it (and the query one) into the
// reserved slot before anything else reads the request.
func capabilityRoutes(next http.HandlerFunc) http.Handler {
	r := newTestRouter()
	r.Get("/public/invoices/{token}", func(w http.ResponseWriter, r *http.Request) {
		r = restgw.WithURLCredential(r, restgw.URLCredentialFromPath(r, "token"))
		r = restgw.WithURLCredential(r, restgw.URLCredentialFromQuery(r, "t"))
		next(w, r)
	})
	return r
}

// The system event of a capability-link request — what the traces are
// exported from — names neither credential: not the path segment, not the
// query value.
func TestURLCredential_NeverReachesTheTrace(t *testing.T) {
	var got []*syseventspb.SystemEvent
	sink := &sysevents.MemorySink{}
	sink.Subscribe(func(b *syseventspb.SystemEvents) { got = append(got, b.GetEvents()...) })
	rec := sysevents.New(sysevents.Config{Service: "gw", Sink: sink})

	h := restgw.ObservabilityMiddleware(rec.HTTPMiddleware(sysevents.HTTPOptions{})(capabilityRoutes(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})), "gw", restgw.RequestIDConfig{})
	r := httptest.NewRequest(http.MethodGet, "/public/invoices/"+pathSecret+"?t="+querySecret, nil)
	h.ServeHTTP(httptest.NewRecorder(), r)
	if err := rec.Close(context.Background()); err != nil {
		t.Fatal(err)
	}

	if len(got) == 0 {
		t.Fatal("no event recorded")
	}
	for _, ev := range got {
		if seen := ev.String(); strings.Contains(seen, pathSecret) || strings.Contains(seen, querySecret) {
			t.Errorf("the event carries a URL credential: %s", seen)
		}
	}
}

// The next-page link of a capability link keeps its credential — the
// holder of the link is the holder of the next page — and adds nothing.
func TestURLCredential_NextPageLinkKeepsIt(t *testing.T) {
	r := httptest.NewRequest(http.MethodGet, "/public/invoices/"+pathSecret+"?t="+querySecret, nil)
	rec := httptest.NewRecorder()
	restgw.SetNextPageLink(rec, r, "c2")
	link := rec.Header().Get("Link")
	if !strings.Contains(link, "/public/invoices/"+pathSecret) || !strings.Contains(link, "t="+querySecret) {
		t.Errorf("Link = %q, want the capability path and query kept", link)
	}
}

// A browser redirect never copies the request's URL credential into the
// Location it sends.
func TestURLCredential_NeverReachesARedirect(t *testing.T) {
	r := httptest.NewRequest(http.MethodGet, "/public/invoices/"+pathSecret+"/pay?t="+querySecret, nil)
	for name, write := range map[string]func(http.ResponseWriter){
		"internal": func(w http.ResponseWriter) { restgw.WriteBrowserRedirect(w, r, "/done", "/", "", "") },
		"external": func(w http.ResponseWriter) {
			restgw.WriteBrowserRedirectExternal(w, r, "https://pay.example.com/return", "/")
		},
	} {
		rec := httptest.NewRecorder()
		write(rec)
		loc := rec.Header().Get("Location")
		if loc == "" {
			t.Errorf("%s: no redirect written (status %d)", name, rec.Code)
		}
		if strings.Contains(loc, pathSecret) || strings.Contains(loc, querySecret) {
			t.Errorf("%s: Location %q carries a URL credential", name, loc)
		}
	}
}

// A panic under a capability link is reported with the credential replaced
// in the request path: the report goes to the error tracker, which is not
// where a bearer secret belongs.
func TestURLCredential_NeverReachesAPanicReport(t *testing.T) {
	h := restgw.RecoverPanicMiddleware(restgw.ObservabilityMiddleware(capabilityRoutes(func(http.ResponseWriter, *http.Request) {
		panic("boom under a capability link")
	}), "gw", restgw.RequestIDConfig{}))
	rec := httptest.NewRecorder()
	out := captureLog(t, func() {
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/public/invoices/"+pathSecret+"?t="+querySecret, nil))
	})
	if rec.Code != http.StatusInternalServerError || !strings.Contains(out, "boom under a capability link") {
		t.Fatalf("status %d, report %q; want a reported panic", rec.Code, out)
	}
	if strings.Contains(out, pathSecret) || strings.Contains(out, querySecret) {
		t.Errorf("panic report carries a URL credential: %q", out)
	}
	if !strings.Contains(out, "/public/invoices/{credential}") {
		t.Errorf("panic report does not name the redacted path: %q", out)
	}
}
