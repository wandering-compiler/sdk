package mail

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func check(t *testing.T, dsn string, opts ...Option) ([]string, error) {
	t.Helper()
	d, err := ParseDSN(dsn)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return Check(ctx, d, opts...)
}

func failure(t *testing.T, err error) *CheckError {
	t.Helper()
	var f *CheckError
	if !errors.As(err, &f) {
		t.Fatalf("not a check failure: %v", err)
	}
	return f
}

func TestCheckSMTPLogsInWithoutSending(t *testing.T) {
	s := newSMTP(t, true)
	notes, err := check(t, "smtps://u:p@"+s.addr+"?from=a@example.com", WithTLSConfig(clientTLS(s)))
	if err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(notes, "\n"); !strings.Contains(got, "implicit TLS") || !strings.Contains(got, "accepted the login") {
		t.Fatalf("notes %q", notes)
	}
	if s.from != "" || s.data != nil {
		t.Fatal("the check began a message")
	}
}

func TestCheckSMTPRefusedLogin(t *testing.T) {
	s := newSMTP(t, true, map[string]string{"AUTH": "535 5.7.8 bad credentials"})
	_, err := check(t, "smtps://u:wrong@"+s.addr, WithTLSConfig(clientTLS(s)))
	f := failure(t, err)
	if f.Unavailable || !strings.Contains(f.Msg, "refused the login (535)") || strings.Contains(f.Msg, "wrong") {
		t.Fatalf("%+v", f)
	}
	// A temporary refusal tells nothing.
	s = newSMTP(t, true, map[string]string{"AUTH": "454 4.7.0 try later"})
	_, err = check(t, "smtps://u:p@"+s.addr, WithTLSConfig(clientTLS(s)))
	if f := failure(t, err); !f.Unavailable {
		t.Fatalf("%+v", f)
	}
}

func TestCheckSMTPCertificate(t *testing.T) {
	s := newSMTP(t, true)
	_, err := check(t, "smtps://u:p@"+s.addr)
	if f := failure(t, err); f.Unavailable || !strings.Contains(f.Msg, "TLS with") {
		t.Fatalf("%+v", f)
	}
}

func TestCheckSMTPWithoutSTARTTLS(t *testing.T) {
	s := newSMTP(t, false)
	_, err := check(t, "smtp://u:p@"+s.addr)
	if f := failure(t, err); f.Unavailable || !strings.Contains(f.Msg, "does not offer STARTTLS") {
		t.Fatalf("%+v", f)
	}
	// A local catcher without TLS or a login passes, and says it presented none.
	notes, err := check(t, "smtp://"+s.addr+"?tls=none")
	if err != nil || !strings.Contains(strings.Join(notes, "\n"), "no login") {
		t.Fatalf("%v %q", err, notes)
	}
}

func TestCheckSMTPUnreachable(t *testing.T) {
	// A port nothing listens on any more.
	srv := httptest.NewServer(http.NotFoundHandler())
	addr := strings.TrimPrefix(srv.URL, "http://")
	srv.Close()
	_, err := check(t, "smtp://"+addr+"?tls=none")
	if f := failure(t, err); !f.Unavailable {
		t.Fatalf("%+v", f)
	}
}

func TestCheckAPIAccount(t *testing.T) {
	for _, tc := range []struct {
		dsn, path, header, value string
	}{
		{"brevo://k1@", "/v3/account", "api-key", "k1"},
		{"postmark://k1@", "/server", "X-Postmark-Server-Token", "k1"},
		{"sendgrid://k1@", "/v3/scopes", "Authorization", "Bearer k1"},
		{"resend://k1@", "/domains", "Authorization", "Bearer k1"},
		{"mailgun://k1@mg.example.com", "/v3/domains/mg.example.com", "Authorization", "Basic YXBpOmsx"},
	} {
		srv, calls := api(t, 200)
		notes, err := check(t, tc.dsn+"?endpoint="+srv.URL)
		if err != nil {
			t.Fatalf("%s: %v", tc.dsn, err)
		}
		c := (*calls)[0]
		if c.path != tc.path || c.header.Get(tc.header) != tc.value || !strings.Contains(notes[0], "accepted the key") {
			t.Fatalf("%s: %s %v %q", tc.dsn, c.path, c.header, notes)
		}
	}
	srv, _ := api(t, 401)
	_, err := check(t, "brevo://k1@?endpoint="+srv.URL)
	if f := failure(t, err); f.Unavailable || !strings.Contains(f.Msg, "HTTP 401 — the provider refused the key") {
		t.Fatalf("%+v", f)
	}
	srv, _ = api(t, 503)
	_, err = check(t, "brevo://k1@?endpoint="+srv.URL)
	if f := failure(t, err); !f.Unavailable {
		t.Fatalf("%+v", f)
	}
}

func TestCheckRestrictedKeys(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(`{"statusCode":401,"name":"restricted_api_key","message":"This API key is restricted to only send emails"}`))
	}))
	defer srv.Close()
	notes, err := check(t, "resend://k1@?endpoint="+srv.URL)
	if err != nil || !strings.Contains(notes[0], "sending-only key") {
		t.Fatalf("%v %q", err, notes)
	}

	ses := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v2/email/account" || !strings.HasPrefix(r.Header.Get("Authorization"), "AWS4-HMAC-SHA256") {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		w.WriteHeader(http.StatusForbidden)
		_, _ = w.Write([]byte(`{"__type":"AccessDeniedException","message":"not authorized to perform: ses:GetAccount"}`))
	}))
	defer ses.Close()
	notes, err = check(t, "ses://AKIDEXAMPLE:secret@?region=eu-central-1&endpoint="+ses.URL)
	if err != nil || !strings.Contains(notes[0], "signature was accepted") {
		t.Fatalf("%v %q", err, notes)
	}
}
