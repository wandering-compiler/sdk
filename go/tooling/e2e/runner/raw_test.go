package runner

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/coder/websocket"
	"net"
	"time"
)

// The raw caller sends the verb, the path and the Host exactly as given.
func TestRawCallerSendsVerbatim(t *testing.T) {
	var got *http.Request
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r
		w.Header().Set("X-Seen", "1")
		w.WriteHeader(http.StatusMethodNotAllowed)
		_, _ = io.WriteString(w, "nope")
	}))
	defer srv.Close()
	c := NewRawCaller(srv.URL, srv.Client())
	resp, err := c.Do(context.Background(), RawRequest{Method: "PROPFIND", Path: "/api//v1/notes/%2e%2e/x;y?limit=-1", Host: "evil.example", Token: "tok",
		Header: http.Header{"X-Http-Method-Override": {"DELETE"}}})
	if err != nil {
		t.Fatal(err)
	}
	if resp.Status != http.StatusMethodNotAllowed || string(resp.Body) != "nope" || resp.Header.Get("X-Seen") != "1" {
		t.Fatalf("response %+v", resp)
	}
	if got.Method != "PROPFIND" || got.RequestURI != "/api//v1/notes/%2e%2e/x;y?limit=-1" || got.Host != "evil.example" {
		t.Fatalf("request: %s %s host %s", got.Method, got.RequestURI, got.Host)
	}
	if got.Header.Get("Authorization") != "Bearer tok" || got.Header.Get("X-HTTP-Method-Override") != "DELETE" {
		t.Fatalf("headers: %v", got.Header)
	}
}

// A raw caller never follows a redirect: the probe reads it.
func TestRawCallerKeepsRedirect(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "https://elsewhere.example/", http.StatusFound)
	}))
	defer srv.Close()
	resp, err := NewRawCaller(srv.URL, nil).Do(context.Background(), RawRequest{Path: "/"})
	if err != nil || resp.Status != http.StatusFound || resp.Header.Get("Location") != "https://elsewhere.example/" {
		t.Fatalf("got %+v, %v", resp, err)
	}
}

// Upload sends every part as given — filename and declared type included —
// on the route the endpoint names.
func TestUploadSendsPartsVerbatim(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, params, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
		if err != nil || r.URL.Path != "/api/files/7" {
			http.Error(w, "bad", 400)
			return
		}
		mr := multipart.NewReader(r.Body, params["boundary"])
		p, err := mr.NextPart()
		if err != nil {
			http.Error(w, err.Error(), 400)
			return
		}
		data, _ := io.ReadAll(p)
		w.Header().Set("Content-Type", "application/json")
		// The raw header: Part.FileName() would apply filepath.Base.
		_, dp, _ := mime.ParseMediaType(p.Header.Get("Content-Disposition"))
		_, _ = io.WriteString(w, `{"name":`+jsonQuote(dp["filename"])+`,"type":`+jsonQuote(p.Header.Get("Content-Type"))+`,"size":`+itoa(len(data))+`}`)
	}))
	defer srv.Close()
	c := NewRESTCaller(srv.URL, srv.Client())
	ep := Endpoint{Ref: "m.S.Up", Transport: "rest", HTTPMethod: "POST", PathTemplate: "/api/files/{id}", PathParams: []string{"id"}}
	out, err := c.Upload(context.Background(), ep, map[string]any{"id": "7"}, "", nil,
		[]MultipartPart{{Field: "file", Filename: "../../etc/passwd", ContentType: "image/png", Data: []byte("<svg/>")}})
	if err != nil {
		t.Fatal(err)
	}
	if out["name"] != "../../etc/passwd" || out["type"] != "image/png" || out["size"] != float64(6) {
		t.Fatalf("server saw %v", out)
	}
}

func jsonQuote(s string) string { return `"` + strings.ReplaceAll(s, `"`, `\"`) + `"` }
func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var b []byte
	for n > 0 {
		b = append([]byte{byte('0' + n%10)}, b...)
		n /= 10
	}
	return string(b)
}

// ProbeTLS reports a refused version as no handshake, an accepted one with
// its version, and a chain it cannot verify as VerifyError — never trusted.
func TestProbeTLS(t *testing.T) {
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	srv.TLS = &tls.Config{MinVersion: tls.VersionTLS12}
	srv.StartTLS()
	defer srv.Close()
	addr := strings.TrimPrefix(srv.URL, "https://")
	old, err := ProbeTLS(context.Background(), TLSProbe{Addr: addr, MinVersion: tls.VersionTLS10, MaxVersion: tls.VersionTLS11})
	if err != nil || old.Handshake {
		t.Fatalf("TLS 1.0/1.1 offered to a 1.2+ server: %+v, %v", old, err)
	}
	cur, err := ProbeTLS(context.Background(), TLSProbe{Addr: addr, ServerName: "example.com", MinVersion: tls.VersionTLS12})
	if err != nil || !cur.Handshake || cur.Version < tls.VersionTLS12 {
		t.Fatalf("TLS 1.2+: %+v, %v", cur, err)
	}
	if cur.VerifyError == nil {
		t.Fatal("a self-signed test certificate verified against the system roots")
	}
	pool := x509.NewCertPool()
	pool.AddCert(srv.Certificate())
	ok, err := ProbeTLS(context.Background(), TLSProbe{Addr: addr, ServerName: "example.com", RootCAs: pool})
	if err != nil || ok.VerifyError != nil {
		t.Fatalf("trusted root: %+v, %v", ok, err)
	}
}

// The WebSocket caller speaks the gateway's JSON subprotocol: data frames
// in, data frames out, a refused handshake and an error frame each a
// *CallError, and the credential on the handshake.
func TestWSCallerExchange(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer good" {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = io.WriteString(w, `{"error":{"code":"UNAUTHENTICATED","message":"no"}}`)
			return
		}
		conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{"w17.json"}})
		if err != nil {
			return
		}
		defer func() { _ = conn.CloseNow() }()
		ctx := r.Context()
		for {
			_, data, err := conn.Read(ctx)
			if err != nil {
				return
			}
			if string(data) == WSHalfClose {
				_ = conn.Write(ctx, websocket.MessageText, []byte(`{"w17":"e","error":{"code":"INVALID_ARGUMENT","message":"done"}}`))
				_ = conn.Close(websocket.StatusPolicyViolation, "done")
				return
			}
			_ = conn.Write(ctx, websocket.MessageText, []byte(`{"w17":"d","data":{"echo":true}}`))
		}
	}))
	defer srv.Close()
	c := NewWSCaller(srv.URL, srv.Client())
	if _, err := c.Exchange(context.Background(), "/ws", "bad", "", nil, WSExchange{}); !isStatus(err, http.StatusUnauthorized, "UNAUTHENTICATED") {
		t.Fatalf("refused handshake: %v", err)
	}
	res, err := c.Exchange(context.Background(), "/ws", "good", "", nil, WSExchange{Send: []map[string]any{{"a": 1}}, MaxFrames: 1})
	if err != nil || len(res.Frames) != 1 || res.Frames[0]["echo"] != true || res.Subprotocol != "w17.json" || res.Status != http.StatusSwitchingProtocols {
		t.Fatalf("exchange: %+v, %v", res, err)
	}
	_, err = c.Exchange(context.Background(), "/ws", "good", "", nil, WSExchange{HalfClose: true})
	var ce *CallError
	if !errors.As(err, &ce) || ce.Code != "INVALID_ARGUMENT" {
		t.Fatalf("error frame: %v", err)
	}
}

func isStatus(err error, status int, code string) bool {
	var ce *CallError
	return errors.As(err, &ce) && ce.Status == status && ce.Code == code
}

// A path starting with `//` reaches the server as written, on the host the
// request names — not as the host and path of another URL.
func TestRawCallerSendsADoubleSlashPath(t *testing.T) {
	type seen struct{ host, path, query string }
	got := make(chan seen, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		got <- seen{r.Host, r.URL.EscapedPath(), r.URL.RawQuery}
	}))
	defer srv.Close()
	own := strings.TrimPrefix(srv.URL, "http://")
	for _, c := range []struct {
		host string
		want seen
	}{{"", seen{own, "//api/v1/%2e%2e/x", "a=1"}}, {"evil.example", seen{"evil.example", "//api/v1/%2e%2e/x", "a=1"}}} {
		if _, err := NewRawCaller(srv.URL, nil).Do(context.Background(), RawRequest{Path: "//api/v1/%2e%2e/x?a=1", Host: c.host}); err != nil {
			t.Fatal(err)
		}
		if s := <-got; s != c.want {
			t.Errorf("host %q: the server saw %+v, want %+v", c.host, s, c.want)
		}
	}
}

// A server that accepts the connection and says nothing refused no version.
func TestProbeTLS_ASilentServerIsAnError(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	// The accepted connections are held open until the test ends: one dropped
	// is closed by its finalizer once the GC runs, and the probe then sees a
	// refused handshake (no error, by design) instead of a silent server —
	// the test failed so under -race in CI.
	held := make(chan net.Conn, 16)
	defer func() {
		_ = ln.Close()
		for {
			select {
			case c := <-held:
				_ = c.Close()
			default:
				return
			}
		}
	}()
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			held <- c
		}
	}()
	if res, err := ProbeTLS(context.Background(), TLSProbe{Addr: ln.Addr().String(), Timeout: 200 * time.Millisecond}); err == nil {
		t.Fatalf("a stalled handshake reported %+v without an error", res)
	}
}
