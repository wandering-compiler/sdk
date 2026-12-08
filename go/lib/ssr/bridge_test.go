package ssr

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
)

// Break-proof: a render's API call carries no credential — none the render
// sends and none of the bot's — from the fixed in-process address, with the
// frontend's host.
func TestBridgeStripsCredentials(t *testing.T) {
	api := &testAPI{}
	f := newFixture(t, func(ctx context.Context, url string, host Host) (Result, error) {
		_, err := host.Fetch(ctx, HostRequest{Method: "GET", URL: "/api/v1/widgets", Header: map[string]string{
			"Accept": "application/json", "Accept-Language": "cs", "Content-Type": "application/json",
			"Authorization": "Bearer stolen", "authorization": "Bearer stolen2", "DPoP": "proof", "Cookie": "__Host-s=1",
			"W17-Client": "web", "X-Forwarded-For": "203.0.113.9", "X-Forwarded-Host": "evil.example", "X-Api-Key": "k",
		}})
		return Result{HTML: "ok"}, err
	}, func(_ *Config, d *Deps) { d.Gateway = api })
	w, _ := f.get("/x", googlebot, "Cookie", "bot=1", "Authorization", "Bearer bot", "X-Forwarded-For", "198.51.100.7")
	if w.Code != 200 {
		t.Fatalf("code %d", w.Code)
	}
	calls := api.calls()
	if len(calls) != 1 {
		t.Fatalf("%d calls", len(calls))
	}
	r := calls[0]
	for k := range r.Header {
		switch k {
		case "Accept", "Accept-Language", "Content-Type":
		default:
			t.Errorf("the API got header %s: %v", k, r.Header.Values(k))
		}
	}
	if r.RemoteAddr != BridgeAddr {
		t.Errorf("RemoteAddr %q, want %q", r.RemoteAddr, BridgeAddr)
	}
	if r.Host != "example.com" {
		t.Errorf("Host %q", r.Host)
	}
	if len(r.Cookies()) != 0 {
		t.Error("a cookie reached the API")
	}
	if !InRender(r.Context()) {
		t.Error("the call's context is not marked as a render's")
	}
}

// Break-proof: the bridge refuses what a render may not ask for, and a
// refusal fails the render.
func TestBridgeRefuses(t *testing.T) {
	api := &testAPI{}
	big := make([]byte, MaxBridgeBody+1)
	cases := map[string]HostRequest{
		"outside the API": {Method: "GET", URL: "/admin/x"},
		"api prefix only": {Method: "GET", URL: "/apiary"},
		"dot segments":    {Method: "GET", URL: "/api/../admin"},
		"escaped dots":    {Method: "GET", URL: "/api/%2e%2e/admin"},
		"another host":    {Method: "GET", URL: "https://evil.example/api/v1/x"},
		"a scheme":        {Method: "GET", URL: "file:///etc/passwd"},
		"post":            {Method: "POST", URL: "/api/v1/x"},
		"delete":          {Method: "DELETE", URL: "/api/v1/x"},
		"oversized body":  {Method: "GET", URL: "/api/v1/x", Body: big},
		"events stream":   {Method: "GET", URL: "/api/events"},
		// Review L1: the stream, spelled with escapes the API's router
		// decodes, and the versioned stream of a pre-0.3 gateway.
		"escaped stream":   {Method: "GET", URL: "/api/%65vents"},
		"escaped stream 2": {Method: "GET", URL: "/api/event%73"},
		"escaped w17":      {Method: "GET", URL: "/api/w17%2Devents"},
		"stream subpath":   {Method: "GET", URL: "/api/%65vents/x"},
		"versioned stream": {Method: "GET", URL: "/api/v1/w17-events"},
		"versioned v2":     {Method: "GET", URL: "/api/v2/w17-events/sub"},
		"versioned esc":    {Method: "GET", URL: "/api/v1/w17-%65vents"},
		"sse accept":       {Method: "GET", URL: "/api/v1/x", Header: map[string]string{"Accept": "text/event-stream"}},
		"stream ticket":    {Method: "GET", URL: "/api/v1/x?ticket=abc"},
	}
	for name, req := range cases {
		t.Run(name, func(t *testing.T) {
			b := NewBridge(context.Background(), api, "example.com", nil, NewReads())
			_, err := b.Fetch(context.Background(), req)
			var br *BridgeRefusedError
			if !errors.As(err, &br) {
				t.Fatalf("not refused: %v", err)
			}
			if b.Failure() == nil {
				t.Fatal("a refusal did not fail the render")
			}
		})
	}
	if n := len(api.calls()); n != 0 {
		t.Fatalf("%d refused calls reached the API", n)
	}
	// The same host (any case, with a port) is the frontend's own.
	b := NewBridge(context.Background(), api, "example.com", nil, NewReads())
	if _, err := b.Fetch(context.Background(), HostRequest{Method: "GET", URL: "https://EXAMPLE.com:8443/api/v1/x"}); err != nil {
		t.Fatalf("own host refused: %v", err)
	}
	// A resource that merely ends in "events" is not the stream.
	for _, u := range []string{"/api/v1/calendar/events", "/api/v1/w17-events-archive", "/api/eventsx"} {
		b := NewBridge(context.Background(), api, "example.com", nil, NewReads())
		if _, err := b.Fetch(context.Background(), HostRequest{Method: "GET", URL: u}); err != nil {
			t.Errorf("%s refused: %v", u, err)
		}
	}
	// The real thing: behind a ServeMux, an escaped spelling never reaches
	// the events handler.
	mux := http.NewServeMux()
	var streamed atomic.Int64
	mux.HandleFunc("GET /api/events", func(w http.ResponseWriter, _ *http.Request) { streamed.Add(1) })
	mux.HandleFunc("GET /api/v1/w17-events", func(w http.ResponseWriter, _ *http.Request) { streamed.Add(1) })
	for _, u := range []string{"/api/%65vents", "/api/event%73", "/api/v1/w17-events", "/api/v1/w17%2devents"} {
		b := NewBridge(context.Background(), mux, "example.com", nil, NewReads())
		_, _ = b.Fetch(context.Background(), HostRequest{Method: "GET", URL: u})
	}
	if n := streamed.Load(); n != 0 {
		t.Fatalf("the events handler answered %d bridge calls", n)
	}
}

func TestBridgeRefusesAfterTheRenderEnded(t *testing.T) {
	api := &testAPI{}
	ctx, cancel := context.WithCancel(context.Background())
	b := NewBridge(ctx, api, "example.com", nil, NewReads())
	cancel()
	var br *BridgeRefusedError
	if _, err := b.Fetch(context.Background(), HostRequest{Method: "GET", URL: "/api/v1/x"}); !errors.As(err, &br) {
		t.Fatalf("a call after the render's end: %v", err)
	}
	b2 := NewBridge(context.Background(), api, "example.com", nil, NewReads())
	done, cancel2 := context.WithCancel(context.Background())
	cancel2()
	if _, err := b2.Fetch(done, HostRequest{Method: "GET", URL: "/api/v1/x"}); !errors.As(err, &br) {
		t.Fatalf("a call with a done context: %v", err)
	}
	if len(api.calls()) != 0 {
		t.Fatal("a call reached the API")
	}
}

func TestBridgeCallLimit(t *testing.T) {
	api := &testAPI{}
	b := NewBridge(context.Background(), api, "example.com", nil, NewReads())
	for i := 0; i < MaxBridgeCalls; i++ {
		if _, err := b.Fetch(context.Background(), HostRequest{Method: "GET", URL: "/api/v1/x"}); err != nil {
			t.Fatalf("call %d: %v", i, err)
		}
	}
	if _, err := b.Fetch(context.Background(), HostRequest{Method: "GET", URL: "/api/v1/x"}); err == nil {
		t.Fatal("call past the limit made")
	}
}

func TestBridgeClassifiesAnswers(t *testing.T) {
	for _, c := range []struct {
		status         int
		denied, failed bool
	}{{200, false, false}, {404, false, false}, {401, true, false}, {403, true, false}, {429, false, true}, {500, false, true}, {503, false, true}} {
		api := &testAPI{status: c.status}
		b := NewBridge(context.Background(), api, "example.com", nil, NewReads())
		resp, err := b.Fetch(context.Background(), HostRequest{Method: "GET", URL: "/api/v1/x"})
		if err != nil || resp.Status != c.status {
			t.Fatalf("%d: resp %d err %v", c.status, resp.Status, err)
		}
		if b.Denied() != c.denied || (b.Failure() != nil) != c.failed {
			t.Errorf("%d: denied=%v failure=%v", c.status, b.Denied(), b.Failure())
		}
	}
}

func TestBridgeSurvivesAPanicAndCapsTheAnswer(t *testing.T) {
	b := NewBridge(context.Background(), http.HandlerFunc(func(http.ResponseWriter, *http.Request) { panic("boom") }), "example.com", nil, NewReads())
	if _, err := b.Fetch(context.Background(), HostRequest{Method: "GET", URL: "/api/x"}); err == nil || !strings.Contains(err.Error(), "panicked") {
		t.Fatalf("panic: %v", err)
	}
	huge := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		chunk := make([]byte, 1<<20)
		for i := 0; i < 20; i++ {
			if _, err := w.Write(chunk); err != nil {
				return
			}
		}
	})
	b = NewBridge(context.Background(), huge, "example.com", nil, NewReads())
	if _, err := b.Fetch(context.Background(), HostRequest{Method: "GET", URL: "/api/x"}); err == nil {
		t.Fatal("an answer over the limit was handed to the render")
	}
}
