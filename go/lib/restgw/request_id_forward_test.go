package restgw_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/wandering-compiler/sdk/go/internal/callmeta/callmetatest"
	"github.com/wandering-compiler/sdk/go/lib/restgw"
)

// The id the gateway generates for a request that came without one reaches
// the backend through header propagation and the auth method through its
// headers — it is written into the request's own header map, so the layers
// outside the middleware (the system-events recorder) see it too.
func TestRequestID_GeneratedIDIsForwarded(t *testing.T) {
	var (
		seenID   string
		hdrID    string
		outgoing metadata.MD
		authHdrs map[string]string
	)
	req := httptest.NewRequest(http.MethodGet, "/x", nil)
	req.Header.Set("Accept", "application/json")
	auth := restgw.MakeAuthFunc(authCallerFunc(func(_ context.Context, h map[string]string) (proto.Message, error) {
		authHdrs = h
		return &emptypb.Empty{}, nil
	}))
	inner := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seenID = restgw.RequestIDFromContext(r.Context())
		hdrID = r.Header.Get("X-Request-Id")
		outgoing, _ = callmetatest.FromOutgoingContext(r.Context())
		if _, err := auth(r.Context(), r); err != nil {
			t.Fatal(err)
		}
	})
	h := restgw.RequestIDMiddleware(restgw.RequestIDConfig{}, restgw.MetadataPropagationMiddleware([]string{"X-Request-Id"}, inner))
	h.ServeHTTP(httptest.NewRecorder(), req)

	if seenID == "" {
		t.Fatal("no id generated")
	}
	if hdrID != seenID {
		t.Errorf("request header X-Request-Id = %q, want %q", hdrID, seenID)
	}
	if got := outgoing.Get("x-request-id"); len(got) != 1 || got[0] != seenID {
		t.Errorf("propagated x-request-id = %q, want [%q]", got, seenID)
	}
	if got := authHdrs["x-request-id"]; got != seenID {
		t.Errorf("auth header x-request-id = %q, want %q", got, seenID)
	}
	if got := req.Header.Values("X-Request-Id"); len(got) != 1 || got[0] != seenID {
		t.Errorf("the request's header map holds %q, want the assigned id [%q]", got, seenID)
	}
}

// Everything downstream of the observability middleware that reads the
// request's headers directly — a rename rule, a hand-written handler, the
// generated gateway's auth closure — sees the id the gateway generated when
// the client sent none.
func TestRequestID_GeneratedIDIsInTheHeaderForRenameAndHandler(t *testing.T) {
	var (
		seenID   string
		hdrID    string
		outgoing metadata.MD
	)
	inner := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seenID = restgw.RequestIDFromContext(r.Context())
		hdrID = r.Header.Get("X-Request-Id")
		outgoing, _ = callmetatest.FromOutgoingContext(r.Context())
	})
	rename := restgw.MetadataRenameMiddleware([]restgw.HeaderRenameRule{{HTTP: "X-Request-Id", Metadata: "w17-req"}}, inner)
	h := restgw.ObservabilityMiddleware(rename, "test", restgw.RequestIDConfig{})
	req := httptest.NewRequest(http.MethodGet, "/x", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if seenID == "" {
		t.Fatal("no id generated")
	}
	if got := rec.Header().Get("X-Request-Id"); got != seenID {
		t.Errorf("echoed X-Request-Id = %q, want %q", got, seenID)
	}
	if hdrID != seenID {
		t.Errorf("handler's r.Header X-Request-Id = %q, want %q", hdrID, seenID)
	}
	if got := outgoing.Get("w17-req"); len(got) != 1 || got[0] != seenID {
		t.Errorf("renamed w17-req = %q, want [%q]", got, seenID)
	}
	if got := req.Header.Values("X-Request-Id"); len(got) != 1 || got[0] != seenID {
		t.Errorf("the request's header map holds %q, want the assigned id [%q]", got, seenID)
	}
}

// A malformed id the client sent is replaced, and never forwarded: neither
// propagation nor the auth call sees the client's value.
func TestRequestID_MalformedClientIDIsNeverForwarded(t *testing.T) {
	const bad = "bad id\nwith a newline"
	var (
		seenID   string
		outgoing metadata.MD
		authHdrs map[string]string
	)
	auth := restgw.MakeAuthFunc(authCallerFunc(func(_ context.Context, h map[string]string) (proto.Message, error) {
		authHdrs = h
		return &emptypb.Empty{}, nil
	}))
	inner := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seenID = restgw.RequestIDFromContext(r.Context())
		outgoing, _ = callmetatest.FromOutgoingContext(r.Context())
		if _, err := auth(r.Context(), r); err != nil {
			t.Fatal(err)
		}
	})
	req := httptest.NewRequest(http.MethodGet, "/x", nil)
	req.Header["X-Request-Id"] = []string{bad}
	h := restgw.RequestIDMiddleware(restgw.RequestIDConfig{}, restgw.MetadataPropagationMiddleware([]string{"X-Request-Id"}, inner))
	h.ServeHTTP(httptest.NewRecorder(), req)

	if seenID == "" || seenID == bad {
		t.Fatalf("id = %q, want a generated one", seenID)
	}
	if got := outgoing.Get("x-request-id"); len(got) != 1 || got[0] != seenID {
		t.Errorf("propagated x-request-id = %q, want [%q]", got, seenID)
	}
	if got := authHdrs["x-request-id"]; got != seenID {
		t.Errorf("auth header x-request-id = %q, want %q", got, seenID)
	}
	if got := req.Header.Values("X-Request-Id"); len(got) != 1 || got[0] != seenID {
		t.Errorf("the request's header map holds %q, want the assigned id [%q], not the malformed one", got, seenID)
	}
}

type authCallerFunc func(context.Context, map[string]string) (proto.Message, error)

func (f authCallerFunc) CallAuth(ctx context.Context, h map[string]string) (proto.Message, error) {
	return f(ctx, h)
}
