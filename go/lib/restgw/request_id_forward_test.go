package restgw_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"

	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/wandering-compiler/sdk/go/lib/restgw"
)

// The id the gateway generates for a request that came without one reaches
// the backend through header propagation and the auth method through its
// headers, exactly as the header carrying it did — and the request's own
// header map is not copied for it.
func TestRequestID_GeneratedIDIsForwardedWithoutCopyingTheHeaders(t *testing.T) {
	var (
		seenID   string
		outgoing metadata.MD
		authHdrs map[string]string
		sameMap  bool
	)
	req := httptest.NewRequest(http.MethodGet, "/x", nil)
	req.Header.Set("Accept", "application/json")
	auth := restgw.MakeAuthFunc(authCallerFunc(func(_ context.Context, h map[string]string) (proto.Message, error) {
		authHdrs = h
		return &emptypb.Empty{}, nil
	}))
	inner := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seenID = restgw.RequestIDFromContext(r.Context())
		outgoing, _ = metadata.FromOutgoingContext(r.Context())
		sameMap = reflect.ValueOf(r.Header).Pointer() == reflect.ValueOf(req.Header).Pointer()
		if _, err := auth(r.Context(), r); err != nil {
			t.Fatal(err)
		}
	})
	h := restgw.RequestIDMiddleware(restgw.RequestIDConfig{}, restgw.MetadataPropagationMiddleware([]string{"X-Request-Id"}, inner))
	h.ServeHTTP(httptest.NewRecorder(), req)

	if seenID == "" {
		t.Fatal("no id generated")
	}
	if got := outgoing.Get("x-request-id"); len(got) != 1 || got[0] != seenID {
		t.Errorf("propagated x-request-id = %q, want [%q]", got, seenID)
	}
	if got := authHdrs["x-request-id"]; got != seenID {
		t.Errorf("auth header x-request-id = %q, want %q", got, seenID)
	}
	if !sameMap {
		t.Error("the request's header map was copied for a generated id")
	}
	if got := req.Header.Values("X-Request-Id"); len(got) != 0 {
		t.Errorf("the caller's header map was modified: %q", got)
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
		outgoing, _ = metadata.FromOutgoingContext(r.Context())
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
	if got := req.Header.Values("X-Request-Id"); len(got) != 1 || got[0] != bad {
		t.Errorf("the caller's header map was modified: %q", got)
	}
}

type authCallerFunc func(context.Context, map[string]string) (proto.Message, error)

func (f authCallerFunc) CallAuth(ctx context.Context, h map[string]string) (proto.Message, error) {
	return f(ctx, h)
}
