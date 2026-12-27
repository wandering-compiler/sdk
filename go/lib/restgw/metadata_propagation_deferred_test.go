package restgw_test

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"reflect"
	"strings"
	"sync"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"

	"github.com/wandering-compiler/sdk/go/internal/callmeta/callmetatest"
	"github.com/wandering-compiler/sdk/go/lib/i18n"
	"github.com/wandering-compiler/sdk/go/lib/reqmd"
	"github.com/wandering-compiler/sdk/go/lib/reqmeta"
	"github.com/wandering-compiler/sdk/go/lib/restgw"
	"github.com/wandering-compiler/sdk/go/service/inprocgrpc"
)

// mdBackend is the backend tier: it records the metadata each call
// arrived with, by the service name the call asked for.
type mdBackend struct {
	healthpb.UnimplementedHealthServer
	mu   sync.Mutex
	seen map[string]metadata.MD
}

func (b *mdBackend) Check(ctx context.Context, req *healthpb.HealthCheckRequest) (*healthpb.HealthCheckResponse, error) {
	md, _ := callmetatest.FromIncomingContext(ctx)
	b.mu.Lock()
	b.seen[req.GetService()] = md.Copy()
	b.mu.Unlock()
	return &healthpb.HealthCheckResponse{Status: healthpb.HealthCheckResponse_SERVING}, nil
}

// backendConn is the backend in one topology: composed (inprocgrpc reads
// the outgoing metadata in process) or split (a gRPC client sends it over
// a connection).
func backendConn(t *testing.T, topology string, b *mdBackend) grpc.ClientConnInterface {
	t.Helper()
	switch topology {
	case "composed":
		c := inprocgrpc.New()
		c.RegisterService(&healthpb.Health_ServiceDesc, b)
		return c
	case "split":
		lis := bufconn.Listen(1 << 20)
		srv := callmetatest.NewServer()
		healthpb.RegisterHealthServer(srv, b)
		go func() { _ = srv.Serve(lis) }()
		t.Cleanup(srv.Stop)
		cc, err := callmetatest.NewClient("passthrough:///bufnet",
			grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return lis.Dial() }),
			grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = cc.Close() })
		return cc
	}
	t.Fatalf("topology %q", topology)
	return nil
}

// appMD is md without the keys the transport itself writes.
func appMD(md metadata.MD) metadata.MD {
	out := metadata.MD{}
	for k, v := range md {
		switch {
		case strings.HasPrefix(k, ":"), k == "content-type", k == "user-agent", strings.HasPrefix(k, "grpc-"):
			continue
		}
		out[k] = v
	}
	return out
}

type propagationRun struct {
	backend   metadata.MD // the handler's backend call
	auth      metadata.MD // the auth call, made with the request's context
	reauth    metadata.MD // an auth call made with the built context
	authHdrs  map[string]string
	locale    string
	format    string
	inHandler metadata.MD // what callmetatest.FromOutgoingContext(r.Context()) sees
}

// runPropagation serves one request through the generated chain's
// metadata layers, in their order, and a handler that does what the
// generated one does: an auth call, the locale for its own messages, one
// build of the backend call's metadata, a backend call, and a stream's
// re-auth on the built context.
func runPropagation(t *testing.T, topology string, deferred, withState bool) propagationRun {
	t.Helper()
	b := &mdBackend{seen: map[string]metadata.MD{}}
	client := healthpb.NewHealthClient(backendConn(t, topology, b))
	var run propagationRun
	auth := restgw.MakeAuthFunc(authCallerFunc(func(ctx context.Context, h map[string]string) (proto.Message, error) {
		run.authHdrs = h
		svc := "auth"
		if _, ok := h["reauth"]; ok {
			svc = "reauth"
		}
		return client.Check(ctx, &healthpb.HealthCheckRequest{Service: svc})
	}))
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		run.inHandler, _ = callmetatest.FromOutgoingContext(r.Context())
		if _, err := auth(r.Context(), r); err != nil {
			t.Fatal(err)
		}
		run.locale = i18n.LocaleFromContext(r.Context())
		run.format = i18n.FormatLocaleFromContext(r.Context())
		// The generated handler's one build (rest_handler.ftmpl).
		rpcCtx := r.Context()
		st := restgw.NewOutgoingStamp(rpcCtx, 1)
		st.User(reqmeta.PrincipalFromBytes([]byte("user")))
		rpcCtx = st.Attach(rpcCtx)
		rpcCtx = callmetatest.AppendToOutgoingContext(rpcCtx, restgw.ScopeKey("org_id"), "o1")
		if again := restgw.WithPropagatedMetadata(rpcCtx); again != rpcCtx {
			t.Error("the built context was given the propagated headers a second time")
		}
		if _, err := client.Check(rpcCtx, &healthpb.HealthCheckRequest{Service: "backend"}); err != nil {
			t.Fatal(err)
		}
		rr := r.Clone(rpcCtx)
		rr.Header.Set("Reauth", "1")
		if _, err := auth(rpcCtx, rr); err != nil {
			t.Fatal(err)
		}
	})
	stamped := restgw.MetadataDefaultStampMiddleware([]restgw.DefaultMetadataStamp{
		{Key: "baggage", Value: "stamped"},         // forwarded: not stamped
		{Key: "w17-format-locale", Value: "cs-CZ"}, // nothing wrote it: stamped
	}, handler)
	renamed := restgw.MetadataRenameMiddleware([]restgw.HeaderRenameRule{
		{HTTP: "X-Alt-Request-Id", Metadata: "x-request-id"},
		{HTTP: "Accept-Language", Metadata: i18n.LanguageMetadataKey},
	}, stamped)
	headers := []string{"X-Request-Id", "traceparent", "tracestate", "baggage", "User-Agent", "X-Forwarded-For", "Host", "W17-Language"}
	var propagated http.Handler
	if deferred {
		propagated = restgw.DeferredMetadataPropagationMiddleware(headers, renamed)
	} else {
		propagated = restgw.MetadataPropagationMiddleware(headers, renamed)
	}
	// Without the state, neither layer that installs one runs.
	h := propagated
	if withState {
		h = restgw.RecoverPanicMiddleware(restgw.ClientAddrMiddleware([]netip.Prefix{netip.MustParsePrefix("10.0.0.0/8")})(propagated))
	}
	req := httptest.NewRequest(http.MethodGet, "http://gw.example/api/v1/notes", nil)
	req.RemoteAddr = "203.0.113.7:41000"
	req.Header.Set("X-Request-Id", "rid-1")
	req.Header.Set("X-Alt-Request-Id", "alt-1")
	req.Header.Set("Traceparent", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
	req.Header.Set("Tracestate", "k=v")
	req.Header.Set("Baggage", "b=1")
	req.Header.Set("User-Agent", "ua/1")
	req.Header.Set("X-Forwarded-For", "198.51.100.9") // untrusted peer: not believed
	req.Header.Set("W17-Language", "fr")
	req.Header.Set("Accept-Language", "de")
	h.ServeHTTP(httptest.NewRecorder(), req)
	run.backend, run.auth, run.reauth = appMD(b.seen["backend"]), appMD(b.seen["auth"]), appMD(b.seen["reauth"])
	return run
}

// The backend receives the same metadata whether the propagated headers
// were appended to the context or kept in the request's state — in both
// topologies, for the handler's call, the auth call made before its build
// and a re-auth made after it — with the precedence they always had:
// forwarded first, renamed after, the default stamp only on a key nobody
// wrote, the gateway's own keys stamped on top.
func TestDeferredPropagation_BackendMetadataUnchanged(t *testing.T) {
	want := metadata.MD{
		"x-request-id":           {"rid-1", "alt-1"},
		"traceparent":            {"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"},
		"tracestate":             {"k=v"},
		"baggage":                {"b=1"},
		"x-forwarded-user-agent": {"ua/1"},
		"x-forwarded-for":        {"203.0.113.7"},
		"x-w17-client-addr":      {"203.0.113.7"}, // the address ClientAddrMiddleware resolved
		"x-forwarded-host":       {"gw.example"},
		"w17-language":           {"fr", "de"},
		"w17-format-locale":      {"cs-CZ"},
	}
	wantBackend := want.Copy()
	wantBackend["x-w17-user"] = []string{"dXNlcg=="}
	wantBackend["x-w17-scope-org_id"] = []string{"o1"}
	for _, topology := range []string{"composed", "split"} {
		t.Run(topology, func(t *testing.T) {
			attached := runPropagation(t, topology, false, true)
			deferred := runPropagation(t, topology, true, true)
			for _, c := range []struct {
				name      string
				got, want metadata.MD
			}{
				{"attached backend", attached.backend, wantBackend},
				{"deferred backend", deferred.backend, wantBackend},
				{"attached auth", attached.auth, want},
				{"deferred auth", deferred.auth, want},
				{"attached reauth", attached.reauth, wantBackend},
				{"deferred reauth", deferred.reauth, wantBackend},
			} {
				if !reflect.DeepEqual(c.got, c.want) {
					t.Errorf("%s metadata:\n got %v\nwant %v", c.name, c.got, c.want)
				}
			}
			for _, r := range []propagationRun{attached, deferred} {
				if r.authHdrs["x-request-id"] != "rid-1" {
					t.Errorf("auth header x-request-id = %q", r.authHdrs["x-request-id"])
				}
				if r.locale != "de" || r.format != "cs-CZ" {
					t.Errorf("locale %q format %q, want de cs-CZ", r.locale, r.format)
				}
			}
			if got := deferred.inHandler.Get("x-request-id"); len(got) != 1 || got[0] != "alt-1" {
				t.Errorf("deferred: the context itself carries x-request-id %q, want only the renamed [alt-1]", got)
			}
		})
	}
}

// Without the request's state the deferred layer appends to the context,
// as MetadataPropagationMiddleware does: a reader of the context sees the
// headers, and the backend receives the same metadata.
func TestDeferredPropagation_WithoutStateAppendsToContext(t *testing.T) {
	attached := runPropagation(t, "composed", false, false)
	deferred := runPropagation(t, "composed", true, false)
	if !reflect.DeepEqual(attached.inHandler, deferred.inHandler) {
		t.Errorf("context metadata without the state:\n deferred %v\n attached %v", deferred.inHandler, attached.inHandler)
	}
	if got := deferred.inHandler.Get("x-request-id"); len(got) != 2 || got[0] != "rid-1" {
		t.Errorf("x-request-id on the context = %q, want [rid-1 alt-1]", got)
	}
	if !reflect.DeepEqual(attached.backend, deferred.backend) || !reflect.DeepEqual(attached.auth, deferred.auth) {
		t.Errorf("backend metadata without the state differs:\n deferred %v %v\n attached %v %v", deferred.backend, deferred.auth, attached.backend, attached.auth)
	}
}

// A forwarded w17-language is the request's locale when nothing later
// wrote one, as it was on the context.
func TestDeferredPropagation_LocaleFromForwardedHeader(t *testing.T) {
	for _, deferred := range []bool{false, true} {
		var locale string
		h := restgw.RecoverPanicMiddleware(propagate(deferred, []string{"W17-Language"}, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			locale = i18n.LocaleFromContext(r.Context())
		})))
		req := httptest.NewRequest(http.MethodGet, "/x", nil)
		req.Header.Set("W17-Language", "fr")
		h.ServeHTTP(httptest.NewRecorder(), req)
		if locale != "fr" {
			t.Errorf("deferred=%v: locale %q, want fr", deferred, locale)
		}
	}
}

// The propagated headers are attached once: a context made before they
// were (an outer layer's) still lacks them and gets them, one made after
// does not get them again.
func TestDeferredPropagation_AttachedOnce(t *testing.T) {
	var outer, built context.Context
	h := restgw.RecoverPanicMiddleware(restgw.DeferredMetadataPropagationMiddleware([]string{"X-Request-Id"}, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		outer = r.Context()
		built = restgw.WithPropagatedMetadata(outer)
	})))
	req := httptest.NewRequest(http.MethodGet, "/x", nil)
	req.Header.Set("X-Request-Id", "rid-1")
	h.ServeHTTP(httptest.NewRecorder(), req)
	if _, ok := callmetatest.FromOutgoingContext(outer); ok {
		t.Fatal("the deferred layer put metadata on the context")
	}
	md, _ := callmetatest.FromOutgoingContext(built)
	if got := md.Get("x-request-id"); len(got) != 1 || got[0] != "rid-1" {
		t.Fatalf("attached x-request-id = %q", got)
	}
	if again := restgw.WithPropagatedMetadata(built); again != built {
		t.Error("attached a second time")
	}
	if md, ok := reqmd.Metadata(built); !ok || len(md.Get("x-request-id")) != 1 {
		t.Errorf("reqmd.Metadata of the attached context = %v", md)
	}
	if md, ok := reqmd.Metadata(outer); !ok || len(md.Get("x-request-id")) != 1 {
		t.Errorf("reqmd.Metadata of the outer context = %v", md)
	}
	if again := restgw.WithPropagatedMetadata(outer); again == outer {
		t.Error("the outer context, which lacks them, was not given them")
	}
}

// A second propagation layer inside the first appends its pairs to the
// context: they stay after the first layer's, as they were.
func TestDeferredPropagation_SecondLayerAppends(t *testing.T) {
	var md metadata.MD
	inner := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		md, _ = reqmd.Metadata(r.Context())
	})
	h := restgw.RecoverPanicMiddleware(restgw.DeferredMetadataPropagationMiddleware([]string{"X-Request-Id"},
		restgw.DeferredMetadataPropagationMiddleware([]string{"x-request-id"}, inner)))
	req := httptest.NewRequest(http.MethodGet, "/x", nil)
	req.Header.Set("X-Request-Id", "rid-1")
	h.ServeHTTP(httptest.NewRecorder(), req)
	if got := md.Get("x-request-id"); len(got) != 2 || got[0] != "rid-1" || got[1] != "rid-1" {
		t.Errorf("x-request-id = %q, want [rid-1 rid-1]", got)
	}
}

// Header names are matched as r.Header.Get matches them, whatever case
// the configuration spells them in; a list-valued header present more than
// once forwards its first value, and a single-valued one sent more than
// once refuses the request (report 01a280aa-0c94, item 4: it used to
// forward the first value).
func TestPropagation_HeaderNamesAnyCase(t *testing.T) {
	for _, deferred := range []bool{false, true} {
		var md metadata.MD
		called := false
		h := restgw.RecoverPanicMiddleware(propagate(deferred, []string{"TRACEPARENT", "x-request-ID", "baggage"}, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			called = true
			md, _ = reqmd.Metadata(r.Context())
		})))
		req := httptest.NewRequest(http.MethodGet, "/x", nil)
		req.Header.Set("traceparent", "tp")
		req.Header.Set("X-Request-Id", "rid")
		req.Header.Add("Baggage", "a=1")
		req.Header.Add("Baggage", "b=2")
		h.ServeHTTP(httptest.NewRecorder(), req)
		want := metadata.MD{"traceparent": {"tp"}, "x-request-id": {"rid"}, "baggage": {"a=1"}}
		if !reflect.DeepEqual(md, want) {
			t.Errorf("deferred=%v: %v, want %v", deferred, md, want)
		}

		called = false
		req = httptest.NewRequest(http.MethodGet, "/x", nil)
		req.Header.Add("X-Request-Id", "first")
		req.Header.Add("X-Request-Id", "second")
		rw := httptest.NewRecorder()
		h.ServeHTTP(rw, req)
		if called || rw.Code != http.StatusBadRequest || !strings.Contains(rw.Body.String(), `"field":"X-Request-Id"`) || !strings.Contains(rw.Body.String(), restgw.CodeRepeatedHeader) {
			t.Errorf("deferred=%v: repeated X-Request-Id: called %v, %d %s", deferred, called, rw.Code, rw.Body.String())
		}
	}
}

func propagate(deferred bool, headers []string, next http.Handler) http.Handler {
	if deferred {
		return restgw.DeferredMetadataPropagationMiddleware(headers, next)
	}
	return restgw.MetadataPropagationMiddleware(headers, next)
}

// Reading the headers costs nothing per request: the names are
// canonicalised once and the pairs need no growing slice; the deferred
// layer adds neither a context value nor a request copy.
func TestPropagation_Allocs(t *testing.T) {
	if testing.CoverMode() != "" {
		t.Skip("coverage instrumentation allocates")
	}
	headers := []string{"X-Request-Id", "traceparent", "tracestate", "baggage", "User-Agent", "X-Forwarded-For"}
	nop := http.HandlerFunc(func(http.ResponseWriter, *http.Request) {})
	req := httptest.NewRequest(http.MethodGet, "/x", nil)
	req.RemoteAddr = "203.0.113.7:41000"
	req.Header.Set("X-Request-Id", "rid-1")
	req.Header.Set("Traceparent", "tp")
	req.Header.Set("User-Agent", "ua/1")
	w := httptest.NewRecorder()
	// RecoverPanicMiddleware's state: one value and one request copy.
	base := testing.AllocsPerRun(100, func() { restgw.RecoverPanicMiddleware(nop).ServeHTTP(w, req) })
	deferred := restgw.RecoverPanicMiddleware(restgw.DeferredMetadataPropagationMiddleware(headers, nop))
	if got := testing.AllocsPerRun(100, func() { deferred.ServeHTTP(w, req) }) - base; got != 0 {
		t.Errorf("deferred propagation allocs/request = %v, want 0", got)
	}
	attached := restgw.MetadataPropagationMiddleware(headers, nop)
	// AppendToOutgoingContext (its copy of the pairs, its list, the
	// context value and its boxed metadata) and the request copy; the
	// pairs themselves stay on the stack.
	if got := testing.AllocsPerRun(100, func() { attached.ServeHTTP(w, req) }); got > 5 {
		t.Errorf("propagation allocs/request = %v, want <= 5", got)
	}
}
