package restgw_test

// The REST request path the generated gateway serves, with its metadata
// kept in the request's state (lib/reqmd): the chain's metadata layers in
// the generated order, and a route that builds its backend call's outgoing
// metadata once (rest_handler.ftmpl). Two things are pinned here:
//
//   - wire identity: the metadata the backend receives is exactly what the
//     same chain made when every layer wrote the context (the chain without
//     RequestMetadataMiddleware, and the route's old build: OutgoingMetadata,
//     one build attached, AppendToOutgoingContext), key by key
//     and value by value, on every path that builds a call — a unary route,
//     a stream route (its re-auth probe included), an auth call at the
//     route and at the DPoP edge's position, a download's record gate;
//   - the allocation ceilings of the unary and the stream path, middlewares
//     and route build together.

import (
	"context"
	"net/http"
	"net/netip"
	"reflect"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc/metadata"

	"github.com/wandering-compiler/sdk/go/core/tracectx"
	"github.com/wandering-compiler/sdk/go/internal/callmeta/callmetatest"
	"github.com/wandering-compiler/sdk/go/lib/principal"
	"github.com/wandering-compiler/sdk/go/lib/reqmeta"
	"github.com/wandering-compiler/sdk/go/lib/restgw"
	"github.com/wandering-compiler/sdk/go/lib/sysevents"
	syseventspb "github.com/wandering-compiler/sdk/go/pb/w17/sysevents"
)

// mdSink holds the first batch its recorder writes until the test ends, so
// the recorder's writer parks in Write and its queue fills: from then on
// every event is dropped on the caller's goroutine. entered is closed when
// the writer first enters Write.
type mdSink struct {
	release, entered chan struct{}
	once             *sync.Once
}

func newMDSink() mdSink {
	return mdSink{release: make(chan struct{}), entered: make(chan struct{}), once: new(sync.Once)}
}

func (s mdSink) Write(ctx context.Context, _ *syseventspb.SystemEvents) error {
	s.once.Do(func() { close(s.entered) })
	select {
	case <-s.release:
	case <-ctx.Done():
	}
	return nil
}

type mdWriter struct{ h http.Header }

func (w *mdWriter) Header() http.Header         { return w.h }
func (w *mdWriter) Write(b []byte) (int, error) { return len(b), nil }
func (w *mdWriter) WriteHeader(int)             {}

// routeShape is what a generated route stamps on its backend call.
type routeShape struct {
	stream  bool // the re-auth shape: the watchdog started on the identity, the call's own keys after it
	auth    bool // x-w17-user, scopes, labels, principal kind, device
	extras  bool // data scope, a metadata binding, paging limit
	oldMode bool // the route's build before 0.4 (rest_handler.ftmpl on main): a copy of the context's metadata, the identity stamped on it, everything else appended after the watchdog
}

var (
	routeScopes = map[string]string{"org_id": "o1"}
	routeLabels = map[string]string{"org": "o1"}
)

// stampIdentity is what a route stamps before a stream's watchdog starts:
// the edge's device, the principal kind and x-w17-user.
func stampIdentity(st *restgw.MDStamp) {
	st.Set("x-w17-device", "dev")
	st.Delete("x-w17-dpop-jkt")
	st.Set("x-w17-principal-kind", "bearer")
	st.User(reqmeta.PrincipalFromBytes([]byte("abc")))
}

// appendOnContext appends the caller's scopes and labels, and the extras,
// on the context, as every route did before 0.4 (a stream's after its
// watchdog started).
func appendOnContext(ctx context.Context, s routeShape) context.Context {
	if s.auth {
		for n, v := range routeScopes {
			ctx = callmetatest.AppendToOutgoingContext(ctx, restgw.ScopeKey(n), v)
		}
		for n, v := range routeLabels {
			ctx = callmetatest.AppendToOutgoingContext(ctx, "w17-label-"+n, v)
		}
	}
	if s.extras {
		ctx = callmetatest.AppendToOutgoingContext(ctx, "x-w17-data-scope", "owner")
		ctx = callmetatest.AppendToOutgoingContext(ctx, "w17-language", "de")
		ctx = callmetatest.AppendToOutgoingContext(ctx, "x-w17-paging-limit", "20")
	}
	return ctx
}

// routeCtx builds the backend call's context the way the route does, and
// for a stream the context its re-auth watchdog is started with (the
// probe authenticates with it), nil for a unary route.
func routeCtx(ctx context.Context, s routeShape) (call, probe context.Context) {
	if s.oldMode {
		st := restgw.NewOutgoingStamp(ctx, 4)
		if s.auth {
			stampIdentity(&st)
		}
		ctx = st.Attach(ctx)
		if s.stream {
			probe = ctx
		}
		return appendOnContext(ctx, s), probe
	}
	st := restgw.NewOutgoingStamp(ctx, 4+len(routeScopes)+len(routeLabels)+3)
	if s.auth {
		stampIdentity(&st)
	}
	if s.stream {
		// The watchdog's context: the build so far (rest_handler.ftmpl).
		probe = st.AttachCopy(ctx)
		ctx = probe
	}
	if s.auth {
		st.Scopes(routeScopes)
		st.Labels(routeLabels)
	}
	if s.extras {
		st.Append("x-w17-data-scope", "owner")
		st.Append("w17-language", "de")
		st.Append("x-w17-paging-limit", "20")
	}
	return st.Attach(ctx), probe
}

// captured is what one request's backend calls carried.
type captured struct {
	route, authAtRoute, authAtEdge, probe, gate metadata.MD
	routeTrace                                  tracectx.Trace
}

// mdChain is the generated chain's metadata layers around next, outer →
// inner: ClientAddr → [RequestMetadata] → Audience → Propagation → Rename →
// DefaultStamp → (the DPoP edge's position) → GatewayStamp → system events
// edge → next.
func mdChain(rec *sysevents.Recorder, deferred bool, atEdge func(context.Context), next http.Handler) http.Handler {
	h := next
	if rec != nil {
		h = rec.HTTPMiddleware(sysevents.HTTPOptions{Origin: sysevents.OriginREST, RequestIDFrom: restgw.RequestIDFromContext})(h)
	}
	h = restgw.GatewayStampMiddleware([]restgw.GatewayStamp{{Key: principal.RestPrefixKey, Value: "/client/v1"}}, h)
	if atEdge != nil {
		inner := h
		h = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			atEdge(r.Context())
			inner.ServeHTTP(w, r)
		})
	}
	h = restgw.MetadataDefaultStampMiddleware([]restgw.DefaultMetadataStamp{{Key: "w17-language", Value: "cs"}, {Key: "w17-format-locale", Value: "cs-CZ"}}, h)
	h = restgw.MetadataRenameMiddleware([]restgw.HeaderRenameRule{{HTTP: "Accept-Language", Metadata: "w17-language"}, {HTTP: "X-Tenant", Metadata: "X-Tenant-Id"}}, h)
	h = restgw.DeferredMetadataPropagationMiddleware([]string{"X-Request-Id", "traceparent", "tracestate", "baggage", "User-Agent", "X-Forwarded-For", "Host"}, h)
	h = restgw.AudienceContextMiddleware(map[string]string{principal.AudienceKey: "client", principal.MembershipKindsKey: "client"}, true)(h)
	if deferred {
		h = restgw.RequestMetadataMiddleware(h)
	}
	h = restgw.ClientAddrMiddleware([]netip.Prefix{netip.MustParsePrefix("10.0.0.0/8")})(h)
	return restgw.RecoverPanicMiddleware(h)
}

// mdHardMax is the queue capacity of the harness's recorders (one queue).
const mdHardMax = 4

// mdSinks maps each harness recorder to its sink, for settleRecorders.
var mdSinks sync.Map // *sysevents.Recorder → mdSink

func newMDRecorder(t testing.TB) *sysevents.Recorder {
	return newMDRecorderFor(t, sysevents.OriginREST)
}

func newMDRecorderFor(t testing.TB, origin string) *sysevents.Recorder {
	sink := newMDSink()
	rec := sysevents.New(sysevents.Config{Sink: sink, HardMax: mdHardMax, BatchBytes: 1, Origin: origin})
	mdSinks.Store(rec, sink)
	t.Cleanup(func() {
		mdSinks.Delete(rec)
		close(sink.release)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = rec.Close(ctx)
	})
	return rec
}

// settleRecorders serves requests until every recorder is in the state an
// allocation ceiling measures: its writer parked in the sink's Write on the
// first batch (BatchBytes 1 closes a batch at its first event, so the writer
// took exactly one) and its queue full (1 + mdHardMax enqueued). From then
// on each event is dropped on the request's own goroutine and no other
// goroutine runs.
//
// Without it the measurement followed the scheduler. A writer goroutine
// runs only when the test's goroutine yields; when it had not run by the
// end of the warm-up, the queue was full of four events nobody had taken,
// and a preemption during AllocsPerRun (which holds GOMAXPROCS at 1) let
// the writer take one: it built and flushed that event's batch, a slot came
// free, and the next request enqueued instead of dropping. All of that is
// allocation the process makes during the measured runs, so a list now and
// then cost 46 against a ceiling of 44 (about 1 run in 300 under -cpu
// 1,2,8). Nothing is excluded from the count: the measured runs simply
// start from the one state every run of the request path is in.
func settleRecorders(t testing.TB, serve func(), recs ...*sysevents.Recorder) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for _, rec := range recs {
		v, ok := mdSinks.Load(rec)
		if !ok {
			t.Fatal("settleRecorders: not a harness recorder")
		}
		sink := v.(mdSink)
		for parked := false; !parked; {
			serve()
			select {
			case <-sink.entered:
				parked = true
			case <-time.After(time.Millisecond): // lets the writer run
			}
			if time.Now().After(deadline) {
				t.Fatal("settleRecorders: the writer never reached the sink")
			}
		}
		for rec.Stats().Enqueued < 1+mdHardMax {
			serve()
			if time.Now().After(deadline) {
				t.Fatalf("settleRecorders: the queue did not fill: %+v", rec.Stats())
			}
		}
	}
}

func mdRequest(lang bool) *http.Request {
	req, _ := http.NewRequest(http.MethodGet, "http://gw.example/client/v1/notes", nil)
	req.RemoteAddr = "203.0.113.7:41000"
	req.Header.Set("User-Agent", "probe/1")
	req.Header.Set("X-Request-Id", "rid-1")
	req.Header.Set("Traceparent", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
	req.Header.Set("Baggage", "b=1")
	req.Header.Set("X-Tenant", "t-9")
	if lang {
		req.Header.Set("Accept-Language", "en")
	}
	return req
}

// serveMD runs one request through the chain and records what each backend
// call carried.
func serveMD(t *testing.T, deferred, sysEvents, lang bool, s routeShape) captured {
	t.Helper()
	var rec *sysevents.Recorder
	if sysEvents {
		rec = newMDRecorder(t)
	}
	var c captured
	auth := func(ctx context.Context) metadata.MD {
		md, _ := callmetatest.Sent(restgw.WithPropagatedMetadata(ctx))
		return md
	}
	h := mdChain(rec, deferred, func(ctx context.Context) { c.authAtEdge = auth(ctx) }, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c.authAtRoute = auth(r.Context())
		rpc, probe := routeCtx(r.Context(), s)
		c.route, _ = callmetatest.Sent(rpc)
		c.routeTrace, _ = tracectx.FromContext(rpc)
		// A stream's re-auth probe authenticates with the context its
		// watchdog was started with (restgw.WatchStreamAuth detaches it).
		if probe != nil {
			c.probe = auth(context.WithoutCancel(probe))
		}
		// The record gate: the old one on the propagated context, the new
		// one on its own build.
		if s.oldMode {
			gctx := restgw.WithPropagatedMetadata(r.Context())
			gctx = callmetatest.AppendToOutgoingContext(gctx, principal.DataScopeMetadataKey, "owner")
			gctx = restgw.SetUserMetadata(gctx, reqmeta.PrincipalFromBytes([]byte("abc")))
			for n, v := range routeScopes {
				gctx = callmetatest.AppendToOutgoingContext(gctx, restgw.ScopeKey(n), v)
			}
			c.gate, _ = callmetatest.Sent(gctx)
		} else {
			st := restgw.NewOutgoingStamp(r.Context(), 2+len(routeScopes))
			st.Append(principal.DataScopeMetadataKey, "owner")
			st.User(reqmeta.PrincipalFromBytes([]byte("abc")))
			st.Scopes(routeScopes)
			c.gate, _ = callmetatest.Sent(st.Attach(r.Context()))
		}
	}))
	h.ServeHTTP(&mdWriter{h: http.Header{}}, mdRequest(lang))
	return c
}

// normTrace checks the traceparent md carries names trace (the span the
// call is made under) and removes it, so two runs (each with its own random
// span) compare equal.
func normTrace(t *testing.T, what string, md metadata.MD, want string) {
	t.Helper()
	got := md.Get("traceparent")
	if want == "" {
		return
	}
	if len(got) != 1 || got[0] != want {
		t.Fatalf("%s: traceparent %q, want %q", what, got, want)
	}
	md.Delete("traceparent")
}

func diffMD(a, b metadata.MD) string {
	keys := map[string]bool{}
	for k := range a {
		keys[k] = true
	}
	for k := range b {
		keys[k] = true
	}
	var out []string
	for k := range keys {
		if !reflect.DeepEqual(a[k], b[k]) {
			out = append(out, k+": "+strings.Join(a[k], "|")+" vs "+strings.Join(b[k], "|"))
		}
	}
	sort.Strings(out)
	return strings.Join(out, "; ")
}

// TestReqMD_WireIdentity: the backend calls of a request whose metadata is
// kept in the state carry exactly what they carried when every layer wrote
// the context — on every path that builds a call, with and without the
// system-events edge, with and without the headers the rename and default
// layers react to.
func TestReqMD_WireIdentity(t *testing.T) {
	for _, sysEvents := range []bool{false, true} {
		for _, lang := range []bool{false, true} {
			for _, s := range []routeShape{
				{},
				{auth: true},
				{auth: true, extras: true},
				{stream: true, auth: true},
				{stream: true, auth: true, extras: true},
				{extras: true},
			} {
				old := s
				old.oldMode = true
				was := serveMD(t, false, sysEvents, lang, old)
				now := serveMD(t, true, sysEvents, lang, s)
				for _, p := range []struct {
					name     string
					was, now metadata.MD
					trace    bool
				}{
					{"route", was.route, now.route, true},
					{"auth at the route", was.authAtRoute, now.authAtRoute, true},
					{"re-auth probe", was.probe, now.probe, true},
					{"record gate", was.gate, now.gate, true},
					{"auth at the edge", was.authAtEdge, now.authAtEdge, false},
				} {
					if p.trace && sysEvents && p.was != nil {
						normTrace(t, p.name+" (old)", p.was, was.routeTrace.Traceparent())
						normTrace(t, p.name+" (new)", p.now, now.routeTrace.Traceparent())
					}
					if !reflect.DeepEqual(p.was, p.now) {
						t.Errorf("sysevents=%v lang=%v %+v %s: %s", sysEvents, lang, s, p.name, diffMD(p.was, p.now))
					}
				}
			}
		}
	}
}

// TestReqMD_WireIdentityPinned pins the metadata itself for the fullest
// unary shape: the layers' keys, the forwarded headers (in front), the
// route's stamps and extras after them, and the call-scoped keys.
func TestReqMD_WireIdentityPinned(t *testing.T) {
	c := serveMD(t, true, true, true, routeShape{auth: true, extras: true})
	want := metadata.MD{
		"x-w17-audience":         {"client"},
		"x-w17-membership-kinds": {"client"},
		"x-w17-host":             {"gw.example"},
		"x-request-id":           {"rid-1"},
		"traceparent":            {c.routeTrace.Traceparent()},
		"baggage":                {"b=1"},
		"x-forwarded-user-agent": {"probe/1"},
		"x-forwarded-for":        {"203.0.113.7"},
		"x-w17-client-addr":      {"203.0.113.7"},
		"x-forwarded-host":       {"gw.example"},
		"w17-language":           {"en", "de"},
		"x-tenant-id":            {"t-9"},
		"w17-format-locale":      {"cs-CZ"},
		"x-w17-rest-prefix":      {"/client/v1"},
		"w17-origins":            {"rest"},
		"x-w17-device":           {"dev"},
		"x-w17-principal-kind":   {"bearer"},
		"x-w17-user":             {"YWJj"},
		"x-w17-scope-org_id":     {"o1"},
		"w17-label-org":          {"o1"},
		"x-w17-data-scope":       {"owner"},
		"x-w17-paging-limit":     {"20"},
	}
	if !reflect.DeepEqual(c.route, want) {
		t.Fatalf("route metadata: %s", diffMD(c.route, want))
	}
}

// TestReqMD_ReauthProbePinned pins what a stream's re-auth probe carries,
// independently of any old build: the layers' keys, the forwarded headers,
// the call's trace context, and of the route's own keys only the identity
// it authenticates — the device, the principal kind and x-w17-user, as
// before 0.4. The caller's scopes and labels and the route's extras are the
// backend call's, never the auth backend's.
//
// The differential test above missed the probe carrying the scopes and
// labels: its old build was the one just before the library, which had
// already moved them in front of the watchdog, and its probe was taken from
// the route's finished context instead of the watchdog's.
func TestReqMD_ReauthProbePinned(t *testing.T) {
	for _, s := range []routeShape{{stream: true, auth: true, extras: true}, {stream: true, auth: true, extras: true, oldMode: true}} {
		c := serveMD(t, !s.oldMode, true, true, s)
		want := metadata.MD{
			"x-w17-audience":         {"client"},
			"x-w17-membership-kinds": {"client"},
			"x-w17-host":             {"gw.example"},
			"x-request-id":           {"rid-1"},
			"traceparent":            {c.routeTrace.Traceparent()},
			"baggage":                {"b=1"},
			"x-forwarded-user-agent": {"probe/1"},
			"x-forwarded-for":        {"203.0.113.7"},
			"x-w17-client-addr":      {"203.0.113.7"},
			"x-forwarded-host":       {"gw.example"},
			"w17-language":           {"en"},
			"x-tenant-id":            {"t-9"},
			"w17-format-locale":      {"cs-CZ"},
			"x-w17-rest-prefix":      {"/client/v1"},
			"w17-origins":            {"rest"},
			"x-w17-device":           {"dev"},
			"x-w17-principal-kind":   {"bearer"},
			"x-w17-user":             {"YWJj"},
		}
		if !reflect.DeepEqual(c.probe, want) {
			t.Errorf("old=%v: re-auth probe metadata: %s", s.oldMode, diffMD(c.probe, want))
		}
		// The stream's backend call still carries everything.
		for _, k := range []string{"x-w17-scope-org_id", "w17-label-org", "x-w17-data-scope", "x-w17-paging-limit"} {
			if len(c.route.Get(k)) != 1 {
				t.Errorf("old=%v: the stream's call lacks %s: %v", s.oldMode, k, c.route)
			}
		}
	}
}

var mdCtxSink context.Context

func routeAllocs(t *testing.T, s routeShape) float64 {
	rec := newMDRecorder(t)
	h := mdChain(rec, true, nil, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mdCtxSink, _ = routeCtx(r.Context(), s)
	}))
	req := mdRequest(false)
	w := &mdWriter{h: http.Header{}}
	serve := func() {
		clear(w.h)
		h.ServeHTTP(w, req)
	}
	settleRecorders(t, serve, rec)
	return testing.AllocsPerRun(300, serve)
}

// TestReqMD_RouteAllocCeiling: the chain's metadata layers and the route's
// build, end to end, for a unary and a stream route. Before the library
// (every layer copying the context's metadata, the route copying it once
// more) the same paths cost 112 (unary) and 114 (stream); the stream's call
// keys moved from the context into its one build (Builder.AttachCopy for
// the watchdog) took it from 42 to 37; the request's state as its own
// context node (internal/reqstate) one more from each.
func TestReqMD_RouteAllocCeiling(t *testing.T) {
	if restgw.RaceEnabled {
		t.Skip("the race detector's instrumentation allocates")
	}
	for _, c := range []struct {
		name    string
		s       routeShape
		ceiling float64
	}{
		{"unary", routeShape{auth: true, extras: true}, 30},
		{"stream", routeShape{stream: true, auth: true, extras: true}, 36},
	} {
		n := routeAllocs(t, c.s)
		t.Logf("%s: %v allocs", c.name, n)
		if n > c.ceiling {
			t.Errorf("%s: %v allocs, ceiling %v", c.name, n, c.ceiling)
		}
	}
}
