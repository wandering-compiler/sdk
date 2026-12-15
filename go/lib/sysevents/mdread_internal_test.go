package sysevents

import (
	"context"
	"encoding/base64"
	"fmt"
	"net"
	"net/netip"
	"reflect"
	"slices"
	"strings"
	"testing"

	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	"github.com/wandering-compiler/sdk/go/internal/reqstate"
	"github.com/wandering-compiler/sdk/go/lib/eventbus"
	"github.com/wandering-compiler/sdk/go/lib/paging"
	"github.com/wandering-compiler/sdk/go/lib/principal"
	"github.com/wandering-compiler/sdk/go/lib/ratelimit"
	"github.com/wandering-compiler/sdk/go/lib/reqmd"
	authpb "github.com/wandering-compiler/sdk/go/pb/consoleapi/auth"
	syseventspb "github.com/wandering-compiler/sdk/go/pb/w17/sysevents"
)

// The metadata readers of this package read less than a whole copy where
// they can. These tests hold each one to the answer of the copy it
// replaced, over every caller shape: what the event carries (its
// metadata, filtered by eventbus.MetadataEntry), the consent read from it,
// the trace and the chain.

const consentField = 9

// authResp is an auth response as the gateway stamps it: user_id (field
// 2) and, when consent is not nil, the marketing consent at consentField.
func authResp(user string, consent *bool) string {
	var b []byte
	b = protowire.AppendTag(b, 2, protowire.BytesType)
	b = protowire.AppendString(b, user)
	if consent != nil {
		b = protowire.AppendTag(b, consentField, protowire.VarintType)
		b = protowire.AppendVarint(b, protowire.EncodeBool(*consent))
	}
	return base64.StdEncoding.EncodeToString(b)
}

// oldCallerMD is SetCaller's read before the in-place one: what a backend
// call made with ctx carries (a copy), else ctx's incoming metadata.
func oldCallerMD(ctx context.Context) (metadata.MD, bool) {
	md, ok := reqmd.Metadata(ctx)
	if !ok {
		md, ok = metadata.FromIncomingContext(ctx)
	}
	return md, ok
}

type mdShape struct {
	name    string
	ctx     context.Context
	inPlace bool // SetCaller reads the attached build in place
}

// callerShapes are the contexts SetCaller is handed: a generated route's
// attached build and everything a caller can make of one.
func callerShapes(t *testing.T) []mdShape {
	t.Helper()
	yes := true
	user := authResp("u-1", &yes)
	built := func() context.Context {
		ctx := reqmd.Begin(context.Background())
		reqmd.Set(ctx, "x-request-id", "rid-1")
		reqmd.Append(ctx, "w17-language", "de")
		reqmd.Append(ctx, "w17-language", "cs")
		reqmd.Set(ctx, "authorization", "Bearer secret")
		b := reqmd.NewBuilder(ctx, 8)
		b.Set("x-w17-user", user)
		b.Set("x-w17-scope-org", "org-1")
		b.Set("w17-label-org", "org-1")
		b.Set("w17-tx-id", "tx-1")
		b.Set("traceparent", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
		b.Set("w17-origins", "rest")
		return b.Attach(ctx)
	}
	attached := built()
	if reqstate.AttachedMD(attached) == nil {
		t.Fatal("the route's build is not an attached build: the in-place path is not exercised")
	}
	hand := func(md metadata.MD) context.Context {
		ctx := reqmd.Begin(context.Background())
		return reqstate.AttachBuilt(ctx, reqstate.From(ctx), md)
	}
	actAs, err := principal.ActAs(attached, &authpb.SignInResp{UserId: "u-act"}, map[string]string{"org_id": "org-9"})
	if err != nil {
		t.Fatal(err)
	}
	forwarded := paging.Forward(attached)
	return []mdShape{
		{"attached build", attached, true},
		{"attached build, upper-case key", hand(metadata.MD{"X-W17-User": {user}, "w17-label-org": {"org-2"}}), false},
		{"attached build, key without values", hand(metadata.MD{"x-w17-user": {user}, "x-empty": nil}), false},
		{"value on the build", context.WithValue(attached, struct{ k int }{1}, "v"), false},
		{"appended to the build", metadata.AppendToOutgoingContext(attached, "x-w17-user", authResp("u-2", nil), "x-custom", "c"), false},
		{"build replaced", metadata.NewOutgoingContext(attached, metadata.MD{"x-w17-user": {authResp("u-3", nil)}}), false},
		{"ActAs on the build", actAs, false},
		// Forward with no page to relay is the build's context itself.
		{"paging.Forward on the build", forwarded, forwarded == attached},
		{"pending, no build", func() context.Context {
			ctx := reqmd.Begin(context.Background())
			reqmd.Set(ctx, "x-w17-user", user)
			return ctx
		}(), false},
		{"incoming only", metadata.NewIncomingContext(context.Background(), metadata.MD{"x-w17-user": {user}, "Traceparent": {"x"}}), false},
		{"outgoing only", metadata.NewOutgoingContext(context.Background(), metadata.MD{"x-w17-user": {user}, "authorization": {"t"}}), false},
		{"nothing", context.Background(), false},
	}
}

// TestSetCaller_SameAsTheCopy: the metadata SetCaller hands the event is
// the copy's — keys, every value, what the event's filter keeps and the
// consent — and, for exactly the attached build, the build's own map.
func TestSetCaller_SameAsTheCopy(t *testing.T) {
	for _, s := range callerShapes(t) {
		want, wantOK := oldCallerMD(s.ctx)
		c := &Call{}
		c.SetCaller(s.ctx, consentField)
		got := c.md
		if wantOK != (got != nil) {
			t.Errorf("%s: metadata handed over %v, the copy's ok %v", s.name, got != nil, wantOK)
			continue
		}
		if !sameMD(got, want) {
			t.Errorf("%s:\n got %v\nwant %v", s.name, got, want)
		}
		if g, w := eventbus.MetadataFromMD(got), eventbus.MetadataFromMD(want); !reflect.DeepEqual(g, w) {
			t.Errorf("%s: event metadata\n got %v\nwant %v", s.name, g, w)
		}
		for k := range eventbus.MetadataFromMD(got) {
			if eventbus.ReservedMetadataKey(k) {
				t.Errorf("%s: reserved key %q in the event's metadata", s.name, k)
			}
		}
		wc, wok := ConsentOf(want, consentField)
		c2 := &Call{}
		if wantOK {
			c2.SetMetadata(want)
			if wok {
				c2.SetConsent(wc)
			}
		}
		if !reflect.DeepEqual(c.consent, c2.consent) {
			t.Errorf("%s: consent %v, the copy's %v", s.name, deref(c.consent), deref(c2.consent))
		}
		inPlace := got != nil && reflect.ValueOf(got).UnsafePointer() == reflect.ValueOf(reqstate.AttachedMD(s.ctx)).UnsafePointer()
		if inPlace != s.inPlace {
			t.Errorf("%s: read in place %v, want %v", s.name, inPlace, s.inPlace)
		}
	}
}

func deref(b *bool) string {
	if b == nil {
		return "<nil>"
	}
	return fmt.Sprint(*b)
}

// sameMD: the same keys with the same values (a key without values equals
// an empty list: the copy makes one of the other).
func sameMD(a, b metadata.MD) bool {
	if len(a) != len(b) {
		return false
	}
	for k, va := range a {
		vb, ok := b[k]
		if !ok || !slices.Equal(va, vb) {
			return false
		}
	}
	return true
}

// TestStartEdge_EventSameAsTheCopy: a StartEdge call's event carries what
// it carried when the incoming metadata was copied as the call began — the
// handler's own metadata when it handed some over, the incoming metadata
// otherwise — and the same trace.
func TestStartEdge_EventSameAsTheCopy(t *testing.T) {
	yes := true
	incoming := []metadata.MD{
		nil,
		{},
		{"x-w17-user": {authResp("u-1", &yes)}, "traceparent": {"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"}, "authorization": {"Bearer s"}, "w17-language": {"de", "cs"}},
		{"Traceparent": {"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"}, "X-Custom": {"c"}, "w17-origins": {"rest,evil"}},
		{"traceparent": {"garbage"}, "x-request-id": {"r"}},
	}
	for i, in := range incoming {
		for _, handed := range []metadata.MD{nil, {"x-w17-user": {authResp("u-9", nil)}, "w17-label-org": {"o"}}} {
			r, q := allocRecorder()
			ctx := context.Background()
			if in != nil {
				ctx = metadata.NewIncomingContext(ctx, in)
			}
			copied, _ := metadata.FromIncomingContext(ctx)
			cctx, end, err := r.StartEdge(ctx, EdgeStart{Origin: OriginRPC})
			if err != nil {
				t.Fatal(err)
			}
			if handed != nil {
				CallFrom(cctx).SetMetadata(handed)
			}
			// A handler's own incoming metadata changes nothing: the
			// event is the call's as it arrived.
			_ = metadata.NewIncomingContext(cctx, metadata.MD{"x-w17-user": {"shadow"}})
			end()
			p := <-q.items
			q.release()
			ev := proto.Clone(r.event(p, true)).(*syseventspb.SystemEvent)
			want := copied
			if handed != nil {
				want = handed
			}
			if g, w := ev.GetMetadata(), eventbus.MetadataFromMD(want); !reflect.DeepEqual(g, w) && !(len(g) == 0 && len(w) == 0) {
				t.Errorf("incoming %d, handed %v: event metadata\n got %v\nwant %v", i, handed != nil, g, w)
			}
			// A call's trace: the incoming one's trace and parent, else a
			// new root (a new trace id each time: only its shape compares).
			wt := callTrace(copied)
			if wt.IsRoot() {
				if len(ev.GetParentSpanId()) != 0 || len(ev.GetTraceId()) != 16 {
					t.Errorf("incoming %d: trace %x parent %x, want a new root", i, ev.GetTraceId(), ev.GetParentSpanId())
				}
			} else if !slices.Equal(ev.GetTraceId(), wt.TraceID[:]) || !slices.Equal(ev.GetParentSpanId(), wt.ParentSpanID[:]) {
				t.Errorf("incoming %d: trace %x parent %x, want %x parent %x", i, ev.GetTraceId(), ev.GetParentSpanId(), wt.TraceID, wt.ParentSpanID)
			}
			if len(ev.GetChain()) != 0 {
				t.Errorf("incoming %d: an edge starts the chain, got %v", i, ev.GetChain())
			}
		}
	}
}

// oldGRPCClient is GRPCClient over a copy of the incoming metadata.
func oldGRPCClient(ctx context.Context, trusted []netip.Prefix) (ip, userAgent string) {
	md, _ := metadata.FromIncomingContext(ctx)
	if vs := md.Get("user-agent"); len(vs) > 0 {
		userAgent = vs[0]
	}
	p, ok := peer.FromContext(ctx)
	if !ok || p.Addr == nil {
		return "", userAgent
	}
	host, _, err := net.SplitHostPort(p.Addr.String())
	if err != nil {
		host = p.Addr.String()
	}
	addr, err := netip.ParseAddr(host)
	if err != nil {
		return "", userAgent
	}
	if got := ratelimit.ClientIP(addr, md.Get("x-forwarded-for"), trusted); got.IsValid() {
		return got.Unmap().String(), userAgent
	}
	return "", userAgent
}

func TestGRPCClient_SameAsTheCopy(t *testing.T) {
	trusted := []netip.Prefix{netip.MustParsePrefix("10.0.0.0/8")}
	peers := []*peer.Peer{nil, {Addr: &net.TCPAddr{IP: net.ParseIP("10.1.2.3"), Port: 5}}, {Addr: &net.TCPAddr{IP: net.ParseIP("203.0.113.9"), Port: 5}}}
	mds := []metadata.MD{
		nil,
		{"user-agent": {"ua/1", "ua/2"}, "x-forwarded-for": {"198.51.100.1, 10.0.0.7", "10.0.0.8"}},
		{"User-Agent": {"UA"}, "X-Forwarded-For": {"198.51.100.2"}},
		{"user-agent": {}, "x-forwarded-for": {""}},
	}
	for i, md := range mds {
		for j, p := range peers {
			ctx := context.Background()
			if md != nil {
				ctx = metadata.NewIncomingContext(ctx, md)
			}
			if p != nil {
				ctx = peer.NewContext(ctx, p)
			}
			gi, gu := GRPCClient(ctx, trusted)
			wi, wu := oldGRPCClient(ctx, trusted)
			if gi != wi || gu != wu {
				t.Errorf("md %d peer %d: (%q, %q), the copy's (%q, %q)", i, j, gi, gu, wi, wu)
			}
		}
	}
}

// oldIncomingChain is incomingChain as it split the value.
func oldIncomingChain(md metadata.MD) []string {
	vs := md.Get(OriginsKey)
	if len(vs) == 0 || vs[0] == "" {
		return nil
	}
	var out []string
	for _, o := range strings.Split(vs[0], ",") {
		if len(out) == MaxChain || !validOrigin(o) {
			break
		}
		out = append(out, o)
	}
	return out
}

func TestIncomingChain_SameAsTheSplit(t *testing.T) {
	long := strings.Repeat("a,", 40) + "a"
	for _, v := range []string{"", ",", "rest", "rest,business", "rest,,business", ",rest", "rest,", "REST,x", "rest,bü,x", "a-b_c,0", long, strings.Repeat("x", 33), "rest,business,storage,storage"} {
		md := metadata.MD{OriginsKey: {v, "second"}}
		if got, want := incomingChain(md), oldIncomingChain(md); !reflect.DeepEqual(got, want) {
			t.Errorf("%q: %q, want %q", v, got, want)
		}
	}
	if got := incomingChain(nil); got != nil {
		t.Errorf("no metadata: %q", got)
	}
}

// TestWithTraceChain_ListsAreTheirOwn: the outgoing traceparent and chain
// share one backing array; an append to either, through grpc-go's API or
// on a copy, leaves the other as it was.
func TestWithTraceChain_ListsAreTheirOwn(t *testing.T) {
	tr := newTrace("")
	ctx := withTraceChain(context.Background(), tr, []string{"rest", "business"})
	md, _ := metadata.FromOutgoingContext(ctx)
	want := metadata.MD{TraceparentKey: {tr.Traceparent()}, OriginsKey: {"rest,business"}}
	if !sameMD(md, want) {
		t.Fatalf("outgoing %v, want %v", md, want)
	}
	ctx2 := metadata.AppendToOutgoingContext(ctx, TraceparentKey, "appended")
	md2, _ := metadata.FromOutgoingContext(ctx2)
	if !slices.Equal(md2[OriginsKey], []string{"rest,business"}) || !slices.Equal(md2[TraceparentKey], []string{tr.Traceparent(), "appended"}) {
		t.Errorf("after an append: %v", md2)
	}
	md[TraceparentKey] = append(md[TraceparentKey], "x")
	if again, _ := metadata.FromOutgoingContext(ctx); !sameMD(again, want) {
		t.Errorf("a copy's append reached the context: %v", again)
	}
}
