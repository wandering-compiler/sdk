package reqmd

import (
	"context"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"

	"google.golang.org/grpc/metadata"

	"github.com/wandering-compiler/sdk/go/core/tracectx"
	"github.com/wandering-compiler/sdk/go/internal/callchain"
	"github.com/wandering-compiler/sdk/go/internal/callmeta/callmetatest"
	"github.com/wandering-compiler/sdk/go/internal/reqstate"
)

// onCtx is a request context that passed Middleware.
func onCtx(t *testing.T) (context.Context, *reqstate.State) {
	t.Helper()
	var ctx context.Context
	Middleware(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) { ctx = r.Context() })).
		ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/", nil))
	return ctx, reqstate.From(ctx)
}

func TestWritersNeedTheMiddleware(t *testing.T) {
	ctx := reqstate.With(context.Background(), &reqstate.State{})
	if On(ctx) || Set(ctx, "k", "v") || Append(ctx, "k", "v") || AppendPairs(ctx, "k", "v") || Delete(ctx, "k") {
		t.Fatal("a request without the middleware wrote its state")
	}
	if On(context.Background()) || Set(context.Background(), "k", "v") {
		t.Fatal("a context without a state wrote one")
	}
	on, st := onCtx(t)
	if !On(on) {
		t.Fatal("the middleware did not turn the library on")
	}
	// A context a build was attached to carries the request's metadata:
	// the writers leave it alone (the caller writes the context).
	b := NewBuilder(on, 0)
	built := b.Attach(on)
	if On(built) || Set(built, "k", "v") || len(st.MD) != 0 {
		t.Fatal("a built context still wrote the state")
	}
}

func TestWritesAndView(t *testing.T) {
	ctx, st := onCtx(t)
	Append(ctx, "X-A", "1")                // lower-cased
	AppendPairs(ctx, "b", "2", "x-a", "3") // after
	Set(ctx, "c", "4")                     // replaces nothing
	Set(ctx, "b", "5")                     // replaces b's values, last
	Append(ctx, "d", " ")                  // blank
	if want := []string{"x-a", "1", "x-a", "3", "c", "4", "b", "5", "d", " "}; !reflect.DeepEqual(st.MD, want) {
		t.Fatalf("pairs: %q", st.MD)
	}
	Delete(ctx, "C")
	if Has(ctx, "c") || !Has(ctx, "X-A") || Last(ctx, "x-a") != "3" || Last(ctx, "d") != "" || Last(ctx, "zz") != "" {
		t.Fatal("view")
	}
	if got := Get(ctx, "x-a"); !reflect.DeepEqual(got, []string{"1", "3"}) {
		t.Fatalf("Get: %q", got)
	}
	// The context's own outgoing metadata comes after the request's.
	ctx2 := callmetatest.AppendToOutgoingContext(ctx, "x-a", "9", "e", "6")
	if got := Get(ctx2, "x-a"); !reflect.DeepEqual(got, []string{"1", "3", "9"}) || Last(ctx2, "x-a") != "9" || !Has(ctx2, "e") {
		t.Fatalf("Get over the context: %q", got)
	}
	if n := testing.AllocsPerRun(100, func() {
		Set(ctx, "w", "1")
		Append(ctx, "w", "2")
		Delete(ctx, "w")
		_ = Has(ctx, "x-a")
		_ = Last(ctx, "x-a")
	}); n != 0 {
		t.Fatalf("writes and reads allocate: %v", n)
	}
}

// The build: the request's pairs grouped by key in their order, the
// context's metadata after them, the call-scoped keys from the call's
// context — exactly sized, never writing into the context's metadata.
func TestBuild(t *testing.T) {
	ctx, st := onCtx(t)
	AppendPairs(ctx, "a", "1", "b", "2", "a", "3", "traceparent", "00-client")
	parent := tracectx.New("")
	ctx = callchain.With(tracectx.NewContext(ctx, parent), []string{"rest"})
	ctx = callmetatest.AppendToOutgoingContext(ctx, "a", "x", "z", "y")
	b := NewBuilder(ctx, 2)
	b.Set("u", "1")
	b.Append("a", "4")
	want := metadata.MD{
		"a":           {"1", "3", "x", "4"},
		"b":           {"2"},
		"z":           {"y"},
		"traceparent": {parent.Traceparent()},
		"w17-origins": {"rest"},
		"u":           {"1"},
	}
	if !reflect.DeepEqual(b.MD(), want) {
		t.Fatalf("built %v, want %v", b.MD(), want)
	}
	if md, _ := callmetatest.FromOutgoingContext(ctx); !reflect.DeepEqual(md, metadata.MD{"a": {"x"}, "z": {"y"}}) {
		t.Fatalf("the build changed the context's metadata: %v", md)
	}
	// Every slice carved from the backing array is capped: appending to one
	// never writes another's ("a" was appended to: its own copy).
	for k, v := range b.MD() {
		if k != "a" && cap(v) != len(v) {
			t.Fatalf("%s: uncapped %d/%d", k, len(v), cap(v))
		}
	}
	got := b.Attach(ctx)
	if reqstate.Pending(got) != nil || On(got) {
		t.Fatal("the attached context still reports the request's metadata pending")
	}
	if again := Outgoing(got); again != got {
		t.Fatal("a second build over a built context")
	}
	if md, _ := Metadata(got); !reflect.DeepEqual(md, want) {
		t.Fatalf("Metadata over the built context: %v", md)
	}
	// A context made before the build still builds it.
	if reqstate.Pending(ctx) != st {
		t.Fatal("the pre-build context lost its pending metadata")
	}
	// A nested span names itself.
	child := parent.Child()
	nested := tracectx.NewContext(ctx, child)
	if Last(nested, "traceparent") != child.Traceparent() {
		t.Fatal("the view's traceparent is not the nested span's")
	}
	if md, _ := Metadata(nested); md.Get("traceparent")[0] != child.Traceparent() {
		t.Fatalf("a nested call: %v", md)
	}
}

// Exact sizing: the build of a request with no context metadata makes the
// map, one backing array and nothing else; the edge's trace is formatted
// once for every build.
func TestBuildAllocs(t *testing.T) {
	ctx, st := onCtx(t)
	AppendPairs(ctx, "a", "1", "b", "2", "c", "3", "a", "4")
	tr := tracectx.New("")
	st.EdgeTrace, st.EdgeTraceparent, st.EdgeTraceSet = tr, tr.Traceparent(), true
	ctx = callchain.With(tracectx.NewContext(ctx, tr), []string{"rest"})
	n := testing.AllocsPerRun(200, func() {
		b := NewBuilder(ctx, 3)
		b.Set("u", "1")
		b.Set("v", "2")
		b.Append("a", "5")
	})
	// The map (its header and one group) and the backing array; the
	// append to a key with values copies its slice (one more).
	if n > 4 {
		t.Fatalf("build: %v allocs", n)
	}
}

// A request that never passed the middleware keeps the deferred
// propagation layer's pairs in its state: every build puts them in front,
// and writes no call-scoped key (the edge wrote those on the context).
func TestBuildWithoutTheMiddleware(t *testing.T) {
	st := &reqstate.State{}
	st.MDAppendPairs("x-request-id", "r1")
	ctx := reqstate.With(context.Background(), st)
	ctx = tracectx.NewContext(ctx, tracectx.New(""))
	ctx = callmetatest.AppendToOutgoingContext(ctx, "x-request-id", "r2")
	md, ok := Metadata(ctx)
	if !ok || !reflect.DeepEqual(md, metadata.MD{"x-request-id": {"r1", "r2"}}) {
		t.Fatalf("built %v", md)
	}
	// Nothing pending, nothing on the context: no metadata, and Attach
	// leaves the context alone.
	plain := context.Background()
	b := NewBuilder(plain, 1)
	if got := b.Attach(plain); got != plain {
		t.Fatal("attached an empty build")
	}
	if _, ok := Metadata(plain); ok {
		t.Fatal("metadata out of nothing")
	}
}

// AttachCopy: the context it returns carries the build so far and is
// marked built; what the builder adds after it (a Set, an Append to a key
// the copy has, a Delete) reaches the final Attach and never the copy.
func TestAttachCopy(t *testing.T) {
	ctx, _ := onCtx(t)
	Append(ctx, "a", "1")
	b := NewBuilder(ctx, 3)
	b.Set("id", "u")
	early := b.AttachCopy(ctx)
	b.Append("a", "2")
	b.Set("id", "v")
	b.Set("s", "x")
	b.Delete("a")
	b.Append("a", "3")
	call := b.Attach(early)
	got, _ := callmetatest.FromOutgoingContext(early)
	if want := (metadata.MD{"a": {"1"}, "id": {"u"}}); !reflect.DeepEqual(got, want) {
		t.Fatalf("copy: %v", got)
	}
	if On(early) || On(call) {
		t.Fatal("a context carrying a build still writes the state")
	}
	got, _ = callmetatest.FromOutgoingContext(call)
	if want := (metadata.MD{"a": {"3"}, "id": {"v"}, "s": {"x"}}); !reflect.DeepEqual(got, want) {
		t.Fatalf("call: %v", got)
	}
}

// What Attach attaches is final: the builder's writes after it — Set,
// Append, Delete — never reach it, so a callee reading it by reference
// (service/inprocgrpc) never sees one; the builder keeps its writes and a
// second attach carries them.
func TestAttach_KeepsWhatItAttached(t *testing.T) {
	ctx, _ := onCtx(t)
	Set(ctx, "w17-language", "cs")
	b := NewBuilder(ctx, 4)
	b.Set("x-w17-user", "u")
	b.Append("w17-language", "de")
	call := b.Attach(ctx)
	type below struct{}
	if !reqstate.Built(context.WithValue(call, below{}, 1), b.st) {
		t.Error("a context derived from Attach's lost the mark")
	}
	before, _ := callmetatest.FromOutgoingContext(call)
	b.Set("x-w17-user", "other")
	b.Append("w17-language", "en")
	b.Delete("w17-language")
	b.Append("x-new", "1")
	if got, _ := callmetatest.FromOutgoingContext(call); !reflect.DeepEqual(got, before) {
		t.Errorf("the call's metadata changed: %v, was %v", got, before)
	}
	md := b.MD()
	if md.Get("x-w17-user")[0] != "other" || len(md.Get("w17-language")) != 0 || len(md.Get("x-new")) != 1 {
		t.Errorf("the builder lost its writes: %v", md)
	}
	again := b.Attach(context.Background())
	if got, _ := callmetatest.FromOutgoingContext(again); !reflect.DeepEqual(got, md) {
		t.Errorf("the second attach: %v", got)
	}
	if got, _ := callmetatest.FromOutgoingContext(call); !reflect.DeepEqual(got, before) {
		t.Error("the second attach changed the first")
	}
}
