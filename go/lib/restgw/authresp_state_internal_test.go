package restgw

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/structpb"

	"github.com/wandering-compiler/sdk/go/internal/callmeta/callmetatest"
	"github.com/wandering-compiler/sdk/go/internal/reqstate"
	"github.com/wandering-compiler/sdk/go/lib/principal"
	"github.com/wandering-compiler/sdk/go/lib/reqmd"
	"github.com/wandering-compiler/sdk/go/lib/reqmeta"
)

func newStruct() *structpb.Struct { return &structpb.Struct{} }

// authAnswer is a marshaled stand-in for an AuthResp: a device, a user and
// pad bytes of filler (a large pad keeps it out of the per-encoding memo,
// so every read of it would be a decode of its own).
func authAnswer(t testing.TB, user, device string, pad int) reqmeta.Principal {
	t.Helper()
	b, err := proto.Marshal(&structpb.Struct{Fields: map[string]*structpb.Value{
		"user":   structpb.NewStringValue(user),
		"device": structpb.NewStringValue(device),
		"pad":    structpb.NewStringValue(strings.Repeat("x", pad)),
	}})
	if err != nil {
		t.Fatal(err)
	}
	return reqmeta.PrincipalFromBytes(b)
}

// readers are what a request reads off its auth response: the edge's
// device, the handler's ACL gate and stamping, all through AuthRespOf.
func readAll(t testing.TB, ctx context.Context, data reqmeta.Principal) (device, user string) {
	t.Helper()
	for i := 0; i < 4; i++ {
		m, err := AuthRespOf(ctx, data, newStruct)
		if err != nil {
			t.Fatal(err)
		}
		device, user = m.GetFields()["device"].GetStringValue(), m.GetFields()["user"].GetStringValue()
	}
	return device, user
}

// One request decodes its answer once: the auth step decodes it, the edge,
// the gate and the stamping read that decode — also for an answer too large
// for the per-encoding memo, which used to be decoded by every reader.
func TestAuthRespOf_DecodesOncePerRequest(t *testing.T) {
	for _, pad := range []int{8, memoMaxBytes + 1} {
		for req := 0; req < 3; req++ {
			data := authAnswer(t, "u"+strconv.Itoa(req)+"-"+strconv.Itoa(pad), "jkt", pad)
			auth := DecodedAuth(func(context.Context, *http.Request) (reqmeta.Principal, error) { return data, nil }, newStruct)
			ctx := reqstate.With(context.Background(), &reqstate.State{})
			before := authRespDecodes.Load()
			got, err := auth(ctx, httptest.NewRequest(http.MethodGet, "/", nil))
			if err != nil {
				t.Fatal(err)
			}
			if device, _ := readAll(t, ctx, got); device != "jkt" {
				t.Fatalf("device %q", device)
			}
			if n := authRespDecodes.Load() - before; n != 1 {
				t.Fatalf("pad %d, request %d: %d decodes, want 1", pad, req, n)
			}
		}
	}
	// Without a state each reader decodes as before (the memo aside).
	data := authAnswer(t, "nostate", "jkt", memoMaxBytes+1)
	before := authRespDecodes.Load()
	readAll(t, context.Background(), data)
	if n := authRespDecodes.Load() - before; n != 4 {
		t.Fatalf("without a state: %d decodes, want 4", n)
	}
}

// The shared decode reads as a decode of its own: the same getters' values
// as proto.Unmarshal, and a failure that the readers still see.
func TestAuthRespOf_SameAnswersAsADecode(t *testing.T) {
	data := authAnswer(t, "same", "dev", 3)
	ctx := reqstate.With(context.Background(), &reqstate.State{})
	shared, err := AuthRespOf(ctx, data, newStruct)
	if err != nil {
		t.Fatal(err)
	}
	own := &structpb.Struct{}
	if err := proto.Unmarshal(data.Bytes(), own); err != nil {
		t.Fatal(err)
	}
	if !proto.Equal(shared, own) {
		t.Fatalf("shared %v, own %v", shared, own)
	}
	bad := reqmeta.PrincipalFromBytes([]byte{0xff})
	auth := DecodedAuth(func(context.Context, *http.Request) (reqmeta.Principal, error) { return bad, nil }, newStruct)
	if got, err := auth(ctx, httptest.NewRequest(http.MethodGet, "/", nil)); err != nil || got.Raw() != bad.Raw() {
		t.Fatalf("the step changed an undecodable answer: %v %v", got, err)
	}
	if _, err := AuthRespOf(ctx, bad, newStruct); err == nil {
		t.Fatal("an undecodable answer read as decoded")
	}
	// The state still answers the good bytes' decode for its readers.
	if m, _ := AuthRespOf(ctx, data, newStruct); m != shared {
		t.Fatal("the failed decode replaced the recorded one")
	}
}

// A new answer on the same request (a stream's re-auth) is decoded afresh
// and replaces the recorded one; the earlier bytes still read as theirs.
func TestAuthRespOf_NewAnswerIsDecodedAfresh(t *testing.T) {
	first := authAnswer(t, "before", "k1", memoMaxBytes+1)
	second := authAnswer(t, "after", "k2", memoMaxBytes+1)
	answer := first
	auth := DecodedAuth(func(context.Context, *http.Request) (reqmeta.Principal, error) { return answer, nil }, newStruct)
	ctx := reqstate.With(context.Background(), &reqstate.State{})
	r := httptest.NewRequest(http.MethodGet, "/", nil)
	d1, _ := auth(ctx, r)
	answer = second
	before := authRespDecodes.Load()
	d2, _ := auth(ctx, r)
	if n := authRespDecodes.Load() - before; n != 1 {
		t.Fatalf("the re-auth's answer: %d decodes, want 1", n)
	}
	if _, user := readAll(t, ctx, d2); user != "after" {
		t.Fatalf("the re-auth read %q", user)
	}
	if _, user := readAll(t, ctx, d1); user != "before" {
		t.Fatalf("the earlier bytes read %q", user)
	}
}

// The readers of the generated code read the shared message and never
// write it: a run of AuthRespOf's readers leaves it equal to a decode.
func TestAuthRespOf_ReadersDoNotMutate(t *testing.T) {
	data := authAnswer(t, "ro", "dev", 3)
	ctx := reqstate.With(context.Background(), &reqstate.State{})
	m, _ := AuthRespOf(ctx, data, newStruct)
	snapshot := proto.Clone(m)
	readAll(t, ctx, data)
	s := MDStamp{reqmd.NewBuilderOn(nil, 2)}
	s.Labels(map[string]string{"k": m.GetFields()["user"].GetStringValue()})
	if !proto.Equal(m, snapshot) {
		t.Fatal("a reader changed the shared message")
	}
}

// The stamp leaves what md.Set per key and AppendToOutgoingContext per
// scope and label left.
func TestMDStamp_SameMetadataAsSetAndAppend(t *testing.T) {
	scopes := map[string]string{"org_id": "o1", "user_id": "", "Mixed": "m"}
	labels := map[string]string{"org": "o1", "none": ""}
	user := reqmeta.PrincipalFromBytes([]byte{1, 2, 3})
	base := func() metadata.MD {
		return metadata.MD{"x-w17-scope-org_id": {"prop"}, "keep": {"k1", "k2"}, "x-w17-device": {"stale"}}
	}

	old := base()
	principal.SetDeviceID(old, "jkt")
	old.Set(principal.KindKey, principal.KindBearer)
	StampUserMetadata(old, user)
	ctx := callmetatest.NewOutgoingContext(context.Background(), old)
	for k, v := range scopes {
		ctx = callmetatest.AppendToOutgoingContext(ctx, scopeKeyPrefix+k, v)
	}
	for k, v := range labels {
		if v != "" {
			ctx = callmetatest.AppendToOutgoingContext(ctx, principal.LabelKeyPrefix+k, v)
		}
	}
	want, _ := callmetatest.FromOutgoingContext(ctx)

	s := MDStamp{reqmd.NewBuilderOn(base(), 3+len(scopes))}
	s.Device("jkt")
	s.Set(principal.KindKey, principal.KindBearer)
	s.User(user)
	s.Scopes(scopes)
	s.Labels(labels)
	got, _ := callmetatest.FromOutgoingContext(callmetatest.NewOutgoingContext(context.Background(), s.MD()))
	if len(got) != len(want) {
		t.Fatalf("keys: got %v, want %v", got, want)
	}
	for k, w := range want {
		g := got[k]
		if strings.Join(g, "\x00") != strings.Join(w, "\x00") || len(g) != len(w) {
			t.Fatalf("%s: got %q, want %q", k, g, w)
		}
	}
	// An empty device removes the key, as SetDeviceID does.
	s.Device("")
	if _, ok := s.MD()[principal.DeviceMetadataKey]; ok {
		t.Fatal("an empty device left the key")
	}
}

// An append to one carved list never writes into its neighbour's.
func TestMDStamp_ListsDoNotAlias(t *testing.T) {
	s := MDStamp{reqmd.NewBuilderOn(nil, 4)}
	s.Set("a", "1")
	s.Set("b", "2")
	s.Set("c", "3")
	s.MD()["a"] = append(s.MD()["a"], "x")
	if s.MD()["b"][0] != "2" || len(s.MD()["b"]) != 1 {
		t.Fatalf("b = %q", s.MD()["b"])
	}
	s.Append("b", "y")
	if s.MD()["c"][0] != "3" || strings.Join(s.MD()["b"], ",") != "2,y" {
		t.Fatalf("b = %q, c = %q", s.MD()["b"], s.MD()["c"])
	}
	// Past the backing, a further one is carved.
	for i := 0; i < 10; i++ {
		s.Set("k"+strconv.Itoa(i), strconv.Itoa(i))
	}
	for i := 0; i < 10; i++ {
		if v := s.MD()["k"+strconv.Itoa(i)]; len(v) != 1 || v[0] != strconv.Itoa(i) {
			t.Fatalf("k%d = %q", i, v)
		}
	}
}

// ScopeKey stays the verbatim concatenation, made once per name.
func TestScopeKey_MadeOnce(t *testing.T) {
	for _, name := range []string{"org_id", "Mixed", "org_id"} {
		if got := ScopeKey(name); got != scopeKeyPrefix+name {
			t.Fatalf("ScopeKey(%q) = %q", name, got)
		}
	}
	if n := testing.AllocsPerRun(100, func() { _ = ScopeKey("org_id") }); n != 0 && !raceEnabled {
		t.Fatalf("ScopeKey allocates %v per call", n)
	}
}

// What one authenticated request's auth reads and stamps allocate, pinned:
// the step's decode recorded (no allocation once the encoding is known),
// four readers served from the state, and the gateway's keys plus two
// scopes on one backing.
func TestAuthRespOf_AllocsPerRequest(t *testing.T) {
	if raceEnabled {
		t.Skip("the race detector's instrumentation allocates")
	}
	data := authAnswer(t, "alloc", "jkt", 8)
	auth := DecodedAuth(func(context.Context, *http.Request) (reqmeta.Principal, error) { return data, nil }, newStruct)
	r := httptest.NewRequest(http.MethodGet, "/", nil)
	st := &reqstate.State{}
	ctx := reqstate.With(context.Background(), st)
	scopes := map[string]string{"org_id": "o1", "user_id": "u1"}
	_, _ = auth(ctx, r) // the encoding's first decode, memoized
	_ = ScopeKey("org_id")
	pinAllocs(t, "decode once + 4 readers", 0, func() {
		st.Auth.Put("", nil)
		d, _ := auth(ctx, r)
		for i := 0; i < 4; i++ {
			_, _ = AuthRespOf(ctx, d, newStruct)
		}
	})
	md := metadata.MD{}
	pinAllocs(t, "stamp: device, kind, user, 2 scopes", 1, func() {
		clear(md)
		s := MDStamp{reqmd.NewBuilderOn(md, 3+len(scopes))}
		s.Device("jkt")
		s.Set(principal.KindKey, principal.KindBearer)
		s.User(data)
		s.Scopes(scopes)
	})
}

func pinAllocs(t *testing.T, what string, want float64, f func()) {
	t.Helper()
	if got := testing.AllocsPerRun(200, f); got != want {
		t.Errorf("%s: %v allocs, want %v", what, got, want)
	}
}
