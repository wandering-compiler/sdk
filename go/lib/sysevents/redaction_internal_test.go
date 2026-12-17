package sysevents

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/bufbuild/protocompile"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/dynamicpb"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/wandering-compiler/sdk/go/lib/redact"
	syseventspb "github.com/wandering-compiler/sdk/go/pb/w17/sysevents"
)

// A project's token API, as its generated code would register it: the
// sensitive fields (password, a oneof arm, a map, nested and repeated
// secrets, the minted token) are in the plans; Plain has nothing sensitive
// at all, Unplanned has no plan.
const secretProto = `
syntax = "proto3";
package sysevredact;

message Scope { string name = 1; string secret = 2; }
message CreateTokenReq {
  string name = 1;
  string password = 2;
  Scope scope = 3;
  repeated Scope scopes = 4;
  map<string, Scope> by_key = 5;
  map<string, string> labels = 6;
  oneof proof {
    string otp = 7;
    string hint = 8;
  }
  map<string, string> secrets = 9;
}
message CreateTokenRes { string id = 1; string token = 2; Scope scope = 3; }
message Row { string name = 1; }
message Plain { string id = 1; repeated Row rows = 2; map<string, Row> by_id = 3; }
message Unplanned { string value = 1; }
`

const tokenMethod = "/sysevredact.Tokens/Create"

// secret is the prefix of every sensitive value the tests set: no encoded
// batch may contain it.
const secret = "SECRET-"

var (
	secretOnce  sync.Once
	secretDescs map[string]protoreflect.MessageDescriptor
)

func secretTypes(t testing.TB) map[string]protoreflect.MessageDescriptor {
	t.Helper()
	secretOnce.Do(func() {
		c := protocompile.Compiler{Resolver: protocompile.WithStandardImports(&protocompile.SourceResolver{
			Accessor: protocompile.SourceAccessorFromMap(map[string]string{"sysevredact.proto": secretProto}),
		})}
		files, err := c.Compile(context.Background(), "sysevredact.proto")
		if err != nil {
			panic(err)
		}
		secretDescs = map[string]protoreflect.MessageDescriptor{}
		for i := 0; i < files[0].Messages().Len(); i++ {
			md := files[0].Messages().Get(i)
			secretDescs[string(md.Name())] = md
		}
		redact.Register(map[string]redact.Plan{
			"sysevredact.Scope":          {Skip: []protowire.Number{2}},
			"sysevredact.CreateTokenReq": {Skip: []protowire.Number{2, 7, 9}},
			"sysevredact.CreateTokenRes": {Skip: []protowire.Number{2}},
			"sysevredact.Row":            {},
			"sysevredact.Plain":          {},
		})
	})
	return secretDescs
}

func msg(d map[string]protoreflect.MessageDescriptor, name string, kv ...any) *dynamicpb.Message {
	m := dynamicpb.NewMessage(d[name])
	for i := 0; i < len(kv); i += 2 {
		fd := d[name].Fields().ByName(protoreflect.Name(kv[i].(string)))
		switch v := kv[i+1].(type) {
		case string:
			m.Set(fd, protoreflect.ValueOfString(v))
		case *dynamicpb.Message:
			m.Set(fd, protoreflect.ValueOfMessage(v))
		}
	}
	return m
}

// fullReq sets every sensitive field, at every depth and in every shape.
func fullReq(d map[string]protoreflect.MessageDescriptor) *dynamicpb.Message {
	m := msg(d, "CreateTokenReq", "name", "ci", "password", secret+"pw", "otp", secret+"otp",
		"scope", msg(d, "Scope", "name", "read", "secret", secret+"nested"))
	fs := d["CreateTokenReq"].Fields()
	l := m.Mutable(fs.ByName("scopes")).List()
	l.Append(protoreflect.ValueOfMessage(msg(d, "Scope", "name", "a", "secret", secret+"list")))
	l.Append(protoreflect.ValueOfMessage(msg(d, "Scope", "name", "b")))
	m.Mutable(fs.ByName("by_key")).Map().Set(protoreflect.ValueOfString("k").MapKey(),
		protoreflect.ValueOfMessage(msg(d, "Scope", "name", "c", "secret", secret+"mapvalue")))
	m.Mutable(fs.ByName("labels")).Map().Set(protoreflect.ValueOfString("env").MapKey(), protoreflect.ValueOfString("prod"))
	m.Mutable(fs.ByName("secrets")).Map().Set(protoreflect.ValueOfString("api").MapKey(), protoreflect.ValueOfString(secret+"mapfield"))
	return m
}

func fullRes(d map[string]protoreflect.MessageDescriptor) *dynamicpb.Message {
	return msg(d, "CreateTokenRes", "id", "tok-1", "token", secret+"token", "scope", msg(d, "Scope", "name", "read", "secret", secret+"res"))
}

// redacted is m's encoding through its plan, decoded: what an event must
// carry for m.
func redacted(t testing.TB, m proto.Message) proto.Message {
	t.Helper()
	b, _, err := redact.Default.Append(nil, m, 0)
	if err != nil {
		t.Fatal(err)
	}
	return decodeAs(t, m.ProtoReflect().Descriptor(), b)
}

func decodeAs(t testing.TB, md protoreflect.MessageDescriptor, b []byte) proto.Message {
	t.Helper()
	m := dynamicpb.NewMessage(md)
	if err := proto.Unmarshal(b, m); err != nil {
		t.Fatal(err)
	}
	return m
}

// streamed is everything a recorder wrote through a StreamSink: the batches
// as the broker got them, and their events. No batch may carry a secret.
func streamed(t *testing.T, d *lockedEncodedDispatcher) []*syseventspb.SystemEvent {
	t.Helper()
	var evs []*syseventspb.SystemEvent
	for _, raw := range d.all() {
		if bytes.Contains(raw, []byte(secret)) {
			t.Fatalf("a secret reached the stream: %q", raw)
		}
		var b syseventspb.SystemEvents
		if err := proto.Unmarshal(raw, &b); err != nil {
			t.Fatal(err)
		}
		evs = append(evs, b.GetEvents()...)
	}
	return evs
}

// Every path that records a body — a unary call, an HTTP edge's request and
// response, a StartEdge call's — writes it redacted: the stream never holds
// a secret, and each body decodes to what the plan lets through.
func TestRecord_NoSecretReachesTheStream(t *testing.T) {
	d := secretTypes(t)
	var disp lockedEncodedDispatcher
	r := New(Config{Service: "s", Origin: OriginStorage, Sink: StreamSink{Dispatcher: &disp}})
	req, res := fullReq(d), fullRes(d)
	if _, err := r.UnaryServerInterceptor()(context.Background(), req, &grpc.UnaryServerInfo{FullMethod: tokenMethod},
		func(context.Context, any) (any, error) { return res, nil }); err != nil {
		t.Fatal(err)
	}
	m := &Method{FullMethod: tokenMethod, Route: "/api/tokens", Response: true, Purposes: audit}
	h := r.HTTPMiddleware(HTTPOptions{Origin: OriginREST})(http.HandlerFunc(func(_ http.ResponseWriter, hr *http.Request) {
		c := CallFrom(hr.Context())
		c.Describe(m)
		c.SetRequest(req)
		c.SetResult(res, nil)
	}))
	h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/api/tokens", nil))
	ctx, end, err := r.StartEdge(context.Background(), EdgeStart{Origin: OriginMCP})
	if err != nil {
		t.Fatal(err)
	}
	c := CallFrom(ctx)
	c.Describe(m)
	c.SetRequest(req)
	c.SetResult(res, nil)
	end()
	closeOK(t, r)

	evs := streamed(t, &disp)
	if len(evs) != 3 {
		t.Fatalf("%d events, want 3", len(evs))
	}
	wantReq, wantRes := redacted(t, req), redacted(t, res)
	for _, ev := range evs {
		if got := decodeAs(t, d["CreateTokenReq"], ev.GetRequest()); !proto.Equal(got, wantReq) {
			t.Fatalf("%s: request %v, want %v", ev.GetOrigin(), got, wantReq)
		}
		if got := decodeAs(t, d["CreateTokenRes"], ev.GetResponse()); !proto.Equal(got, wantRes) {
			t.Fatalf("%s: response %v, want %v", ev.GetOrigin(), got, wantRes)
		}
	}
	// What is not sensitive is all there.
	got := decodeAs(t, d["CreateTokenReq"], evs[0].GetRequest()).ProtoReflect()
	fs := d["CreateTokenReq"].Fields()
	if got.Get(fs.ByName("name")).String() != "ci" || got.Get(fs.ByName("scopes")).List().Len() != 2 ||
		got.Get(fs.ByName("labels")).Map().Len() != 1 || got.Get(fs.ByName("by_key")).Map().Len() != 1 {
		t.Fatalf("the plain fields were not kept: %v", got)
	}
}

// Each shape on its own — the secret empty, only nested, only in a list,
// only in a oneof arm, only in a map — records exactly the plan's encoding.
func TestRecord_EachShapeIsTheRedactedEncoding(t *testing.T) {
	d := secretTypes(t)
	fs := d["CreateTokenReq"].Fields()
	shapes := map[string]*dynamicpb.Message{
		"empty":   msg(d, "CreateTokenReq", "name", "ci", "password", ""),
		"nested":  msg(d, "CreateTokenReq", "scope", msg(d, "Scope", "secret", secret+"n")),
		"oneof":   msg(d, "CreateTokenReq", "otp", secret+"o"),
		"oneof 2": msg(d, "CreateTokenReq", "hint", "plain"),
	}
	list := msg(d, "CreateTokenReq")
	list.Mutable(fs.ByName("scopes")).List().Append(protoreflect.ValueOfMessage(msg(d, "Scope", "secret", secret+"l")))
	shapes["list"] = list
	mp := msg(d, "CreateTokenReq")
	mp.Mutable(fs.ByName("by_key")).Map().Set(protoreflect.ValueOfString("k").MapKey(), protoreflect.ValueOfMessage(msg(d, "Scope", "secret", secret+"m")))
	mp.Mutable(fs.ByName("secrets")).Map().Set(protoreflect.ValueOfString("k").MapKey(), protoreflect.ValueOfString(secret+"f"))
	shapes["map"] = mp
	shapes["all"] = fullReq(d)
	for name, m := range shapes {
		b := record(m)
		if bytes.Contains(b, []byte(secret)) {
			t.Fatalf("%s: recorded a secret: %q", name, b)
		}
		if got, want := decodeAs(t, d["CreateTokenReq"], b), redacted(t, m); !proto.Equal(got, want) {
			t.Fatalf("%s: recorded %v, want %v", name, got, want)
		}
	}
}

// A message of a type without a plan is not recorded at all (deny by
// default), nor is anything that is not a message.
func TestRecord_UnplannedTypeRecordsNothing(t *testing.T) {
	d := secretTypes(t)
	for name, m := range map[string]any{
		"unplanned":         msg(d, "Unplanned", "value", secret+"u"),
		"unplanned wrapper": wrapperspb.Bool(true),
		"not a message":     "text",
		"nil":               nil,
		"typed nil":         (*wrapperspb.StringValue)(nil),
	} {
		if b := record(m); b != nil {
			t.Errorf("%s: recorded %q", name, b)
		}
	}
	var disp lockedEncodedDispatcher
	r := New(Config{Service: "s", Origin: OriginStorage, Sink: StreamSink{Dispatcher: &disp}})
	u := msg(d, "Unplanned", "value", secret+"u")
	if _, err := r.UnaryServerInterceptor()(context.Background(), u, &grpc.UnaryServerInfo{FullMethod: tokenMethod},
		func(context.Context, any) (any, error) { return u, nil }); err != nil {
		t.Fatal(err)
	}
	closeOK(t, r)
	evs := streamed(t, &disp)
	if len(evs) != 1 || evs[0].GetRequest() != nil || evs[0].GetResponse() != nil {
		t.Fatalf("an unplanned type was recorded: %v", evs)
	}
}

// body is m's encoding with its fields in reverse order: a valid encoding of
// m (a body as some encoder wrote it) whose bytes are not the plan's, so a
// test tells a body recorded as sent from one encoded again.
func body(t testing.TB, m proto.Message) []byte {
	t.Helper()
	// Field by field in reverse declaration order (Range's order is not
	// fixed): the plan's encoding is in declaration order.
	mr := m.ProtoReflect()
	fields := mr.Descriptor().Fields()
	var out []byte
	for i := fields.Len() - 1; i >= 0; i-- {
		fd := fields.Get(i)
		if !mr.Has(fd) {
			continue
		}
		one := mr.New()
		one.Set(fd, mr.Get(fd))
		b, err := proto.Marshal(one.Interface())
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, b...)
	}
	if got := decodeAs(t, m.ProtoReflect().Descriptor(), out); !proto.Equal(got, m) {
		t.Fatalf("the reordered body decodes to %v", got)
	}
	return out
}

// sentEvent records one HTTP call whose handler hands over resp (SetResult)
// and then sends sent with wire as its body (SetSentResponse), and returns
// the event as the stream got it.
func sentEvent(t *testing.T, m *Method, resp, sent proto.Message, wire []byte, finishFirst bool) *syseventspb.SystemEvent {
	t.Helper()
	var disp lockedEncodedDispatcher
	r := New(Config{Service: "s", Origin: OriginREST, Sink: StreamSink{Dispatcher: &disp}})
	h := r.HTTPMiddleware(HTTPOptions{Origin: OriginREST})(http.HandlerFunc(func(w http.ResponseWriter, hr *http.Request) {
		c := CallFrom(hr.Context())
		c.Describe(m)
		c.SetResult(resp, nil)
		if finishFirst {
			c.Finish(hr.Context(), http.StatusOK)
		}
		c.SetSentResponse(sent, wire)
		_, _ = w.Write(wire)
	}))
	h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/api/x", nil))
	closeOK(t, r)
	evs := streamed(t, &disp)
	if len(evs) != 1 {
		t.Fatalf("%d events", len(evs))
	}
	return evs[0]
}

// The body the edge sent is recorded as it is only when nothing in it is
// left out by the plan; in every case the event decodes to the plan's
// encoding of the message that was sent.
func TestSentResponse_Differential(t *testing.T) {
	d := secretTypes(t)
	m := &Method{FullMethod: tokenMethod, Response: true, Purposes: audit}
	plain := msg(d, "Plain", "id", "p-1")
	plain.Mutable(d["Plain"].Fields().ByName("rows")).List().Append(protoreflect.ValueOfMessage(msg(d, "Row", "name", "r")))
	plain.Mutable(d["Plain"].Fields().ByName("by_id")).Map().Set(protoreflect.ValueOfString("r").MapKey(), protoreflect.ValueOfMessage(msg(d, "Row", "name", "r")))
	cases := []struct {
		name   string
		sent   proto.Message
		reused bool
	}{
		{"a type with nothing sensitive", plain, true},
		{"its sensitive fields all empty", msg(d, "CreateTokenRes", "id", "tok-1", "token", "", "scope", msg(d, "Scope", "name", "read")), true},
		{"the token set", fullRes(d), false},
		{"only a nested secret set", msg(d, "CreateTokenRes", "id", "tok-1", "scope", msg(d, "Scope", "secret", secret+"n")), false},
	}
	for _, tc := range cases {
		wire := body(t, tc.sent)
		// SetResult handed over a message of the same type; the event
		// records the one that was sent.
		ev := sentEvent(t, m, dynamicpb.NewMessage(tc.sent.ProtoReflect().Descriptor()), tc.sent, wire, false)
		if bytes.Equal(record(tc.sent), wire) {
			t.Fatalf("%s: the plan's encoding is the body's bytes: reuse cannot be told", tc.name)
		}
		if reused := bytes.Equal(ev.GetResponse(), wire); reused != tc.reused {
			t.Errorf("%s: body reused %v, want %v", tc.name, reused, tc.reused)
		}
		if got, want := decodeAs(t, tc.sent.ProtoReflect().Descriptor(), ev.GetResponse()), redacted(t, tc.sent); !proto.Equal(got, want) {
			t.Errorf("%s: recorded %v, want %v", tc.name, got, want)
		}
	}
}

// A filtered body (restgw.WriteResponseFiltered: fields cleared on a copy)
// is what the client got, and what the event records — even a field the
// handler's own response carries.
func TestSentResponse_RecordsTheFilteredCopy(t *testing.T) {
	d := secretTypes(t)
	resp := msg(d, "Plain", "id", "p-1")
	resp.Mutable(d["Plain"].Fields().ByName("rows")).List().Append(protoreflect.ValueOfMessage(msg(d, "Row", "name", "r")))
	resp.Mutable(d["Plain"].Fields().ByName("by_id")).Map().Set(protoreflect.ValueOfString("x").MapKey(),
		protoreflect.ValueOfMessage(msg(d, "Row", "name", "internal-row")))
	sent := proto.Clone(resp).(*dynamicpb.Message)
	sent.Clear(d["Plain"].Fields().ByName("by_id"))
	wire := body(t, sent)
	if bytes.Equal(record(sent), wire) {
		t.Fatal("the plan's encoding is the body's bytes: reuse cannot be told")
	}
	ev := sentEvent(t, &Method{FullMethod: tokenMethod, Response: true, Purposes: audit}, resp, sent, wire, false)
	if !bytes.Equal(ev.GetResponse(), wire) || bytes.Contains(ev.GetResponse(), []byte("internal-row")) {
		t.Fatalf("recorded %q, want the filtered body %q", ev.GetResponse(), wire)
	}
}

// What SetSentResponse ignores: a call that does not record its response, a
// body of another type than the response, and a call recorded already (a
// sync call's Finish ran before the answer).
func TestSentResponse_Ignored(t *testing.T) {
	d := secretTypes(t)
	plain := msg(d, "Plain", "id", "p-1")
	wire, _ := proto.Marshal(plain)
	if ev := sentEvent(t, &Method{FullMethod: tokenMethod, Purposes: audit}, plain, plain, wire, false); ev.GetResponse() != nil {
		t.Errorf("a method that does not record its response recorded %q", ev.GetResponse())
	}
	res := msg(d, "CreateTokenRes", "id", "tok-1")
	if ev := sentEvent(t, &Method{FullMethod: tokenMethod, Response: true, Purposes: audit}, res, plain, wire, false); bytes.Equal(ev.GetResponse(), wire) {
		t.Error("a body of another type replaced the response")
	}
	sync := &Method{FullMethod: tokenMethod, Response: true, Sync: true, Purposes: audit}
	res2 := msg(d, "CreateTokenRes", "id", "tok-2")
	wire2, _ := proto.Marshal(msg(d, "CreateTokenRes", "id", "tok-sent"))
	ev := sentEvent(t, sync, res2, msg(d, "CreateTokenRes", "id", "tok-sent"), wire2, true)
	if got := decodeAs(t, d["CreateTokenRes"], ev.GetResponse()); !proto.Equal(got, redacted(t, res2)) {
		t.Errorf("a call recorded already changed: %v", got)
	}
}

// audit is a purpose for the edge calls whose bodies a test reads: an edge
// call without one records no body.
var audit = []Purpose{PurposeAudit}
