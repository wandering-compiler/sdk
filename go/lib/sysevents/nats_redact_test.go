package sysevents_test

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/bufbuild/protocompile"
	natsserver "github.com/nats-io/nats-server/v2/test"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/dynamicpb"

	"github.com/wandering-compiler/sdk/go/lib/eventbus"
	"github.com/wandering-compiler/sdk/go/lib/redact"
	"github.com/wandering-compiler/sdk/go/lib/restgw"
	"github.com/wandering-compiler/sdk/go/lib/sysevents"
	syseventspb "github.com/wandering-compiler/sdk/go/pb/w17/sysevents"
)

// An API token API as a project declares it: the minted token is shown to
// its caller once and is `sensitive` — the plan its generated code registers
// leaves it out.
const apiTokenProto = `
syntax = "proto3";
package sysevlive;
message CreateApiTokenReq { string name = 1; }
message CreateApiTokenRes { string id = 1; string token = 2; }
`

// The whole path on an embedded NATS JetStream: an API token minted through
// a storage tier's unary call and through a REST edge that answers it as
// protobuf (restgw.WriteResponse). The client gets the token; the
// w17-system stream never holds it — every message the broker kept is
// searched for it — while the events carry everything else.
func TestStreamSink_EmbeddedNATS_TokenNeverStored(t *testing.T) {
	if testing.Short() {
		t.Skip("embedded NATS")
	}
	c := protocompile.Compiler{Resolver: protocompile.WithStandardImports(&protocompile.SourceResolver{
		Accessor: protocompile.SourceAccessorFromMap(map[string]string{"sysevlive.proto": apiTokenProto}),
	})}
	files, err := c.Compile(context.Background(), "sysevlive.proto")
	if err != nil {
		t.Fatal(err)
	}
	reqD, resD := files[0].Messages().ByName("CreateApiTokenReq"), files[0].Messages().ByName("CreateApiTokenRes")
	redact.Register(map[string]redact.Plan{
		"sysevlive.CreateApiTokenReq": {},
		"sysevlive.CreateApiTokenRes": {Skip: []protowire.Number{2}},
	})
	const token = "w17t_live_6f1c0e9a4b7d2c3e8f5a1b0c9d7e6f5a"
	req := dynamicpb.NewMessage(reqD)
	req.Set(reqD.Fields().ByName("name"), protoreflect.ValueOfString("ci-deploy"))
	res := dynamicpb.NewMessage(resD)
	res.Set(resD.Fields().ByName("id"), protoreflect.ValueOfString("tok-1"))
	res.Set(resD.Fields().ByName("token"), protoreflect.ValueOfString(token))

	opts := natsserver.DefaultTestOptions
	opts.Port = -1
	opts.JetStream = true
	opts.StoreDir = t.TempDir()
	srv := natsserver.RunServer(&opts)
	t.Cleanup(srv.Shutdown)
	ctx := context.Background()
	bus, err := eventbus.OpenDurable(eventbus.NatsBusOptions{DSN: srv.ClientURL(), DurablePrefix: "app-sysevents", Domain: "app",
		Retention: eventbus.StreamRetention{MaxAge: time.Hour}})
	if err != nil {
		t.Fatal(err)
	}
	r := sysevents.New(sysevents.Config{Service: "app-gateway", Instance: "i1", Sink: sysevents.StreamSink{Dispatcher: bus},
		BatchWait: 20 * time.Millisecond})

	const method = "/sysevlive.ApiTokens/Create"
	if _, err := r.UnaryServerInterceptor()(ctx, req, &grpc.UnaryServerInfo{FullMethod: method},
		func(context.Context, any) (any, error) { return res, nil }); err != nil {
		t.Fatal(err)
	}
	m := &sysevents.Method{FullMethod: method, Route: "/api/v1/tokens", Response: true, Purposes: []sysevents.Purpose{sysevents.PurposeAudit}}
	h := r.HTTPMiddleware(sysevents.HTTPOptions{Origin: sysevents.OriginREST})(http.HandlerFunc(func(w http.ResponseWriter, hr *http.Request) {
		call := sysevents.CallFrom(hr.Context())
		call.Describe(m)
		call.SetRequest(req)
		call.SetResult(res, nil)
		restgw.WriteResponse(w, http.StatusOK, res, hr)
	}))
	hreq := httptest.NewRequest(http.MethodPost, "/api/v1/tokens", nil)
	hreq.Header.Set("Accept", restgw.MIMEProtobuf)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, hreq)
	if !bytes.Contains(w.Body.Bytes(), []byte(token)) {
		t.Fatalf("the client did not get its token: %q", w.Body.Bytes())
	}
	if err := r.Close(ctx); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := bus.Close(ctx); err != nil {
		t.Fatal(err)
	}

	nc, err := nats.Connect(srv.ClientURL())
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatal(err)
	}
	stream, err := js.Stream(ctx, sysevents.Channel)
	if err != nil {
		t.Fatalf("no %s stream: %v", sysevents.Channel, err)
	}
	info, err := stream.Info(ctx)
	if err != nil {
		t.Fatal(err)
	}
	cons, err := stream.OrderedConsumer(ctx, jetstream.OrderedConsumerConfig{})
	if err != nil {
		t.Fatal(err)
	}
	origins := map[string]bool{}
	for range info.State.Msgs {
		msg, err := cons.Next(jetstream.FetchMaxWait(2 * time.Second))
		if err != nil {
			t.Fatal(err)
		}
		if bytes.Contains(msg.Data(), []byte(token)) {
			t.Fatalf("the token is in the stream: %q", msg.Data())
		}
		for _, v := range msg.Headers() {
			for _, s := range v {
				if bytes.Contains([]byte(s), []byte(token)) {
					t.Fatal("the token is in a stream message's header")
				}
			}
		}
		var batch syseventspb.SystemEvents
		if err := proto.Unmarshal(msg.Data(), &batch); err != nil {
			t.Fatalf("not a SystemEvents batch: %v", err)
		}
		for _, e := range batch.GetEvents() {
			got := dynamicpb.NewMessage(resD)
			if err := proto.Unmarshal(e.GetResponse(), got); err != nil {
				t.Fatal(err)
			}
			if got.Get(resD.Fields().ByName("id")).String() != "tok-1" {
				t.Fatalf("%s: the response's id was not recorded: %v", e.GetOrigin(), got)
			}
			origins[e.GetOrigin()] = true
		}
	}
	if len(origins) != 2 || !origins[sysevents.OriginREST] {
		t.Fatalf("events of %v, want the unary call's and the REST edge's", origins)
	}
}
