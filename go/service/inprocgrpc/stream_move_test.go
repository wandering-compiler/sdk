package inprocgrpc_test

import (
	"context"
	"fmt"
	"io"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/structpb"

	"github.com/wandering-compiler/sdk/go/service/inprocgrpc"
)

// The receiver of a stream message gets the bridge's clone moved into its own
// message, so it owns everything it received: a handler that reuses ONE
// message across its Sends — writing into it while the caller is still
// changing what it got — races with nothing (run with -race) and never shows
// through. Each received message is exactly the one sent at that point.
func TestStream_ReceivedMessagesAreTheCallersAlone(t *testing.T) {
	const n = 50
	conn := inprocgrpc.New()
	conn.RegisterService(&grpc.ServiceDesc{
		ServiceName: "probe.Reuse",
		HandlerType: (*any)(nil),
		Streams: []grpc.StreamDesc{{
			StreamName:    "Rows",
			ServerStreams: true,
			Handler: func(_ any, stream grpc.ServerStream) error {
				msg := &structpb.ListValue{Values: []*structpb.Value{structpb.NewStringValue(""), structpb.NewStructValue(&structpb.Struct{Fields: map[string]*structpb.Value{}})}}
				for i := 0; i < n; i++ {
					// The handler writes into the SAME nested values every time.
					msg.Values[0].Kind = &structpb.Value_StringValue{StringValue: fmt.Sprint(i)}
					msg.Values[1].GetStructValue().Fields["i"] = structpb.NewNumberValue(float64(i))
					if err := stream.SendMsg(msg); err != nil {
						return err
					}
				}
				return nil
			},
		}},
	}, struct{}{})

	stream, err := conn.NewStream(context.Background(),
		&grpc.StreamDesc{StreamName: "Rows", ServerStreams: true}, "/probe.Reuse/Rows")
	if err != nil {
		t.Fatal(err)
	}
	if err := stream.CloseSend(); err != nil {
		t.Fatal(err)
	}
	var got []*structpb.ListValue
	for {
		m := new(structpb.ListValue)
		if err := stream.RecvMsg(m); err == io.EOF {
			break
		} else if err != nil {
			t.Fatal(err)
		}
		// The caller changes what it received while the handler goes on.
		m.Values[1].GetStructValue().Fields["seen"] = structpb.NewBoolValue(true)
		m.Values[0].Kind = &structpb.Value_StringValue{StringValue: m.Values[0].GetStringValue() + "!"}
		got = append(got, m)
	}
	if len(got) != n {
		t.Fatalf("received %d messages, want %d", len(got), n)
	}
	for i, m := range got {
		if s := m.Values[0].GetStringValue(); s != fmt.Sprint(i)+"!" {
			t.Errorf("message %d: %q", i, s)
		}
		if f := m.Values[1].GetStructValue().Fields["i"].GetNumberValue(); f != float64(i) {
			t.Errorf("message %d: i = %v", i, f)
		}
	}
}
