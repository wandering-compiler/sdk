package restgw_test

import (
	"context"
	"encoding/base64"
	"sync"
	"testing"

	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/structpb"

	"github.com/wandering-compiler/sdk/go/internal/callmeta/callmetatest"
	"github.com/wandering-compiler/sdk/go/lib/reqmeta"
	"github.com/wandering-compiler/sdk/go/lib/restgw"
)

// DecodeAuthResp answers what proto.Unmarshal answers, for each distinct
// encoding — never another encoding's message.
func TestDecodeAuthResp_PerEncoding(t *testing.T) {
	newS := func() *structpb.Struct { return &structpb.Struct{} }
	enc := func(k, v string) []byte {
		b, err := proto.Marshal(&structpb.Struct{Fields: map[string]*structpb.Value{k: structpb.NewStringValue(v)}})
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	a, b := enc("user", "a"), enc("user", "b")
	for i := 0; i < 3; i++ {
		for _, tc := range []struct {
			data []byte
			want string
		}{{a, "a"}, {b, "b"}} {
			got, err := restgw.DecodeAuthResp(reqmeta.PrincipalFromBytes(tc.data), newS)
			if err != nil {
				t.Fatal(err)
			}
			if v := got.GetFields()["user"].GetStringValue(); v != tc.want {
				t.Fatalf("decoded %q, want %q", v, tc.want)
			}
		}
	}
	if _, err := restgw.DecodeAuthResp(reqmeta.PrincipalFromBytes([]byte{0xff}), newS); err == nil {
		t.Fatal("a broken encoding decoded")
	}
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				if v, _ := restgw.DecodeAuthResp(reqmeta.PrincipalFromBytes(a), newS); v.GetFields()["user"].GetStringValue() != "a" {
					t.Error("wrong message")
					return
				}
			}
		}()
	}
	wg.Wait()
}

// SetUserMetadata and StampUserMetadata put the same x-w17-user value, and
// SetUserMetadata leaves the caller's metadata as it was.
func TestUserMetadata_StampAndSet(t *testing.T) {
	data := []byte{1, 2, 3, 250}
	base := callmetatest.NewOutgoingContext(context.Background(), metadata.Pairs("k", "v"))
	ctx := restgw.SetUserMetadata(base, reqmeta.PrincipalFromBytes(data))
	md, _ := callmetatest.FromOutgoingContext(ctx)
	want := base64.StdEncoding.EncodeToString(data)
	if got := md.Get("x-w17-user"); len(got) != 1 || got[0] != want {
		t.Fatalf("x-w17-user = %q, want %q", got, want)
	}
	if orig, _ := callmetatest.FromOutgoingContext(base); len(orig.Get("x-w17-user")) != 0 {
		t.Fatal("the caller's metadata changed")
	}
	stamped := metadata.MD{}
	restgw.StampUserMetadata(stamped, reqmeta.PrincipalFromBytes(data))
	if got := stamped.Get("x-w17-user"); len(got) != 1 || got[0] != want {
		t.Fatalf("stamped %q, want %q", got, want)
	}
	restgw.StampUserMetadata(stamped, reqmeta.Principal{})
	if len(stamped) != 1 {
		t.Fatal("empty user data stamped something")
	}
}
