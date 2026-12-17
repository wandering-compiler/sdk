package principal

import (
	"context"
	"encoding/base64"
	"testing"

	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/encoding/protowire"

	"github.com/wandering-compiler/sdk/go/internal/callmeta/callmetatest"
)

func TestCallerUserIDReadsField2(t *testing.T) {
	env := protowire.AppendTag(nil, 1, protowire.BytesType) // permission_ids, packed
	env = protowire.AppendBytes(env, []byte{1, 2})
	env = protowire.AppendTag(env, 2, protowire.BytesType)
	env = protowire.AppendString(env, "u-1")
	ctx := callmetatest.NewIncomingContext(context.Background(), metadata.Pairs(userMetadataKey, base64.StdEncoding.EncodeToString(env)))
	if got := CallerUserID(ctx); got != "u-1" {
		t.Fatalf("CallerUserID = %q", got)
	}
	for name, ctx := range map[string]context.Context{
		"no metadata":  context.Background(),
		"no envelope":  callmetatest.NewIncomingContext(context.Background(), metadata.Pairs("x", "y")),
		"not base64":   callmetatest.NewIncomingContext(context.Background(), metadata.Pairs(userMetadataKey, "%%%")),
		"not protobuf": callmetatest.NewIncomingContext(context.Background(), metadata.Pairs(userMetadataKey, base64.StdEncoding.EncodeToString([]byte{0xff, 0xff}))),
		"outgoing":     callmetatest.NewOutgoingContext(context.Background(), metadata.Pairs(userMetadataKey, base64.StdEncoding.EncodeToString(env))),
	} {
		if got := CallerUserID(ctx); got != "" {
			t.Errorf("%s: %q", name, got)
		}
	}
}

func TestCallerLabels(t *testing.T) {
	ctx := callmetatest.NewIncomingContext(context.Background(), metadata.Pairs(
		LabelKeyPrefix+"org_id", "o1", LabelKeyPrefix+"org_id", "o2", LabelKeyPrefix+"region", "eu", "x-w17-scope-org_id", "o1"))
	got := CallerLabels(ctx)
	if len(got) != 2 || got["org_id"] != "o1" || got["region"] != "eu" {
		t.Fatalf("CallerLabels = %v", got)
	}
	if CallerLabels(context.Background()) != nil {
		t.Fatal("no metadata: labels")
	}
}
