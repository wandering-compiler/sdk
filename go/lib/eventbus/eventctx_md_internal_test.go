package eventbus

import (
	"context"
	"reflect"
	"strings"
	"testing"

	"google.golang.org/grpc/metadata"

	"github.com/wandering-compiler/sdk/go/internal/callmeta/callmetatest"
	"github.com/wandering-compiler/sdk/go/lib/principal"
)

// oldIsCredentialKey is isCredentialKey as it was (sdk 0d16588).
func oldIsCredentialKey(k string) bool {
	k = strings.TrimPrefix(strings.ToLower(strings.TrimSpace(k)), grpcGatewayHeaderPrefix)
	if credentialHeaders[k] {
		return true
	}
	if principal.IsGatewayOwnedKey(k) {
		return false
	}
	segs := strings.FieldsFunc(k, func(r rune) bool { return r == '-' || r == '_' || r == '.' })
	for i, seg := range segs {
		if credentialNameSegments[seg] {
			return true
		}
		if seg == "api" && i+1 < len(segs) && segs[i+1] == "key" {
			return true
		}
	}
	return false
}

func TestIsCredentialKey_SameVerdicts(t *testing.T) {
	for _, k := range []string{
		"", "-", "--", "x-api-key", "X-Api-Key", "x_api.key", "api-key", "apikey", "x-author-id", "x-keyboard-layout",
		"x-auth-token", "grpcgateway-cookie", " Authorization ", "x-w17-user", "x-w17-scope-token", "x-w17-credential",
		"w17-label-secret", "traceparent", "x-request-id", "user-agent", "x--key--", ".key.", "a.b_c-d", "x-pass",
		"x-é-token", "x-tökén", "dpop", "x-hub-signature", "w17-language",
	} {
		if got, want := isCredentialKey(k), oldIsCredentialKey(k); got != want {
			t.Errorf("isCredentialKey(%q) = %v, want %v", k, got, want)
		}
	}
}

func FuzzIsCredentialKey(f *testing.F) {
	f.Add("x-api-key")
	f.Add("a.b_c-d")
	f.Fuzz(func(t *testing.T, k string) {
		if got, want := isCredentialKey(k), oldIsCredentialKey(k); got != want {
			t.Fatalf("isCredentialKey(%q) = %v, want %v", k, got, want)
		}
	})
}

// MetadataFromMD answers what MetadataFromContext answers for the same
// metadata arriving on a call.
func TestMetadataFromMD_SameAsFromContext(t *testing.T) {
	for _, md := range []metadata.MD{
		nil, {},
		{"x-w17-user": {"u1", "u2"}, "w17-language": {"cs", "", "en", " "}, "authorization": {"Bearer x"}, "w17-tx-id": {"t"}, "x-request-id": {"r"}, "empty": {}},
		{"X-W17-User": {"u"}, "W17-Label-Org": {"o"}, "x-api-key": {"k"}},
	} {
		want := MetadataFromContext(callmetatest.NewIncomingContext(context.Background(), md))
		got := MetadataFromMD(md)
		if !reflect.DeepEqual(got, want) {
			t.Errorf("MetadataFromMD(%v) = %v, want %v", md, got, want)
		}
	}
}
