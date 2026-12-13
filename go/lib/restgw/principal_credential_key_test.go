package restgw_test

import (
	"testing"

	"github.com/wandering-compiler/sdk/go/lib/principal"
	"github.com/wandering-compiler/sdk/go/lib/restgw"
)

// The auth method reads the URL credential through
// principal.AuthHeaders.Credential, which spells the key itself (lib/principal
// does not import lib/restgw): the two must name one entry.
func TestCredentialMetadataKey_IsWhatAuthHeadersReads(t *testing.T) {
	h := principal.AuthHeaders{restgw.CredentialMetadataKey: "tok"}
	if got := h.Credential(); got != "tok" {
		t.Fatalf("AuthHeaders.Credential under restgw.CredentialMetadataKey = %q, want tok", got)
	}
}
