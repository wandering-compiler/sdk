package wire

import (
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	w17pb "github.com/wandering-compiler/sdk/go/pb/w17"
)

// A client generated before 0.3 states neither kind nor per_call; both are
// read from the fields it did write.
func TestKindAndPerCall_ReadBothSpellings(t *testing.T) {
	for _, c := range []struct {
		name  string
		c     *w17pb.EgressClient
		kind  w17pb.EgressKind
		per   bool
		param string
	}{
		{"old openapi", &w17pb.EgressClient{}, w17pb.EgressKind_EGRESS_KIND_OPENAPI, false, ""},
		{"old soap", &w17pb.EgressClient{SoapVersion: "1.2"}, w17pb.EgressKind_EGRESS_KIND_SOAP, false, ""},
		{"old mail", &w17pb.EgressClient{Mail: true}, w17pb.EgressKind_EGRESS_KIND_MAIL, false, ""},
		{"old per call", &w17pb.EgressClient{PerCallCredential: true}, w17pb.EgressKind_EGRESS_KIND_OPENAPI, true, ""},
		{"old in path", &w17pb.EgressClient{PerCallCredential: true, CredentialPathParam: "token"}, w17pb.EgressKind_EGRESS_KIND_OPENAPI, true, "token"},
		{"new mail", &w17pb.EgressClient{Kind: w17pb.EgressKind_EGRESS_KIND_MAIL}, w17pb.EgressKind_EGRESS_KIND_MAIL, false, ""},
		{"new per call", &w17pb.EgressClient{Kind: w17pb.EgressKind_EGRESS_KIND_OPENAPI, PerCall: &w17pb.PerCallCredential{}}, w17pb.EgressKind_EGRESS_KIND_OPENAPI, true, ""},
		{"new in path", &w17pb.EgressClient{PerCall: &w17pb.PerCallCredential{PathParam: "token"}}, w17pb.EgressKind_EGRESS_KIND_OPENAPI, true, "token"},
	} {
		if got := Kind(c.c); got != c.kind {
			t.Errorf("%s: Kind = %v, want %v", c.name, got, c.kind)
		}
		if per, param := PerCall(c.c); per != c.per || param != c.param {
			t.Errorf("%s: PerCall = %v %q, want %v %q", c.name, per, param, c.per, c.param)
		}
		if err := CheckClient(c.c); err != nil {
			t.Errorf("%s: CheckClient = %v", c.name, err)
		}
	}
}

func TestCheckClient_RefusesAContradiction(t *testing.T) {
	for want, c := range map[string]*w17pb.EgressClient{
		"kind MAIL and carries a soap_version": {Kind: w17pb.EgressKind_EGRESS_KIND_MAIL, SoapVersion: "1.1"},
		"kind SOAP but names no soap_version":  {Kind: w17pb.EgressKind_EGRESS_KIND_SOAP},
		"kind OPENAPI and carries":             {Kind: w17pb.EgressKind_EGRESS_KIND_OPENAPI, Mail: true},
		"twice, differently":                   {PerCall: &w17pb.PerCallCredential{PathParam: "a"}, CredentialPathParam: "b"},
		"mail client with a per-call":          {Kind: w17pb.EgressKind_EGRESS_KIND_MAIL, PerCall: &w17pb.PerCallCredential{}},
	} {
		if err := CheckClient(proto.Clone(c).(*w17pb.EgressClient)); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%v: err = %v, want %q", c, err, want)
		}
	}
	// Both spellings agreeing is not a contradiction.
	if err := CheckClient(&w17pb.EgressClient{PerCall: &w17pb.PerCallCredential{PathParam: "a"}, PerCallCredential: true, CredentialPathParam: "a"}); err != nil {
		t.Errorf("agreeing spellings: %v", err)
	}
}
