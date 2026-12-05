package wire

import (
	"fmt"

	w17pb "github.com/wandering-compiler/sdk/go/pb/w17"
)

// Kind is what the client speaks. A client generated before 0.3 states no
// kind; it is inferred the way it always was: `mail: true` is MAIL, a
// `soap_version` is SOAP, anything else OPENAPI.
func Kind(c *w17pb.EgressClient) w17pb.EgressKind {
	if k := c.GetKind(); k != w17pb.EgressKind_EGRESS_KIND_UNSPECIFIED {
		return k
	}
	switch {
	case c.GetMail():
		return w17pb.EgressKind_EGRESS_KIND_MAIL
	case c.GetSoapVersion() != "":
		return w17pb.EgressKind_EGRESS_KIND_SOAP
	default:
		return w17pb.EgressKind_EGRESS_KIND_OPENAPI
	}
}

// PerCall reports whether the client takes its credential with each call,
// and the path parameter it travels in ("" = where the DSN says). Both
// spellings are read: `per_call { path_param }` (0.3) and the fields before
// it, `per_call_credential` and `credential_path_param` (which implied it).
func PerCall(c *w17pb.EgressClient) (bool, string) {
	param := c.GetPerCall().GetPathParam()
	if param == "" {
		param = c.GetCredentialPathParam()
	}
	return c.GetPerCall() != nil || c.GetPerCallCredential() || param != "", param
}

// CheckClient refuses an option that contradicts itself: a stated kind the
// other fields disagree with, or the two spellings of the per-call
// credential naming different path parameters.
func CheckClient(c *w17pb.EgressClient) error {
	if c == nil {
		return nil
	}
	switch c.GetKind() {
	case w17pb.EgressKind_EGRESS_KIND_MAIL:
		if c.GetSoapVersion() != "" {
			return fmt.Errorf("(w17.egress_client) says kind MAIL and carries a soap_version — regenerate the client")
		}
	case w17pb.EgressKind_EGRESS_KIND_SOAP:
		if c.GetSoapVersion() == "" {
			return fmt.Errorf("(w17.egress_client) says kind SOAP but names no soap_version — regenerate the client")
		}
		if c.GetMail() {
			return fmt.Errorf("(w17.egress_client) says kind SOAP and mail: true — regenerate the client")
		}
	case w17pb.EgressKind_EGRESS_KIND_OPENAPI:
		if c.GetSoapVersion() != "" || c.GetMail() {
			return fmt.Errorf("(w17.egress_client) says kind OPENAPI and carries soap_version or mail — regenerate the client")
		}
	}
	if pc := c.GetPerCall(); pc != nil {
		if old := c.GetCredentialPathParam(); old != "" && pc.GetPathParam() != old {
			return fmt.Errorf("(w17.egress_client) names the credential's path parameter twice, differently: per_call.path_param %q and credential_path_param %q — regenerate the client", pc.GetPathParam(), old)
		}
	}
	if perCall, _ := PerCall(c); perCall && Kind(c) == w17pb.EgressKind_EGRESS_KIND_MAIL {
		return fmt.Errorf("(w17.egress_client) is a mail client with a per-call credential, which a mail client cannot take — regenerate the client")
	}
	return nil
}
