package reqmeta

import (
	"google.golang.org/protobuf/proto"

	"github.com/wandering-compiler/sdk/go/internal/callmeta"
)

// Principal is a verified caller: the marshalled auth response the auth
// method answered, parsed once (its user id, field 2). It is what a
// gateway's auth step (restgw.AuthFunc) answers, what its auth cache keeps,
// and what the call's metadata carries under x-w17-user (base64 of
// exactly these bytes on the wire).
//
// A Principal is IMMUTABLE by construction, not by convention: its fields
// are unexported strings, so no holder can write into the bytes another
// holder reads. That is what lets the auth cache hand the very same value
// to every concurrent request of a credential without copying it. Read it
// through [Principal.Raw] (the bytes as a string, shared, read-only by the
// language) or [Principal.Bytes] (a fresh copy, the caller's to keep or
// change). The zero value is "no principal" (OK reports false).
type Principal = callmeta.Principal

// PrincipalFromBytes is the principal for a marshalled auth response. It
// copies b, so the caller may reuse or change b afterwards. An empty b is
// the zero Principal (no principal).
func PrincipalFromBytes(b []byte) Principal { return callmeta.PrincipalFromBytes(b) }

// MarshalPrincipal is the principal for an auth response message: its
// proto.Marshal encoding, as the gateway has always put it on the wire. A
// message that marshals to nothing is the zero Principal.
func MarshalPrincipal(m proto.Message) (Principal, error) {
	b, err := proto.Marshal(m)
	if err != nil {
		return Principal{}, err
	}
	return callmeta.PrincipalFromBytes(b), nil
}
