package restgw

import (
	"context"
	"net/http"

	"google.golang.org/protobuf/proto"

	"github.com/wandering-compiler/sdk/go/internal/reqstate"
	"github.com/wandering-compiler/sdk/go/lib/reqmeta"
)

// One request reads its auth response in several places: the DPoP edge
// (the device the token is bound to), the handler's ACL gate, its step-up
// check, the scopes and labels it stamps on the backend call, the cursor
// key. Each used to decode the marshaled AuthResp on its own. Now the
// decode has one owner, AuthRespOf, and one place a request makes it: the
// auth step (DecodedAuth) that wraps the surface's AuthFunc, right where
// the bytes become known. The decoded message goes into the request's state
// (reqstate.State.Auth) beside the exact bytes it came from, and every later
// reader of the same bytes gets it from there.
//
// The rule every reader follows: the message is READ-ONLY. It is shared by
// the readers of one request, and — through DecodeAuthResp's per-encoding
// memo — by every request that presents the same bytes. Read it through its
// getters; never set a field on it, append to one of its lists, write into
// one of its maps, or hand it to code that does. A reader that needs to
// change it works on proto.Clone of it.
//
// The slot is keyed by the bytes, not by the request alone: a stream's
// re-auth probe, or a later auth call made with other headers (a fresh
// step-up answer), gets another answer, which replaces the decode; a reader
// still holding the earlier bytes does not match it and decodes those.

// AuthRespOf is p's auth response, decoded at most once per request: the
// decode the request's state holds for exactly these bytes, else
// DecodeAuthResp's (one decode per distinct encoding), recorded in the
// state for the request's later readers. Without a state (a custom server,
// a gRPC surface, a test) it is DecodeAuthResp. The message is read-only.
func AuthRespOf[T proto.Message](ctx context.Context, p reqmeta.Principal, newT func() T) (T, error) {
	st := reqstate.From(ctx)
	if st != nil {
		if m, ok := st.Auth.Get(p.Raw()); ok {
			if v, ok := m.(T); ok {
				return v, nil
			}
		}
	}
	v, err := DecodeAuthResp(p, newT)
	if err != nil {
		return v, err
	}
	if st != nil {
		st.Auth.Put(p.Raw(), v)
	}
	return v, nil
}

// DecodedAuth is the auth step: next, with every answer it accepts decoded
// once (AuthRespOf) into the request's state, so the edge, the gates and
// the stamping of that request read the decoded message instead of decoding
// the bytes again. An answer that does not decode is passed on as it is:
// the readers that need it refuse it, as they did when each decoded it.
func DecodedAuth[T proto.Message](next AuthFunc, newT func() T) AuthFunc {
	if next == nil {
		return nil
	}
	return func(ctx context.Context, r *http.Request) (reqmeta.Principal, error) {
		p, err := next(ctx, r)
		if err == nil && p.OK() {
			_, _ = AuthRespOf(ctx, p, newT)
		}
		return p, err
	}
}
