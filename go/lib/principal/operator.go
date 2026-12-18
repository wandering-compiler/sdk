package principal

import (
	"context"
	"errors"
	"fmt"

	"google.golang.org/protobuf/proto"

	"github.com/wandering-compiler/sdk/go/internal/callmeta"
)

// ErrOperatorServedCall refuses [Operator] / [OperatorMint] on a context
// that serves a call: an operator tool's principal starts its own calls.
var ErrOperatorServedCall = errors.New("principal: an operator's principal is stamped on a context that serves no call")

// OperatorPrincipal is what an auth method answered for a credential an
// operator tool presented itself (the generated CLI's <PREFIX>_TOKEN).
type OperatorPrincipal struct {
	// Envelope is the auth method's answer, sent as the x-w17-user envelope.
	Envelope proto.Message
	// Scopes and Labels are the answer's data scopes and broadcast labels.
	// An empty value names nothing and is not sent.
	Scopes, Labels map[string]string
	// Device is the device key the token is bound to, as the caller
	// verified it against its own key: sent as the device id.
	Device string
	// RepeatDevice also sends Device as x-w17-dpop-jkt (the 0.1/0.2 shape).
	RepeatDevice bool
}

// Operator is ctx calling the tiers of THIS deployment as the principal its
// auth method resolved for the operator tool's own credential: the
// envelope, scopes, labels and device on the OUTGOING side, in place of
// any principal ctx carries, written as typed request metadata the SDK's
// serializer (and the in-process hop) delivers. The credential itself is
// never sent — tiers carry the verified principal, never a credential.
//
// It is the generated CLI's: an operator tool that dials the tiers
// directly (where they are reachable), so it stands where a gateway stands
// — the tiers believe what it stamps because only trusted peers reach
// them. A ctx that serves a call is refused ([ErrOperatorServedCall]): a
// handler acts for someone with [ActAs].
func Operator(ctx context.Context, p OperatorPrincipal) (context.Context, error) {
	if !callmeta.Incoming(ctx).Empty() {
		return ctx, ErrOperatorServedCall
	}
	if p.Envelope == nil {
		return ctx, errors.New("principal: Operator needs the auth method's answer")
	}
	raw, err := proto.Marshal(p.Envelope)
	if err != nil {
		return ctx, fmt.Errorf("principal: Operator: marshal envelope: %w", err)
	}
	user := ""
	if u, ok := p.Envelope.(UserIDMessage); ok {
		user = u.GetUserId()
	}
	b := callmeta.Outgoing(ctx).Edit().DropRelayed().SetPrincipal(callmeta.PrincipalFromBytes(raw))
	for name, v := range p.Scopes {
		if !isScopeName(name) {
			return ctx, fmt.Errorf("principal: Operator: %q is not a scope name", name)
		}
		if v == "" {
			continue
		}
		// One principal: UserID reads the user_id scope before the envelope.
		if name == "user_id" && user != "" && v != user {
			return ctx, fmt.Errorf("principal: Operator: scope user_id=%q disagrees with the envelope's user %q", v, user)
		}
		b.SetScope(name, v)
	}
	for name, v := range p.Labels {
		if !isScopeName(name) {
			return ctx, fmt.Errorf("principal: Operator: %q is not a label name", name)
		}
		if v != "" {
			b.SetLabel(name, v)
		}
	}
	if p.Device != "" {
		b.Set(callmeta.Device, p.Device)
		if p.RepeatDevice {
			b.Set(callmeta.DPoPJKT, p.Device)
		}
	}
	return callmeta.WithOutgoing(ctx, b.Meta()), nil
}

// OperatorMint is ctx whose calls carry jkt, the thumbprint of the device
// key a mint (a sign-in, a CLI token) binds what it issues to
// ([MintKeyMetadataKey]), and no principal: the operator tool's call
// before it holds a token. Refused on a ctx that serves a call and for an
// empty jkt.
func OperatorMint(ctx context.Context, jkt string) (context.Context, error) {
	if !callmeta.Incoming(ctx).Empty() {
		return ctx, ErrOperatorServedCall
	}
	if jkt == "" {
		return ctx, errors.New("principal: OperatorMint needs the key's thumbprint")
	}
	b := callmeta.Outgoing(ctx).Edit().DropRelayed().Set(callmeta.DPoPJKT, jkt)
	return callmeta.WithOutgoing(ctx, b.Meta()), nil
}
