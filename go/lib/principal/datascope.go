package principal

import (
	"context"

	"github.com/wandering-compiler/sdk/go/internal/callmeta"
)

// DataScopeMetadataKey carries the range of rows a request may see when it
// came in through an audience gateway (w17/audience.proto): one of the
// DataScope* values — the audience's
// default, or what the called method widens it to with `(w17.widen_scope)`.
//
// Gateway-owned like the rest of the `x-w17-` namespace: [SanitizeGatewayMD]
// strips a client's copy, and [ForwardToOutgoing] relays it, so a facade's
// calls into storage carry the range of the request that made them. Storage
// reads it to pick which of a model's data scopes apply. A request without it
// — every gateway that is not an audience's, every internal job — keeps
// today's behaviour: all of them apply.
const DataScopeMetadataKey = "x-w17-data-scope"

// The DataScopeMetadataKey values.
const (
	// DataScopeOwner applies every data scope of a model, the owner axis
	// included: the caller's own rows.
	DataScopeOwner = "owner"
	// DataScopeOrg applies the org-axis scopes only: the caller's
	// organization.
	DataScopeOrg = "org"
	// DataScopeAll is every organization's range, the admin surface's. Nothing
	// stamps it yet, and the generated storage guard does not lift the
	// organization scopes for it: under "all" a scoped method still requires
	// the caller's org-axis scopes and lifts only the owner axis, as under
	// "org". It fails closed until an admin stamper and the lift land
	// together.
	DataScopeAll = "all"
)

// DataScope returns the data range the incoming request carries, "" when it
// carries none (the request did not come through an audience gateway).
//
// An unknown value, an empty one, or several, is read as the narrowest
// range: the request did come through an audience gateway, and a caller
// asking which range applies gets the strictest one rather than "no
// audience". One rule (callmeta's Meta.DataScopeRange) for this reader,
// reqmeta's, and the generated storage guard, which reads it through
// reqmeta (report 01a280aa-0c94, item 5).
func DataScope(ctx context.Context) string {
	return callmeta.Incoming(ctx).DataScopeRange()
}
