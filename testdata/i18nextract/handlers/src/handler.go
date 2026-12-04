// Shared extractor fixture: every language's handler raises the same
// sentences on the same lines, so the four extractors write the same catalog.
package src
import ("context"; "google.golang.org/grpc/codes"; "github.com/wandering-compiler/sdk/go/core/grpcerr")
import werr "github.com/wandering-compiler/sdk/go/core/grpcerr"
import "github.com/wandering-compiler/sdk/go/lib/i18n"
type Plan struct { Locked, Busy bool; Period, Message string }
func charge(ctx context.Context, plan *Plan) (string, string, error, string) {
	// no plan: the subscription lapsed
	if plan == nil { return "", "", grpcerr.ForUser(ctx, codes.FailedPrecondition, "Billing.Charge", "inactive", "SUBSCRIPTION_INACTIVE",
		"This subscription is not active."), "" }
	// a closed period
	if plan.Locked { return "", "", grpcerr.ForUserWith(ctx, codes.FailedPrecondition, "Billing.Charge", "locked", "PERIOD_LOCKED",
		"Period {period} is already locked.", map[string]string{"period": plan.Period}), "" }
	// overloaded
	if plan.Busy { return "", "", werr.ForUser(ctx, codes.Unavailable, "Billing.Charge", "busy", "BUSY", BUSY), "" }
	label := i18n.T(ctx, "Monthly "+"plan", nil)
	again := i18n.T(ctx, "This subscription is not active.", nil)
	dynamic := grpcerr.ForUser(ctx, codes.Internal, "Billing.Charge", "x", "X", plan.Message)
	note := i18n.T(ctx, "Plán „Měsíční“ & <víc> \"citace\"", nil)
	return label, again, dynamic, note
}
