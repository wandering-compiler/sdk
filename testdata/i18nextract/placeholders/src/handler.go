// Shared extractor fixture: the current API, and what each call passes held
// to the placeholders its msgid reads (a mismatch warns at the call's line).
package src
import ("context"; "google.golang.org/grpc/codes"; "github.com/wandering-compiler/sdk/go/core/grpcerr"; "github.com/wandering-compiler/sdk/go/lib/i18n")
type Plan struct { Message string }
func refuse(ctx context.Context, plan *Plan, n int, extra map[string]string) []any {
	a := grpcerr.User(ctx, codes.FailedPrecondition, "QUOTA", MsgQuota, grpcerr.WithArgs(map[string]any{"count": n}))
	b := grpcerr.User(ctx, codes.FailedPrecondition, "MISSING", "Period {period} is locked.", grpcerr.WithField("period"))
	c := grpcerr.User(ctx, codes.FailedPrecondition, "EXTRA", "Done.", grpcerr.WithParams(map[string]string{"who": "x"}))
	d := grpcerr.User(ctx, codes.FailedPrecondition, "UNKNOWN", "Hi {name}.", grpcerr.WithParams(extra))
	e := i18n.T(ctx, "Hello {name}", map[string]string{"nmae": "x"})
	f := i18n.TArgs(ctx, ".input {$n :number} {{{$n} rows}}", map[string]any{"n": n})
	g := i18n.T(ctx, "Plain", nil)
	h := i18n.T(ctx, "Tab\tbell\bform\f.", nil)
	i := i18n.T(ctx, " \t", nil)
	j := grpcerr.User(ctx, codes.Internal, "X", plan.Message)
	return []any{a, b, c, d, e, f, g, h, i, j}
}
