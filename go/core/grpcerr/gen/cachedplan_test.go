package gen

import (
	"context"
	"github.com/wandering-compiler/sdk/go/core/grpcerr/internal/errcore"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	w17pb "github.com/wandering-compiler/sdk/go/pb/w17"
)

// The first statement a pooled pgx connection runs after a migration changed
// a column's type fails with 0A000: the statement it cached describes the
// old result type. pgx has already evicted the plan by the time the error
// returns, so running the unit of work again succeeds — the same answer as a
// serialization failure, and not a server fault to report.
func TestWrap_PgCachedPlanResultTypeChanged_IsConflictRetry(t *testing.T) {
	for name, pgErr := range map[string]*pgconn.PgError{
		"english message":   {Code: "0A000", Message: "cached plan must not change result type", Routine: "RevalidateCachedQuery"},
		"translated server": {Code: "0A000", Message: "le plan en cache ne doit pas modifier le type de résultat", Routine: "RevalidateCachedQuery"},
	} {
		t.Run(name, func(t *testing.T) {
			var got error
			logged := withCapturedLog(t, func() {
				got = Wrap(context.Background(), "M.G", pgErr, nil, DialectPostgres)
			})
			st, _ := status.FromError(got)
			if st.Code() != codes.Aborted {
				t.Fatalf("Code = %v, want Aborted", st.Code())
			}
			if len(st.Details()) != 1 {
				t.Fatalf("details = %v", st.Details())
			}
			if d, _ := st.Details()[0].(*w17pb.ErrorDetail); d.GetCode() != errcore.CodeConflictRetry {
				t.Errorf("detail code = %q, want %q", d.GetCode(), errcore.CodeConflictRetry)
			}
			if logged != "" {
				t.Errorf("a stale cached plan must not be reported as a server fault; logged %q", logged)
			}
		})
	}
}

// Any other 0A000 (feature_not_supported) is a real fault and stays one.
func TestWrap_PgFeatureNotSupported_StaysInternal(t *testing.T) {
	pgErr := &pgconn.PgError{Code: "0A000", Message: "cannot use subquery in check constraint", Routine: "transformSubLink"}
	got := Wrap(context.Background(), "M.G", pgErr, nil, DialectPostgres)
	if st, _ := status.FromError(got); st.Code() != codes.Internal {
		t.Fatalf("Code = %v, want Internal", st.Code())
	}
}
