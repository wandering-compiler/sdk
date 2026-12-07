package gen

import (
	"context"
	"database/sql"
	"errors"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/wandering-compiler/sdk/go/core/observx/obscore"
)

// A database failure Wrap reports itself answers INTERNAL marked as reported,
// so the gateway writing it does not raise a second exception without the
// cause. A refusal Wrap does not report (NOT_FOUND here) carries no marker.
func TestWrap_MarksTheFailureItReported(t *testing.T) {
	got := Wrap(context.Background(), "Notes.Erase", errors.New("connection reset by peer"), nil, DialectPostgres)
	if status.Code(got) != codes.Internal || !obscore.AlreadyReported(got) {
		t.Fatalf("Wrap = %v (marked %v), want a marked INTERNAL", got, obscore.AlreadyReported(got))
	}
	if len(status.Convert(got).Details()) < 2 {
		t.Errorf("the caller's ErrorDetail is gone: %v", status.Convert(got).Details())
	}
	if nf := Wrap(context.Background(), "Notes.Get", sql.ErrNoRows, nil, DialectPostgres); obscore.AlreadyReported(nf) {
		t.Errorf("a NOT_FOUND carries the marker: %v", nf)
	}
}
