package observx

import (
	"errors"
	"fmt"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestMarkReported(t *testing.T) {
	base := status.Error(codes.Internal, "x: internal error")
	if AlreadyReported(base) {
		t.Fatal("an unmarked status reads as reported")
	}
	marked := MarkReported(base)
	if !AlreadyReported(marked) || status.Code(marked) != codes.Internal || status.Convert(marked).Message() != "x: internal error" {
		t.Fatalf("marked = %v (reported %v)", marked, AlreadyReported(marked))
	}
	if !AlreadyReported(fmt.Errorf("handler: %w", marked)) {
		t.Error("the marker is lost when a handler wraps the status")
	}
	plain := errors.New("not a status")
	if MarkReported(plain) != plain || AlreadyReported(plain) || AlreadyReported(nil) || MarkReported(nil) != nil {
		t.Error("a non-status error or nil was changed or read as reported")
	}
}
