package queuedwrite_test

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/structpb"

	"github.com/wandering-compiler/sdk/go/internal/callmeta/callmetatest"
	"github.com/wandering-compiler/sdk/go/lib/batchwrite"
	"github.com/wandering-compiler/sdk/go/lib/eventbus"
	"github.com/wandering-compiler/sdk/go/lib/queuedwrite"
	queuedwritepb "github.com/wandering-compiler/sdk/go/pb/w17/queuedwrite"
)

// What may pass on a later delivery is retried; what fails the same way
// every time is dead-lettered at once.
func TestRetryable(t *testing.T) {
	for _, c := range []struct {
		name string
		err  error
		want bool
	}{
		{"pg foreign key", &pgconn.PgError{Code: "23503", ConstraintName: "samples_parent_fk"}, true},
		{"pg unique", &pgconn.PgError{Code: "23505", ConstraintName: "samples_pkey"}, false},
		{"pg check", &pgconn.PgError{Code: "23514", ConstraintName: "samples_value_check"}, false},
		{"pg not null", &pgconn.PgError{Code: "23502", ColumnName: "value"}, false},
		{"pg connection lost", &pgconn.PgError{Code: "08006"}, true},
		{"same id, other values", fmt.Errorf("row: %w", batchwrite.ErrConflict), false},
		{"shutting down", batchwrite.ErrClosed, true},
		{"deadline", context.DeadlineExceeded, true},
		{"invalid argument", status.Error(codes.InvalidArgument, "validation failed"), false},
		{"permission denied", status.Error(codes.PermissionDenied, "missing required scope: org_id"), false},
		{"unavailable", status.Error(codes.Unavailable, "db down"), true},
		{"internal (a recovered panic)", status.Error(codes.Internal, "panic"), true},
		{"unknown error", errors.New("driver: bad connection"), true},
	} {
		if got := queuedwrite.Retryable(c.err); got != c.want {
			t.Errorf("%s: Retryable = %v, want %v", c.name, got, c.want)
		}
	}
	if queuedwrite.Retryable(nil) {
		t.Error("nil is not an error to retry")
	}
}

func row(t *testing.T, method string, req proto.Message, md map[string]string) []byte {
	t.Helper()
	body, err := proto.Marshal(req)
	if err != nil {
		t.Fatal(err)
	}
	b, err := proto.Marshal(&queuedwritepb.Row{Method: method, Request: body, Metadata: md})
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// The handler restores the accepted call's metadata (minus the
// transport-internal keys) and settles the store function's error.
func TestHandler(t *testing.T) {
	var gotMD metadata.MD
	var storeErr error
	h := queuedwrite.Handler("Svc.M", func() proto.Message { return &structpb.Struct{} }, func(ctx context.Context, req proto.Message) error {
		gotMD, _ = callmetatest.FromIncomingContext(ctx)
		if req.(*structpb.Struct).GetFields()["id"].GetStringValue() != "r1" {
			return errors.New("request not decoded")
		}
		return storeErr
	})
	req, _ := structpb.NewStruct(map[string]any{"id": "r1"})
	md := map[string]string{"x-w17-scope-org_id": "org-1", "w17-tx-id": "tx-over"}

	if err := h(context.Background(), queuedwrite.Topic("Svc.M"), row(t, "Svc.M", req, md)); err != nil {
		t.Fatalf("stored row: %v", err)
	}
	if v := gotMD.Get("x-w17-scope-org_id"); len(v) != 1 || v[0] != "org-1" {
		t.Errorf("the scope was not restored: %v", gotMD)
	}
	if v := gotMD.Get("w17-tx-id"); len(v) != 0 {
		t.Errorf("the accepted call's transaction reached the store: %v", v)
	}

	storeErr = &pgconn.PgError{Code: "23503"}
	if err := h(context.Background(), "", row(t, "Svc.M", req, nil)); err == nil || eventbus.IsPermanent(err) {
		t.Errorf("a foreign key violation must be retried, got %v", err)
	}
	storeErr = &pgconn.PgError{Code: "23514"}
	if err := h(context.Background(), "", row(t, "Svc.M", req, nil)); !eventbus.IsPermanent(err) {
		t.Errorf("a CHECK violation must be dead-lettered at once, got %v", err)
	}
	storeErr = nil
	if err := h(context.Background(), "", []byte("not a row")); !eventbus.IsPermanent(err) {
		t.Errorf("an undecodable row must be dead-lettered, got %v", err)
	}
	if err := h(context.Background(), "", row(t, "Other.M", req, nil)); !eventbus.IsPermanent(err) {
		t.Errorf("another method's row must be dead-lettered, got %v", err)
	}
}

// Without a broker the row is not accepted — and the caller is told so.
func TestAcceptWithoutBroker(t *testing.T) {
	req, _ := structpb.NewStruct(map[string]any{"id": "r1"})
	err := queuedwrite.Accept(context.Background(), nil, "samples", "Svc.M", req)
	if !errors.Is(err, queuedwrite.ErrNoBroker) {
		t.Fatalf("got %v, want ErrNoBroker", err)
	}
	if st := status.Convert(queuedwrite.Status(context.Background(), "Svc.M", err)); st.Code() != codes.Unavailable {
		t.Fatalf("got %v, want UNAVAILABLE", st)
	}
	var q *queuedwrite.Queue
	if err := q.Dispatch(context.Background(), "samples", "t", req); !errors.Is(err, queuedwrite.ErrNoBroker) {
		t.Fatalf("a nil Queue: got %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if st := status.Convert(queuedwrite.Status(ctx, "Svc.M", errors.New("x"))); st.Code() != codes.Canceled {
		t.Fatalf("the caller's own cancellation: got %v", st)
	}
}

func TestConcurrency(t *testing.T) {
	for _, c := range []struct{ rows, writers, want int }{{500, 2, 1000}, {0, 0, 1}, {32766, 64, queuedwrite.MaxConcurrency}} {
		if got := queuedwrite.Concurrency(c.rows, c.writers); got != c.want {
			t.Errorf("Concurrency(%d, %d) = %d, want %d", c.rows, c.writers, got, c.want)
		}
	}
}
