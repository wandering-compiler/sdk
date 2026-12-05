package grpcerr_test

import (
	"context"
	"net"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	"github.com/wandering-compiler/sdk/go/core/grpcerr"
	w17pb "github.com/wandering-compiler/sdk/go/pb/w17"
)

func detailOf(t *testing.T, err error) (*status.Status, *w17pb.ErrorDetail) {
	t.Helper()
	st, ok := status.FromError(err)
	if !ok {
		t.Fatalf("not a status error: %v", err)
	}
	for _, d := range st.Details() {
		if ed, ok := d.(*w17pb.ErrorDetail); ok {
			return st, ed
		}
	}
	t.Fatal("no ErrorDetail attached")
	return nil, nil
}

// Outside a gRPC handler there is no method: the operator's copy is dev alone,
// and dev defaults to the msgid with its params filled in, untranslated.
func TestUser_DevDefaultsToTheFilledInMsgid(t *testing.T) {
	err := grpcerr.User(context.Background(), codes.FailedPrecondition, "PERIOD_LOCKED",
		"Period {period} is already locked.",
		grpcerr.WithParams(map[string]string{"period": "2027-03"}), grpcerr.WithField("period"))
	st, ed := detailOf(t, err)
	if st.Code() != codes.FailedPrecondition {
		t.Errorf("code = %s", st.Code())
	}
	if st.Message() != "Period 2027-03 is already locked." {
		t.Errorf("status message = %q, want the filled-in msgid", st.Message())
	}
	if ed.GetCode() != "PERIOD_LOCKED" || ed.GetField() != "period" || ed.GetMsgid() != "Period {period} is already locked." ||
		ed.GetMessage() != "Period 2027-03 is already locked." || ed.GetParams()["period"] != "2027-03" {
		t.Errorf("detail = %+v", ed)
	}
}

func TestUser_WithDevIsTheOperatorsCopy(t *testing.T) {
	err := grpcerr.User(context.Background(), codes.NotFound, "GONE", "This no longer exists.",
		grpcerr.WithDev("row 42 deleted by a sweep"))
	st, ed := detailOf(t, err)
	if st.Message() != "row 42 deleted by a sweep" {
		t.Errorf("status message = %q", st.Message())
	}
	if ed.GetMessage() != "This no longer exists." || ed.GetField() != "" {
		t.Errorf("detail = %+v", ed)
	}
}

// Inside a gRPC handler the method comes from ctx, as "Svc.Method" — the
// prefix the deprecated ForUser took as an argument.
func TestUser_MethodComesFromTheServedCall(t *testing.T) {
	lis := bufconn.Listen(1 << 16)
	srv := grpc.NewServer(grpc.UnknownServiceHandler(func(_ any, ss grpc.ServerStream) error {
		return grpcerr.User(ss.Context(), codes.FailedPrecondition, "INACTIVE", "This subscription is not active.")
	}))
	go func() { _ = srv.Serve(lis) }()
	defer srv.Stop()
	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return lis.Dial() }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	callErr := conn.Invoke(context.Background(), "/billing.v1.BillingService/Charge", &w17pb.ErrorDetail{}, &w17pb.ErrorDetail{})
	st, _ := detailOf(t, callErr)
	if st.Message() != "BillingService.Charge: This subscription is not active." {
		t.Errorf("status message = %q, want the served method as prefix", st.Message())
	}
}

// The deprecated wrapper keeps its exact shape until 0.4.
func TestForUser_DeprecatedWrapperKeepsTheMethodArgument(t *testing.T) {
	err := grpcerr.ForUser(context.Background(), codes.FailedPrecondition, //nolint:staticcheck // the deprecated wrapper keeps working until 0.4
		"BillingService.Charge", "subscription is not active", "SUBSCRIPTION_INACTIVE", "This subscription is not active.")
	st, ed := detailOf(t, err)
	if st.Message() != "BillingService.Charge: subscription is not active" {
		t.Errorf("status message = %q", st.Message())
	}
	if ed.GetCode() != "SUBSCRIPTION_INACTIVE" || ed.GetMessage() != "This subscription is not active." {
		t.Errorf("detail = %+v", ed)
	}
}
