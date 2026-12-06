package restgw_test

import (
	"context"
	"fmt"
	"net/http/httptest"
	"strings"
	"testing"

	"google.golang.org/grpc/codes"
	grpcstatus "google.golang.org/grpc/status"

	"github.com/wandering-compiler/sdk/go/core/observx/obscore"
	"github.com/wandering-compiler/sdk/go/lib/restgw"
)

// One failure, one exception. An INTERNAL that a tier behind the gateway
// already reported (obscore.MarkReported, as grpcerr.Wrap does for a database
// failure) is written to the caller as before but not reported again: the
// second event had no cause and was triaged as a second incident. An
// unmarked INTERNAL (a transport error, a handler bug) is still reported, and
// so is a marked one the handler wrapped on its way out.
func TestWriteGRPCError_ReportsAFailureOnce(t *testing.T) {
	t.Setenv("W17_OBSERVX_DEBUG", "")
	marked := obscore.MarkReported(grpcstatus.Error(codes.Internal, "Notes.Erase: internal error"))

	for _, tc := range []struct {
		name   string
		err    error
		logged bool
	}{
		{"marked", marked, false},
		{"marked, wrapped by the handler", fmt.Errorf("erase: %w", marked), false},
		{"unmarked", grpcstatus.Error(codes.Internal, "Notes.Erase: handler bug"), true},
	} {
		rec := httptest.NewRecorder()
		logged := captureLog(t, func() { restgw.WriteGRPCErrorCtx(context.Background(), rec, tc.err) })
		if rec.Code != 500 {
			t.Errorf("%s: status %d, want 500", tc.name, rec.Code)
		}
		if got := strings.Contains(logged, "Notes.Erase"); got != tc.logged {
			t.Errorf("%s: reported = %v, want %v (%q)", tc.name, got, tc.logged, logged)
		}
		if strings.Contains(rec.Body.String(), "w17.observx") {
			t.Errorf("%s: the marker reached the caller: %s", tc.name, rec.Body.String())
		}
	}
}
