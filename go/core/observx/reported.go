package observx

import (
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/status"
)

// The marker a status carries once its failure has been reported as an
// exception: a google.rpc.ErrorInfo with this domain and reason.
const (
	reportedDomain = "w17.observx"
	reportedReason = "REPORTED"
)

// MarkReported returns err with a marker saying its failure has already been
// sent to ReportError, for a status that travels on to a writer that reports
// server faults (the REST, SSE, WebSocket and MCP writers).
//
// One database failure in a storage method was two Sentry issues: storage's
// grpcerr.Wrap reported the cause and answered INTERNAL, and the gateway
// reported that INTERNAL again, an event with no cause in it, triaged as a
// second incident. The marker rides the status across the gRPC boundary
// (in-process or not), so the writer can tell. The gateway forwards only
// w17.ErrorDetail to a caller, never an ErrorInfo, so it reaches no one else.
//
// A non-status err is returned as is.
func MarkReported(err error) error {
	st, ok := status.FromError(err)
	if !ok || err == nil {
		return err
	}
	with, werr := st.WithDetails(&errdetails.ErrorInfo{Domain: reportedDomain, Reason: reportedReason})
	if werr != nil {
		// coverage-exempt: WithDetails fails only on a detail that cannot
		// marshal, and ErrorInfo is a static well-typed proto.
		return err
	}
	return with.Err()
}

// AlreadyReported says whether err carries MarkReported's marker: its failure
// is already an exception, and reporting it again would only add a second one
// without the cause.
func AlreadyReported(err error) bool {
	st, ok := status.FromError(err)
	if !ok || err == nil {
		return false
	}
	for _, d := range st.Details() {
		if info, ok := d.(*errdetails.ErrorInfo); ok && info.GetDomain() == reportedDomain && info.GetReason() == reportedReason {
			return true
		}
	}
	return false
}
