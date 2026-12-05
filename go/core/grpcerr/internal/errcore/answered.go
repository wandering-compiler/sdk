package errcore

import (
	"errors"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// AnsweredHeader is grpcerr.AnsweredHeader.
const AnsweredHeader = "w17-answered"

// replaySafeError is an error a handler returns for a call that did nothing: the
// client may send it again. It is its status, unchanged.
type replaySafeError struct{ err error }

func (r replaySafeError) Error() string { return r.err.Error() }
func (r replaySafeError) Unwrap() error { return r.err }

// GRPCStatus is the wrapped error's status, as it is: status.FromError reads
// it without rewriting the message.
func (r replaySafeError) GRPCStatus() *status.Status {
	st, _ := status.FromError(r.err)
	return st
}

// ReplaySafe is grpcerr.ReplaySafe.
func ReplaySafe(err error) error {
	if err == nil {
		return nil
	}
	return replaySafeError{err: err}
}

// IsReplaySafe is grpcerr.IsReplaySafe.
func IsReplaySafe(err error) bool {
	var r replaySafeError
	return errors.As(err, &r)
}

// Answered reports whether a call that ended with err must tell the client
// it was answered: an `UNAVAILABLE` not marked replay-safe.
func Answered(err error) bool {
	return err != nil && status.Code(err) == codes.Unavailable && !IsReplaySafe(err)
}
