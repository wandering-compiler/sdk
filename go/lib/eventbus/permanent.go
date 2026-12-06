package eventbus

import "errors"

// Permanent marks a handler error as one no retry can fix: a payload that
// will never decode, a row whose invariant the event breaks, a write the
// store refuses for good. A broker adapter dead-letters such a delivery at
// once — the same dead-letter path, and the same Observer.OnDrop
// (DropReasonMaxDeliverExceeded), as a delivery that ran out of attempts —
// instead of spending the remaining MaxDeliver attempts and their backoff on
// it. A dead-letter write that fails leaves the delivery to be redelivered,
// as at the delivery cap.
//
// The wrapper is transparent: Error is the wrapped error's, and errors.Is /
// errors.As see through it. Permanent(nil) is nil, so `return
// eventbus.Permanent(err)` is safe on a path where err may be nil.
//
// The in-memory transport has no retries and no dead letter; there a
// permanent error is reported through OnDeliverFailure like any other.
func Permanent(err error) error {
	if err == nil {
		return nil
	}
	return &permanentError{err: err}
}

// IsPermanent reports whether err, or any error it wraps, was marked with
// [Permanent].
func IsPermanent(err error) bool {
	var p *permanentError
	return errors.As(err, &p)
}

type permanentError struct{ err error }

func (e *permanentError) Error() string { return e.err.Error() }
func (e *permanentError) Unwrap() error { return e.err }
