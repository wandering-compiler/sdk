package batchwrite

import (
	"context"
	"errors"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	w17pb "github.com/wandering-compiler/sdk/go/pb/w17"
)

// Status turns what [Buffer.Submit] returned into the handler's error:
// the caller's own context ending → CANCELED / DEADLINE_EXCEEDED (its row
// may still be written); a buffer that is shutting down → UNAVAILABLE; a
// row stored with different values (from a custom flush) → INVALID_ARGUMENT
// with a UNIQUE_VIOLATION detail, as the database's own violation maps;
// anything else is the row's database error and goes through wrap — the
// generated handler passes the same grpcerrgen.Wrap the single-row method
// uses, so a constraint violation maps exactly as it does there.
func Status(ctx context.Context, method string, err error, wrap func(error) error) error {
	switch {
	case err == nil:
		return nil
	case ctx.Err() != nil && errors.Is(err, ctx.Err()):
		return status.FromContextError(err).Err()
	case errors.Is(err, ErrClosed):
		return status.Error(codes.Unavailable, method+": the storage service is shutting down; the row was not taken — send it again")
	case errors.Is(err, ErrConflict):
		// What the single-row INSERT answers for a duplicate key: the
		// validation class, discriminated by the detail's code.
		st, _ := status.New(codes.InvalidArgument, method+": a row with this id already exists with different values").
			WithDetails(&w17pb.ErrorDetail{Code: "UNIQUE_VIOLATION", Message: "already exists", Msgid: "already exists"})
		return st.Err()
	}
	return wrap(err)
}
