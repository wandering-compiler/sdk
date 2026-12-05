package grpcerr

import "github.com/wandering-compiler/sdk/go/core/grpcerr/internal/errcore"

// AnsweredHeader is the response header a w17 server sends with an
// `UNAVAILABLE` its handler (or an interceptor in front of it) returned.
//
// The w17 clients retry `UNAVAILABLE` (grpcclient.DefaultServiceConfig), and
// grpc-go replays a retryable status only when the response was
// Trailers-Only — no headers before the status. A handler that returns an
// error without having sent headers produces exactly that, so nothing told a
// transport `UNAVAILABLE` (the request never reached a handler: no
// connection, a refused stream, a server going away) from one a handler
// returned after it had done work — a write committed, an upstream called —
// and the client ran the handler again, up to three times. A header makes
// the response not Trailers-Only, so the client returns the status to its
// caller instead; what a transport failure answers carries no header and is
// still replayed. The header's value carries nothing; its presence is the
// signal. The server runtime sets it (package gen's MarkAnswered).
const AnsweredHeader = errcore.AnsweredHeader

// ReplaySafe marks err as the answer of a call that did nothing, so a w17
// client may send it again: an `UNAVAILABLE` returned with it goes out
// without [AnsweredHeader] and stays retryable. The storage tier marks the
// one such answer it gives — a database that could not be reached at all, so
// no statement ran. Mark nothing a handler returns after it changed anything.
func ReplaySafe(err error) error { return errcore.ReplaySafe(err) }

// IsReplaySafe reports whether err was marked with [ReplaySafe].
func IsReplaySafe(err error) bool { return errcore.IsReplaySafe(err) }
