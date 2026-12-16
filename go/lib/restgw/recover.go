// HTTP-side panic recovery. Mirrors
// the gRPC `lib/grpcerr.RecoverPanic` discipline at the
// gateway's top middleware layer: any panic in a downstream
// middleware OR handler converts to HTTP 500 with the standard
// error envelope; the panic value + stack trace go to
// `lib/obscore.ReportError` (Sentry + OTel span tagged + log
// fallback). The panic VALUE never escapes to the client —
// envelope message is the INTERNAL code's catalog sentence, in the
// request's language.
//
// Wrap order: OUTERMOST in the gateway chain, before anything
// else. A panic in CORS / Observability / handler all surface
// uniformly. Without this wrap a downstream panic would propagate
// to net/http's default `Server.recoverPanic` which logs to its
// ErrorLog (often /dev/null) and silently drops the response —
// the client sees a connection close and ops sees nothing.

package restgw

import (
	"context"
	"fmt"
	"net/http"
	"runtime/debug"

	"github.com/coder/websocket"

	"github.com/wandering-compiler/sdk/go/core/observx/obscore"
	"github.com/wandering-compiler/sdk/go/internal/reqstate"
)

// RecoverPanicMiddleware wraps `next` with a deferred panic
// recovery. On panic:
//
//  1. debug.Stack() + the panic value get formatted into an
//     error and routed through obscore.ReportError(ctx, err)
//     — Sentry event with service tags + active OTel span
//     gets the error attached.
//  2. Response: HTTP 500 with the standard restgw envelope
//     (`{"error":{"code":"INTERNAL","message":"internal
//     error"}}`). When the panic fires AFTER WriteHeader has
//     already been called the response is corrupted regardless
//     — best-effort write + log are the only options.
//
// No-op when no panic in flight.
func RecoverPanicMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Outermost, so this is where the request gets its own
		// error-tracker scope: breadcrumbs recorded while serving it
		// stay with it.
		//
		// It is also where the request's state is installed (package
		// internal/reqstate): the one context node and request copy the
		// whole chain shares, where each layer used to add its own — the
		// client address, the request id, the URL-credential redactor, the
		// principal kind, the DPoP slots and the system-events call. Its
		// redactor is on from here.
		ctx := obscore.WithRequestScope(r.Context())
		st := reqstate.From(ctx)
		if st == nil {
			// The state is itself the context node that carries it.
			st = reqstate.New(ctx)
			ctx = st
		}
		if !st.RedactOn {
			st.RedactOn = true
		}
		if ctx != r.Context() {
			r = r.WithContext(ctx)
		}
		defer func() {
			rec := recover()
			if rec == nil {
				return
			}
			// http.ErrAbortHandler is the standard sentinel
			// net/http uses for "the handler intentionally
			// aborted" (e.g. hijack patterns). Re-panic so
			// the outer Server's default handling kicks in
			// — logging this would be noise.
			if rec == http.ErrAbortHandler { //nolint:errorlint // rec is a recovered panic value (any); identity compare to the sentinel is correct.
				panic(rec)
			}
			ctx := r.Context()
			if ctx == nil {
				ctx = context.Background()
			}
			obscore.ReportError(ctx, fmt.Errorf("PANIC %s %s: %v\n%s",
				r.Method, redactedPath(r), rec, debug.Stack()))
			// Best-effort write — if the handler already
			// flushed any bytes the response is mangled
			// anyway and there's nothing better we can do
			// from here.
			WriteError(w, http.StatusInternalServerError, "INTERNAL", internalSentence(ctx))
		}()
		next.ServeHTTP(w, r)
	})
}

// RecoverWSPump is the deferred panic recovery for a WebSocket
// read/write pump goroutine — the bidi/client-stream reader that
// generated WS handlers spawn OFF the request goroutine. A panic
// there is invisible to RecoverPanicMiddleware (different goroutine),
// so without this the whole gateway process crashes, dropping every
// concurrent connection. On panic it routes value + stack through
// observx (Sentry + OTel; a panic is always "not noise") and closes
// the connection with an internal-error status — the panic value
// never reaches the client. Generated pumps emit
// `defer restgw.RecoverWSPump(ctx, conn, "Service.Method")` as the
// first statement of the spawned goroutine. No-op without a panic.
func RecoverWSPump(ctx context.Context, conn *websocket.Conn, method string) {
	rec := recover()
	if rec == nil {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	obscore.ReportError(ctx, fmt.Errorf("PANIC WS pump %s: %v\n%s", method, rec, debug.Stack()))
	_ = conn.Close(websocket.StatusInternalError, "internal error")
}
