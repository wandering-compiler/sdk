package dpopgw

import (
	"context"
	"errors"
	"net/http"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/wandering-compiler/sdk/go/lib/dpop"
	"github.com/wandering-compiler/sdk/go/lib/httpheader"
	"github.com/wandering-compiler/sdk/go/lib/reqmeta"
	"github.com/wandering-compiler/sdk/go/lib/restgw"
)

// BindingCheck is the binding-only re-auth question for a DPoP stream: is
// accessToken still live and unrevoked, still bound to thumbprint, and is
// that device not revoked? nil means yes. A gRPC status of UNAUTHENTICATED or
// PERMISSION_DENIED, or a lib/dpop refusal, means no and ends the stream; any
// other error means the backend did not answer, and the stream stays open
// and is asked again sooner (as restgw.WatchStreamAuth does).
type BindingCheck func(ctx context.Context, accessToken, thumbprint string) error

// WatchStreamBinding is the stream re-auth watchdog for a stream set up
// through a [Gate] or a bound ticket. It is restgw.WatchStreamAuth with the
// probe replaced: every interval it calls check with the stream's DPoP token
// (from r's `Authorization: DPoP` header, the promoted one for a ticket
// stream) and the thumbprint the stream was bound to — never replaying the
// set-up proof, which a jti store accepts once, or a spent ticket.
//
// The principal published on the watched context stays the one the stream
// was set up with: a binding check says yes or no, it does not re-derive the
// principal.
//
// A watched stream with no DPoP token on r or an empty thumbprint ends at
// once: there is no binding to check, and a binding watchdog that cannot ask
// its question must not keep the stream open. interval <= 0 or a nil check
// disables the watchdog, like restgw.WatchStreamAuth.
func WatchStreamBinding(ctx context.Context, check BindingCheck, r *http.Request, thumbprint string, interval time.Duration) (context.Context, context.CancelFunc) {
	if interval <= 0 || check == nil || r == nil {
		return ctx, func() {}
	}
	token, ok := "", false
	if vals := r.Header[httpheader.Authorization]; len(vals) == 1 {
		token, ok = dpop.AccessToken(vals[0])
	}
	if !ok || thumbprint == "" {
		dead, cancel := context.WithCancel(ctx)
		cancel()
		return dead, cancel
	}
	current := restgw.AuthPrincipalFromContext(r.Context())
	probe := func(ctx context.Context, _ *http.Request) (reqmeta.Principal, error) {
		err := check(ctx, token, thumbprint)
		switch {
		case err == nil:
			return current, nil
		case dpop.HTTPStatus(err) == http.StatusUnauthorized:
			// A dpop refusal is a verdict: say it the way the restgw
			// watchdog reads one.
			return reqmeta.Principal{}, status.Error(codes.Unauthenticated, err.Error())
		}
		return reqmeta.Principal{}, err
	}
	return restgw.WatchStreamAuth(ctx, probe, r, interval)
}

// isAuthRefusal reports whether err is an auth backend's verdict: a gRPC
// status of UNAUTHENTICATED or PERMISSION_DENIED, or one of restgw's ticket
// sentinels — the split restgw's own watchdog makes.
func isAuthRefusal(err error) bool {
	if errors.Is(err, restgw.ErrWSAuthNoTicket) || errors.Is(err, restgw.ErrTicketInvalid) {
		return true
	}
	st, ok := status.FromError(err)
	if !ok {
		return false
	}
	switch st.Code() {
	case codes.Unauthenticated, codes.PermissionDenied:
		return true
	}
	return false
}
