// WS / SSE auth decorator.
//
// Wraps an existing AuthFunc to accept either:
//   - the standard Authorization header (works for native
//     clients, curl, server-to-server), OR
//   - a `?ticket=<t>` query parameter on the upgrade URL
//     (browser path — `new WebSocket()` / `EventSource`
//     cannot set custom headers).
//
// On ticket redemption, the recorded Authorization header is
// set on the request before the inner AuthFunc runs, so
// backend auth sees the same shape it would for a direct
// header upgrade — and so a stream's periodic re-auth probe,
// which re-runs this wrapper against that same request, finds
// the credential instead of the ticket it already spent.

package restgw

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"

	"github.com/wandering-compiler/sdk/go/lib/httpheader"
	"github.com/wandering-compiler/sdk/go/lib/reqmeta"
)

// WSAuthMode enumerates accepted credential sources. Strings
// (not iota) so misconfiguration produces a clear startup
// error instead of a silent number mismatch.
const (
	WSAuthModeHeader = "header"
	WSAuthModeTicket = "ticket"
)

// WSAuthTicketHeaderLabel is the reserved ticket-label key
// the issuer's Principal MUST populate with the original
// Authorization header. NewWSAuth reads this exact key when
// redeeming + replays it as Authorization on the request.
// Fixed on purpose — a configurable name is more footgun
// than flexibility.
const WSAuthTicketHeaderLabel = "authorization"

// WSAuthConfig configures NewWSAuth.
type WSAuthConfig struct {
	// Inner is the upstream AuthFunc that calls the auth RPC.
	// Required. NewWSAuth decorates it: on ticket redemption,
	// the replayed Authorization header is set on the request
	// before Inner runs, so Inner's view is indistinguishable
	// from a header upgrade — and so a stream's later re-auth
	// probes see the credential rather than a spent ticket.
	Inner AuthFunc

	// TicketStore redeems one-shot tickets minted by
	// NewTicketIssuer. Required when Modes contains "ticket".
	TicketStore TicketStore

	// TicketParam is the query-string key carrying the ticket
	// on the upgrade URL. Defaults to "ticket".
	TicketParam string

	// Modes is the credential-source allow-list. Empty →
	// header-only (caller opts into ticket redemption
	// explicitly). Unknown values panic at NewWSAuth time
	// so typos surface before serving.
	Modes []string
}

// ErrWSAuthNoTicket is returned when Modes is ticket-only +
// the request carries no ticket. Sentinel so callers can
// distinguish "client forgot ticket" (401) from "TicketStore
// transport blew up" (500).
var ErrWSAuthNoTicket = errors.New("restgw: ticket required but not supplied")

// ErrWSAuthTicketNoHeader is returned by WSAuthTicketPrincipal
// when the issuer request lacks Authorization — nothing to
// record, so issuing a ticket would produce an unusable one.
var ErrWSAuthTicketNoHeader = errors.New("restgw: ticket issuer requires Authorization header")

// ErrWSAuthTicketHeaderTooLarge is returned by WSAuthTicketPrincipal when the
// Authorization header exceeds MaxTicketAuthorizationBytes.
var ErrWSAuthTicketHeaderTooLarge = errors.New("restgw: ticket issuer Authorization header too large")

// MaxTicketAuthorizationBytes caps the Authorization value
// WSAuthTicketPrincipal records into a ticket. The issuer stores the value
// before it is validated, so its size is attacker-chosen up to the server's
// header limit (1 MiB by default); 8 KiB is well above any bearer token or
// signed session in practical use.
const MaxTicketAuthorizationBytes = 8 << 10

// WSAuthTicketPrincipal is the canonical Principal for
// NewTicketIssuer when paired with NewWSAuth: records the
// incoming Authorization header into the ticket's labels so
// NewWSAuth can replay it on redemption. Tickets are issued
// only when the header is present; actual auth validation
// happens at redeem time via the wrapped AuthFunc, so this
// Principal deliberately does NOT call the upstream auth
// service — the issuer is a thin "trade your header for a
// ticket" trampoline. Because nothing is validated here, the
// recorded value is capped (MaxTicketAuthorizationBytes) and the
// default store is bounded (NewMemoryTicketStore).
func WSAuthTicketPrincipal(r *http.Request) (map[string]string, error) {
	auth := httpheader.First(r.Header, httpheader.Authorization)
	if auth == "" {
		return nil, ErrWSAuthTicketNoHeader
	}
	if len(auth) > MaxTicketAuthorizationBytes {
		return nil, ErrWSAuthTicketHeaderTooLarge
	}
	return map[string]string{WSAuthTicketHeaderLabel: auth}, nil
}

// NewWSAuth decorates an AuthFunc with ticket-redemption
// support. Modes acts as an allow-list:
//
//   - "header"          → Authorization passed through to
//     Inner. Tickets ignored.
//   - "ticket"          → only ticket redemption; no-ticket
//     requests fail fast with
//     ErrWSAuthNoTicket so a stray
//     Authorization header cannot leak
//     to Inner behind the caller's
//     back.
//   - "header,ticket"   → Authorization wins when set;
//     otherwise ticket is redeemed +
//     labels[WSAuthTicketHeaderLabel] is
//     set as Authorization on the request
//     before Inner runs.
//
// When both sources are accepted but neither is present,
// the request is forwarded to Inner unchanged so Inner's
// own missing-credentials branch produces the 401.
//
// Panics on Inner==nil, unknown Modes value, or ticket mode
// without TicketStore — config errors that should surface at
// startup, not on the first WS upgrade.
func NewWSAuth(cfg WSAuthConfig) AuthFunc {
	if cfg.Inner == nil {
		panic("restgw: WSAuthConfig.Inner is required")
	}
	modes := cfg.Modes
	if len(modes) == 0 {
		modes = []string{WSAuthModeHeader}
	}
	acceptHeader, acceptTicket := false, false
	for _, m := range modes {
		switch m {
		case WSAuthModeHeader:
			acceptHeader = true
		case WSAuthModeTicket:
			acceptTicket = true
		default:
			panic(fmt.Sprintf("restgw: unknown WSAuth mode %q", m))
		}
	}
	if acceptTicket && cfg.TicketStore == nil {
		panic("restgw: WSAuthConfig.TicketStore is required when Modes includes \"ticket\"")
	}
	param := cfg.TicketParam
	if param == "" {
		param = "ticket"
	}

	// promotedMarker is a per-instance nonce. On a successful redemption the
	// wrapper sets it alongside the Authorization header it promotes, and
	// recognises it on any later pass — which is what makes a stream's
	// periodic re-auth work in TICKET-ONLY mode.
	//
	// Without it, the promotion helped only when `header` was also an
	// accepted mode: with `Modes: ["ticket"]` the re-auth probe carried the
	// credential and the wrapper walked straight past it into the ticket
	// branch, replayed the spent one-shot ticket, and tore the stream down
	// — the same spent-ticket outage, surviving in a documented mode.
	//
	// A nonce rather than a fixed header name because the alternative —
	// trusting any Authorization header in ticket-only mode — would let a
	// caller skip the ticket the mode exists to require. The value never
	// leaves this process, so a client cannot present it.
	promotedMarker := randomMarker()

	return func(ctx context.Context, r *http.Request) (reqmeta.Principal, error) {
		// A credential THIS wrapper promoted, on a re-auth of a stream it
		// already authenticated. Honoured in every mode.
		if markerMatches(httpheader.First(r.Header, promotedHeader), promotedMarker) && httpheader.First(r.Header, httpheader.Authorization) != "" {
			return cfg.Inner(ctx, r)
		}
		if acceptHeader && httpheader.First(r.Header, httpheader.Authorization) != "" {
			return cfg.Inner(ctx, r)
		}
		if acceptTicket {
			ticket := r.URL.Query().Get(param)
			if ticket == "" {
				if !acceptHeader {
					return reqmeta.Principal{}, ErrWSAuthNoTicket
				}
				// Header+ticket allowed, neither present →
				// let Inner produce its standard
				// missing-credentials 401.
				return cfg.Inner(ctx, r)
			}
			labels, err := cfg.TicketStore.Redeem(ctx, ticket)
			if err != nil {
				return reqmeta.Principal{}, err
			}
			auth := labels[WSAuthTicketHeaderLabel]
			if auth == "" {
				return reqmeta.Principal{}, errors.New("restgw: ticket labels missing authorization")
			}
			// The redeemed credential is written onto the
			// CALLER'S request, not onto a private clone.
			//
			// A ticket is one-shot: Redeem deleted it. For a
			// unary call that is the end of the story, but a
			// STREAM authenticates once and is then re-probed
			// for its whole life by [WatchStreamAuth], which
			// re-runs this very function against the request
			// the handler was given. On a clone, that request
			// still carries nothing but the spent `?ticket=`,
			// so the first probe redeemed nothing, read
			// ErrTicketInvalid, and tore down a stream whose
			// principal was never revoked — every bearer'd
			// browser WS dying at the first tick, and an
			// EventSource reconnect replaying the consumed
			// ticket into a permanent 401.
			//
			// Promoting the ticket to the credential it stood
			// for is what makes the two features compose: the
			// probe re-asks the auth backend about the BEARER,
			// which is the question the watchdog exists to ask
			// and the one that can still answer "revoked".
			// Nothing is widened — the header carries exactly
			// what the ticket's own labels carried, and it is
			// set only after a successful redemption.
			r.Header[httpheader.Authorization] = []string{auth}
			r.Header[promotedHeader] = []string{promotedMarker}
			return cfg.Inner(ctx, r)
		}
		return cfg.Inner(ctx, r)
	}
}

// promotedHeader carries the per-instance marker described on NewWSAuth.
// The name is fixed; the VALUE is the secret, and it is regenerated per
// NewWSAuth call.
const promotedHeader = httpheader.XW17TicketPromoted

// randomMarker mints the per-instance nonce: 256 random bits. crypto/rand
// never returns an error (it aborts the process instead), so there is no
// fallback value a client could match.
func randomMarker() string {
	var buf [32]byte
	_, _ = rand.Read(buf[:])
	return hex.EncodeToString(buf[:])
}

// markerMatches compares a request's promotion marker with this process's
// in constant time: the marker is a secret only the wrapper writes, and a
// byte-by-byte comparison would let a caller that reaches the wrapper with
// its own copy of the header (no edge scrub in front) probe it.
func markerMatches(got, want string) bool {
	return subtle.ConstantTimeCompare([]byte(got), []byte(want)) == 1
}
