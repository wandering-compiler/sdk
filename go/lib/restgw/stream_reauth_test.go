package restgw_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/wandering-compiler/sdk/go/lib/reqmeta"
	"github.com/wandering-compiler/sdk/go/lib/restgw"
)

func reauthReq() *http.Request {
	return httptest.NewRequest(http.MethodGet, "/public/notes/tok-abc/live", nil)
}

// waitCancelled reports whether ctx is done within the deadline. Polling
// beats a fixed sleep: the watchdog's goroutine and the test race, and a
// sleep long enough to be reliable is long enough to be slow.
func waitCancelled(ctx context.Context, within time.Duration) bool {
	select {
	case <-ctx.Done():
		return true
	case <-time.After(within):
		return false
	}
}

// The point of the whole file: a credential that stops authenticating tears
// the stream down instead of feeding it until the socket happens to drop.
func TestWatchStreamAuth_CancelsWhenAuthStartsFailing(t *testing.T) {
	var calls atomic.Int32
	authFn := restgw.AuthFunc(func(context.Context, *http.Request) (reqmeta.Principal, error) {
		if calls.Add(1) >= 2 {
			return reqmeta.Principal{}, status.Error(codes.Unauthenticated, "token revoked")
		}
		return reqmeta.Principal{}, nil
	})

	ctx, stop := restgw.WatchStreamAuth(context.Background(), authFn, reauthReq(), 5*time.Millisecond)
	defer stop()

	if !waitCancelled(ctx, 2*time.Second) {
		t.Fatal("stream context still live after auth began failing; a revoked credential would keep streaming")
	}
}

// Every definite refusal ends the stream: the two codes the gateway answers
// 401 and 403 with, and the ticket sentinels for a stream left with no
// credential to show.
func TestWatchStreamAuth_DefiniteRefusalsCancel(t *testing.T) {
	cases := map[string]error{
		"unauthenticated":   status.Error(codes.Unauthenticated, "revoked"),
		"permission denied": status.Error(codes.PermissionDenied, "membership removed"),
		"ticket invalid":    fmt.Errorf("redeem: %w", restgw.ErrTicketInvalid),
		"no ticket":         restgw.ErrWSAuthNoTicket,
	}
	for name, refusal := range cases {
		t.Run(name, func(t *testing.T) {
			authFn := restgw.AuthFunc(func(context.Context, *http.Request) (reqmeta.Principal, error) {
				return reqmeta.Principal{}, refusal
			})
			ctx, stop := restgw.WatchStreamAuth(context.Background(), authFn, reauthReq(), 5*time.Millisecond)
			defer stop()
			if !waitCancelled(ctx, 2*time.Second) {
				t.Fatalf("%v did not end the stream", refusal)
			}
		})
	}
}

// A backend that is DOWN answers fast — connection refused comes back as
// UNAVAILABLE in microseconds, well inside the probe's own timeout. That is
// still not a verdict on the credential. Reading it as one cut every open
// stream on the surface within one interval of an auth outage.
func TestWatchStreamAuth_FastBackendFailureIsNotARevocation(t *testing.T) {
	defer restgw.SetStreamReauthRetryMinForTest(time.Millisecond)()
	cases := map[string]error{
		"unavailable":        status.Error(codes.Unavailable, "connection refused"),
		"internal":           status.Error(codes.Internal, "auth handler panicked"),
		"deadline exceeded":  status.Error(codes.DeadlineExceeded, "upstream deadline"),
		"resource exhausted": status.Error(codes.ResourceExhausted, "auth rate limit"),
		"non-status":         errors.New("dial tcp 10.0.0.5:9000: connection refused"),
	}
	for name, outage := range cases {
		t.Run(name, func(t *testing.T) {
			var calls atomic.Int32
			authFn := restgw.AuthFunc(func(context.Context, *http.Request) (reqmeta.Principal, error) {
				calls.Add(1)
				return reqmeta.Principal{}, outage
			})
			ctx, stop := restgw.WatchStreamAuth(context.Background(), authFn, reauthReq(), 5*time.Millisecond)
			defer stop()
			if waitCancelled(ctx, 150*time.Millisecond) {
				t.Fatalf("%v ended the stream; an auth outage is not a revocation", outage)
			}
			if calls.Load() < 3 {
				t.Fatalf("watchdog probed %d time(s) during the outage; it must keep asking", calls.Load())
			}
		})
	}
}

// Surviving an outage must not mean forgetting to revoke: the first verdict
// after the backend recovers still ends a revoked stream.
func TestWatchStreamAuth_RevocationLandsAfterTheOutage(t *testing.T) {
	defer restgw.SetStreamReauthRetryMinForTest(time.Millisecond)()
	var calls atomic.Int32
	authFn := restgw.AuthFunc(func(context.Context, *http.Request) (reqmeta.Principal, error) {
		if calls.Add(1) <= 5 {
			return reqmeta.Principal{}, status.Error(codes.Unavailable, "down")
		}
		return reqmeta.Principal{}, status.Error(codes.Unauthenticated, "revoked")
	})
	ctx, stop := restgw.WatchStreamAuth(context.Background(), authFn, reauthReq(), 5*time.Millisecond)
	defer stop()
	if !waitCancelled(ctx, 2*time.Second) {
		t.Fatal("a credential revoked during an auth outage kept streaming after the backend recovered")
	}
}

// The watchdog goroutine ends with the stream, whichever way the stream
// ends: no probe runs after stop or after the parent is cancelled.
func TestWatchStreamAuth_EndsWithTheStream(t *testing.T) {
	for _, how := range []string{"stop", "parent cancel"} {
		t.Run(how, func(t *testing.T) {
			var calls atomic.Int32
			authFn := restgw.AuthFunc(func(context.Context, *http.Request) (reqmeta.Principal, error) {
				calls.Add(1)
				return reqmeta.Principal{}, nil
			})
			parent, cancelParent := context.WithCancel(context.Background())
			defer cancelParent()
			_, stop := restgw.WatchStreamAuth(parent, authFn, reauthReq(), 2*time.Millisecond)
			defer stop()

			deadline := time.Now().Add(2 * time.Second)
			for calls.Load() == 0 {
				if time.Now().After(deadline) {
					t.Fatal("watchdog never probed")
				}
				time.Sleep(time.Millisecond)
			}
			if how == "stop" {
				stop()
			} else {
				cancelParent()
			}
			// One probe may already be in flight when the stream ends.
			time.Sleep(20 * time.Millisecond)
			after := calls.Load()
			time.Sleep(50 * time.Millisecond)
			if got := calls.Load(); got != after {
				t.Fatalf("watchdog kept probing after %s (%d more calls)", how, got-after)
			}
		})
	}
}

// A credential that keeps authenticating must NOT be disturbed. Without
// this, "cancels on failure" could be satisfied by cancelling always — a
// watchdog that closes every stream on schedule.
func TestWatchStreamAuth_LeavesAHealthyStreamAlone(t *testing.T) {
	var calls atomic.Int32
	authFn := restgw.AuthFunc(func(context.Context, *http.Request) (reqmeta.Principal, error) {
		calls.Add(1)
		return reqmeta.Principal{}, nil
	})

	ctx, stop := restgw.WatchStreamAuth(context.Background(), authFn, reauthReq(), 5*time.Millisecond)
	defer stop()

	if waitCancelled(ctx, 100*time.Millisecond) {
		t.Fatal("watchdog cancelled a stream whose auth kept succeeding")
	}
	if calls.Load() == 0 {
		t.Error("watchdog never re-authenticated; the test above would pass for a watchdog that does nothing at all")
	}
}

// A hung or unreachable auth backend must not be read as "revoked".
// Otherwise a backend outage disconnects every live stream on the surface
// at once, turning a partial failure into a total one.
func TestWatchStreamAuth_ProbeTimeoutIsNotARevocation(t *testing.T) {
	authFn := restgw.AuthFunc(func(ctx context.Context, _ *http.Request) (reqmeta.Principal, error) {
		<-ctx.Done() // never answers; the probe's own timeout ends it
		return reqmeta.Principal{}, ctx.Err()
	})

	ctx, stop := restgw.WatchStreamAuth(context.Background(), authFn, reauthReq(), 5*time.Millisecond)
	defer stop()

	if waitCancelled(ctx, 300*time.Millisecond) {
		t.Fatal("a hung auth backend cancelled the stream; an unanswered probe is not a verdict")
	}
}

// The auth call must not inherit the stream's context. If it did, the
// probe would be cancelled by the very shutdown it exists to be
// independent of — and, worse, an in-flight probe would fail with
// "context canceled" and read as a genuine auth failure.
func TestWatchStreamAuth_ProbeDoesNotInheritStreamCancellation(t *testing.T) {
	probeErr := make(chan error, 4)
	authFn := restgw.AuthFunc(func(ctx context.Context, _ *http.Request) (reqmeta.Principal, error) {
		probeErr <- ctx.Err()
		return reqmeta.Principal{}, nil
	})

	parent, cancelParent := context.WithCancel(context.Background())
	ctx, stop := restgw.WatchStreamAuth(parent, authFn, reauthReq(), 5*time.Millisecond)
	defer stop()

	select {
	case err := <-probeErr:
		if err != nil {
			t.Fatalf("probe context already carried %v on entry", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("watchdog never probed")
	}

	// Cancelling the parent must end the watchdog, not leak the goroutine.
	cancelParent()
	if !waitCancelled(ctx, time.Second) {
		t.Fatal("cancelling the parent did not end the watched context")
	}
}

// interval <= 0 is the documented opt-out. It must return the caller's own
// context untouched, so a handler never has to branch.
func TestWatchStreamAuth_DisabledIsAPassThrough(t *testing.T) {
	var calls atomic.Int32
	authFn := restgw.AuthFunc(func(context.Context, *http.Request) (reqmeta.Principal, error) {
		calls.Add(1)
		return reqmeta.Principal{}, errors.New("would revoke")
	})

	parent := context.Background()
	ctx, stop := restgw.WatchStreamAuth(parent, authFn, reauthReq(), 0)
	defer stop()

	if ctx != parent {
		t.Error("disabled watchdog returned a derived context; it must hand back the caller's own")
	}
	time.Sleep(30 * time.Millisecond)
	if calls.Load() != 0 {
		t.Errorf("disabled watchdog still called auth %d time(s)", calls.Load())
	}
}

// A surface with no auth methods wires NoAuth, which always succeeds.
// Polling it would burn a goroutine per stream to learn nothing.
func TestWatchStreamAuth_NilAuthIsAPassThrough(t *testing.T) {
	parent := context.Background()
	ctx, stop := restgw.WatchStreamAuth(parent, nil, reauthReq(), time.Millisecond)
	defer stop()
	if ctx != parent {
		t.Error("nil authFn returned a derived context; it must hand back the caller's own")
	}
}

func TestStreamReauthIntervalFromEnv(t *testing.T) {
	env := func(vals map[string]string) func(string) string {
		return func(k string) string { return vals[k] }
	}
	cases := []struct {
		name string
		raw  map[string]string
		want time.Duration
	}{
		// Unset defaults ON. A security fix that ships switched off is a
		// security fix nobody gets — the deployments that most need it are
		// the ones not reading release notes for env vars to add.
		{"unset", nil, restgw.DefaultStreamReauthInterval},
		{"explicit", map[string]string{"APP_STREAM_REAUTH_SECONDS": "30"}, 30 * time.Second},
		{"zero disables", map[string]string{"APP_STREAM_REAUTH_SECONDS": "0"}, 0},
		{"negative disables", map[string]string{"APP_STREAM_REAUTH_SECONDS": "-1"}, 0},
		// A typo in a security knob must not silently disable it.
		{"garbage falls back to the default", map[string]string{"APP_STREAM_REAUTH_SECONDS": "soon"}, restgw.DefaultStreamReauthInterval},
		{"empty falls back to the default", map[string]string{"APP_STREAM_REAUTH_SECONDS": ""}, restgw.DefaultStreamReauthInterval},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := restgw.StreamReauthIntervalFromEnv("APP", env(tc.raw)); got != tc.want {
				t.Errorf("interval = %v, want %v", got, tc.want)
			}
		})
	}
	if got := restgw.StreamReauthIntervalFromEnv("APP", nil); got != restgw.DefaultStreamReauthInterval {
		t.Errorf("nil getenv = %v, want the default", got)
	}
}

// TestWatchStreamAuth_TicketStreamSurvivesTheTick — the two features that
// shipped together and cancel each other out.
//
// A ticket is ONE-SHOT by contract: Redeem deletes it. The watchdog probes
// by re-running the surface's auth against the request it was given — and
// for a ticket-authed stream that request still carries only `?ticket=`,
// whose ticket was consumed at the handshake seconds earlier. So the first
// tick redeems nothing, reads ErrTicketInvalid, and cancels a stream whose
// principal was never revoked: every bearer'd browser WS dies at the
// default 300s with no transparent reconnect, and a raw EventSource
// reconnect replays the consumed ticket into a permanent 401.
//
// The stream must survive as long as the credential the
// ticket STOOD FOR is still good — which is what the watchdog is for.
func TestWatchStreamAuth_TicketStreamSurvivesTheTick(t *testing.T) {
	store := restgw.NewMemoryTicketStore()
	ticket, err := store.Issue(context.Background(), map[string]string{
		restgw.WSAuthTicketHeaderLabel: "Bearer still-valid",
	}, time.Minute)
	if err != nil {
		t.Fatalf("issue ticket: %v", err)
	}

	// Inner is the real credential check: it answers for the bearer the
	// ticket stood for, and never for a request with no Authorization.
	var innerCalls atomic.Int32
	inner := restgw.AuthFunc(func(_ context.Context, r *http.Request) (reqmeta.Principal, error) {
		innerCalls.Add(1)
		if r.Header.Get("Authorization") != "Bearer still-valid" {
			return reqmeta.Principal{}, errors.New("no credential")
		}
		return reqmeta.Principal{}, nil
	})
	authFn := restgw.NewWSAuth(restgw.WSAuthConfig{
		Inner:       inner,
		Modes:       []string{restgw.WSAuthModeHeader, restgw.WSAuthModeTicket},
		TicketStore: store,
	})

	// The handshake: the surface authenticates the upgrade request, which
	// consumes the ticket. This is exactly what serve.go does before the
	// generated handler runs.
	r := httptest.NewRequest(http.MethodGet, "/public/notes/live?ticket="+ticket, nil)
	if _, err := authFn(context.Background(), r); err != nil {
		t.Fatalf("handshake auth: %v", err)
	}

	// The watchdog then gets that same request — the generated handler
	// passes `r`.
	ctx, stop := restgw.WatchStreamAuth(context.Background(), authFn, r, 5*time.Millisecond)
	defer stop()

	if waitCancelled(ctx, 300*time.Millisecond) {
		t.Fatal("a ticket-authed stream was torn down by its own re-auth probe: the ticket was consumed at the handshake, so the probe re-presented a spent credential and read the failure as a revocation")
	}
	if innerCalls.Load() < 2 {
		t.Errorf("the probe never reached the real credential check (inner called %d times) — the watchdog must still be ASKING, not silently skipping", innerCalls.Load())
	}
}

// TestWatchStreamAuth_TicketOnlyModeSurvivesTheTick — the ticket-promotion
// fix, in the mode where it did not reach.
//
// The first fix promoted the redeemed credential onto the
// caller's request so a stream's re-auth probe would find it instead of a
// spent ticket. It only helped when `header` was ALSO an accepted mode: with
// `Modes: ["ticket"]` — documented, and the mode a browser-only surface
// wants — the probe carried the credential and the wrapper walked past it
// into the ticket branch, replayed the one-shot ticket, and tore down a
// stream whose principal was never revoked. The original outage, surviving
// in the fix.
func TestWatchStreamAuth_TicketOnlyModeSurvivesTheTick(t *testing.T) {
	store := restgw.NewMemoryTicketStore()
	ticket, err := store.Issue(context.Background(), map[string]string{
		restgw.WSAuthTicketHeaderLabel: "Bearer still-valid",
	}, time.Minute)
	if err != nil {
		t.Fatalf("issue ticket: %v", err)
	}

	var innerCalls atomic.Int32
	inner := restgw.AuthFunc(func(_ context.Context, r *http.Request) (reqmeta.Principal, error) {
		innerCalls.Add(1)
		if r.Header.Get("Authorization") != "Bearer still-valid" {
			return reqmeta.Principal{}, errors.New("no credential")
		}
		return reqmeta.Principal{}, nil
	})
	// TICKET ONLY — no header mode.
	authFn := restgw.NewWSAuth(restgw.WSAuthConfig{
		Inner:       inner,
		Modes:       []string{restgw.WSAuthModeTicket},
		TicketStore: store,
	})

	r := httptest.NewRequest(http.MethodGet, "/public/notes/live?ticket="+ticket, nil)
	if _, err := authFn(context.Background(), r); err != nil {
		t.Fatalf("handshake auth: %v", err)
	}

	ctx, stop := restgw.WatchStreamAuth(context.Background(), authFn, r, 5*time.Millisecond)
	defer stop()

	if waitCancelled(ctx, 300*time.Millisecond) {
		t.Fatal("a ticket-only stream was torn down by its own re-auth probe — the promoted credential is not recognised when `header` is not an accepted mode, so the probe replayed the spent ticket")
	}
	if innerCalls.Load() < 2 {
		t.Errorf("the probe never reached the real credential check (inner called %d times)", innerCalls.Load())
	}
}

// TestWSAuth_TicketOnlyStillRefusesAClientSuppliedBearer — the other
// direction. Recognising the credential WE promoted must not turn into
// accepting one the caller sent: ticket-only mode exists to require a
// ticket, and a bare bearer must still be refused.
func TestWSAuth_TicketOnlyStillRefusesAClientSuppliedBearer(t *testing.T) {
	store := restgw.NewMemoryTicketStore()
	defer store.Close()

	inner := restgw.AuthFunc(func(context.Context, *http.Request) (reqmeta.Principal, error) { return reqmeta.Principal{}, nil })
	authFn := restgw.NewWSAuth(restgw.WSAuthConfig{
		Inner:       inner,
		Modes:       []string{restgw.WSAuthModeTicket},
		TicketStore: store,
	})

	// A caller presenting a bearer directly, with no ticket.
	r := httptest.NewRequest(http.MethodGet, "/public/notes/live", nil)
	r.Header.Set("Authorization", "Bearer sneaked-in")
	if _, err := authFn(context.Background(), r); err == nil {
		t.Error("ticket-only mode accepted a client-supplied bearer — the marker must recognise only what this wrapper itself promoted")
	}

	// And a caller guessing the marker header name gets nowhere: the VALUE
	// is a per-instance nonce that never leaves the process.
	r2 := httptest.NewRequest(http.MethodGet, "/public/notes/live", nil)
	r2.Header.Set("Authorization", "Bearer sneaked-in")
	r2.Header.Set("X-W17-Ticket-Promoted", "guessed")
	if _, err := authFn(context.Background(), r2); err == nil {
		t.Error("a guessed marker value was accepted — the nonce is the secret, not the header name")
	}
}
