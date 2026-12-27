package mcp

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"strconv"
	"sync"
	"time"

	mcpserver "github.com/mark3labs/mcp-go/server"

	"github.com/wandering-compiler/sdk/go/lib/httpheader"
)

// The streamable HTTP transport keeps a session for every `initialize` (and
// for every notification stream a GET opens) until the client sends DELETE.
// Nothing makes a client send it — a crashed client, a reconnecting one or a
// hostile one simply does not — and each session holds about 10 KiB of
// channels and maps, so without a bound a stream of ~200-byte POSTs grows the
// process until it is restarted. Three bounds close that: a session idle for
// the TTL is ended, and the live sessions are capped in total and per client
// address.
//
// The idle sweep is this package's, not mcp-go's WithSessionIdleTTL: mcp-go's
// records the last activity of every session id a request names, live or not
// — a key per forged id until the sweep — while this one tracks only the
// sessions it counted, and ends one the way a client would, with a DELETE
// through the transport, which drops all of its state.

const (
	// DefaultSessionIdleTTL is how long a session may go without a request
	// (and without an open notification stream) before it is ended. A
	// client that comes back later initializes again.
	DefaultSessionIdleTTL = 30 * time.Minute
	// DefaultMaxSessions caps the live sessions of one process (~100 MiB).
	DefaultMaxSessions = 10000
	// DefaultMaxSessionsPerAddress caps the live sessions of one client
	// address, so one address cannot take the whole of DefaultMaxSessions.
	DefaultMaxSessionsPerAddress = 100
)

// Environment overrides of the session bounds. Only a positive whole number
// is read; any other value keeps the default — a bound cannot be switched off.
const (
	SessionIdleSecondsEnv    = "W17_MCP_SESSION_IDLE_SECONDS"
	MaxSessionsEnv           = "W17_MCP_MAX_SESSIONS"
	MaxSessionsPerAddressEnv = "W17_MCP_MAX_SESSIONS_PER_ADDRESS"
)

// SessionLimits bounds the sessions of the streamable HTTP transport. A zero
// field takes its environment override, else its default.
type SessionLimits struct {
	IdleTTL       time.Duration
	Max           int
	MaxPerAddress int
}

// SetSessionLimits sets the session bounds of the HTTP transport. Must be
// called before ServeStreamableHTTP.
func (s *Server) SetSessionLimits(l SessionLimits) { s.sessionLimits = l }

func (s *Server) resolvedSessionLimits() SessionLimits {
	l := s.sessionLimits
	if l.IdleTTL <= 0 {
		l.IdleTTL = time.Duration(envPositive(SessionIdleSecondsEnv, int(DefaultSessionIdleTTL/time.Second))) * time.Second
	}
	if l.Max <= 0 {
		l.Max = envPositive(MaxSessionsEnv, DefaultMaxSessions)
	}
	if l.MaxPerAddress <= 0 {
		l.MaxPerAddress = envPositive(MaxSessionsPerAddressEnv, DefaultMaxSessionsPerAddress)
	}
	return l
}

func envPositive(name string, def int) int {
	if n, err := strconv.Atoi(os.Getenv(name)); err == nil && n > 0 {
		return n
	}
	return def
}

// sessionGuard counts the transport's registered sessions per client address,
// refuses a request that would register one more past a cap, and ends the
// sessions that went idle.
//
// A request that may register a session (an `initialize` POST, a GET for a
// session not yet live) reserves a slot before it reaches mcp-go; the
// session-registration hook turns the reservation into a live session, and a
// reservation the request did not use is given back when it returns. A
// session leaves the count when mcp-go unregisters it — on DELETE (the
// client's or the sweep's) or at the end of the GET stream that opened it.
type sessionGuard struct {
	mu           sync.Mutex
	max, perAddr int
	total        int            // live sessions + open reservations
	byAddr       map[string]int // the same, per address
	live         map[string]*liveSession
	now          func() time.Time
}

type liveSession struct {
	addr    string
	last    time.Time
	streams int // notification streams (GETs) open on it
	// cred is the fingerprint of the credential the session was opened
	// with (credentialFingerprint): a request naming the session with
	// another credential is answered as if the session did not exist.
	cred credFingerprint
}

// credFingerprint is a SHA-256 over the credential headers of a request.
type credFingerprint [sha256.Size]byte

// boundCredentialHeaders are the request headers a session is bound to:
// the credentials that stay the same from request to request. DPoP is a
// credential too, but a fresh proof signs every request — the token it
// proves is bound by Authorization already. W17-Basic-Auth is the
// environment gate's, not the caller's identity.
//
// Cookie counts only on a request that carries none of the others: a load
// balancer's sticky cookie, or one that rotates, beside a token is no
// credential, and binding to it would end the session of its own owner.
var boundCredentialHeaders = []string{httpheader.Authorization, "Proxy-Authorization", "X-Api-Key"}

// credentialFingerprint binds a session to the credential of the request
// that opened it (MCP specification, security best practices: "session
// hijacking" — a server binds a session id to the user it was issued to).
// A session id leaked to, or guessed by, another caller is then worth
// nothing to it: its requests on that session are refused as on an unknown
// one. Only a digest is kept, never the credential. A client whose token is
// refreshed mid-session is answered 404 for the old session and
// re-initializes, as the specification has a client do on a 404.
func credentialFingerprint(h http.Header) credFingerprint {
	d := sha256.New()
	names, found := boundCredentialHeaders, false
	for _, name := range names {
		found = found || len(h.Values(name)) > 0
	}
	if !found {
		names = []string{httpheader.Cookie}
	}
	for _, name := range names {
		for _, v := range h.Values(name) {
			_, _ = io.WriteString(d, name)
			_, _ = d.Write([]byte{0})
			_, _ = io.WriteString(d, v)
			_, _ = d.Write([]byte{0})
		}
		_, _ = d.Write([]byte{1})
	}
	var fp credFingerprint
	d.Sum(fp[:0])
	return fp
}

type credCtxKey struct{}

func newSessionGuard() *sessionGuard {
	return &sessionGuard{byAddr: map[string]int{}, live: map[string]*liveSession{}, now: time.Now}
}

type sessionReservation struct {
	addr   string
	stream bool   // a GET: the session lives while the request runs
	id     string // set when a session took it
	used   bool
	cred   credFingerprint
}

type reservationCtxKey struct{}

// reserve takes a slot for addr; ok=false when a cap is reached, perAddr
// telling which one.
func (g *sessionGuard) reserve(addr string, stream bool, cred credFingerprint) (res *sessionReservation, ok, perAddr bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.byAddr[addr] >= g.perAddr {
		return nil, false, true
	}
	if g.total >= g.max {
		return nil, false, false
	}
	g.total++
	g.byAddr[addr]++
	return &sessionReservation{addr: addr, stream: stream, cred: cred}, true, false
}

// settle gives back a reservation no session took, and ends the stream a GET
// session held.
func (g *sessionGuard) settle(res *sessionReservation) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if !res.used {
		g.releaseLocked(res.addr)
		return
	}
	if ls, ok := g.live[res.id]; ok && res.stream {
		ls.streams--
		ls.last = g.now()
	}
}

func (g *sessionGuard) releaseLocked(addr string) {
	g.total--
	if g.byAddr[addr]--; g.byAddr[addr] <= 0 {
		delete(g.byAddr, addr)
	}
}

// touch records a request on a live session and reports whether it is live.
// A GET (stream) keeps the session busy until done is called. foreign
// reports a live session opened with another credential than cred: the
// request is not the session's, and nothing is recorded.
func (g *sessionGuard) touch(id string, stream bool, cred credFingerprint) (live, foreign bool, done func()) {
	g.mu.Lock()
	defer g.mu.Unlock()
	ls, ok := g.live[id]
	if !ok {
		return false, false, func() {}
	}
	if subtle.ConstantTimeCompare(ls.cred[:], cred[:]) != 1 {
		return false, true, func() {}
	}
	ls.last = g.now()
	if !stream {
		return true, false, func() {}
	}
	ls.streams++
	return true, false, func() {
		g.mu.Lock()
		defer g.mu.Unlock()
		if ls, ok := g.live[id]; ok {
			ls.streams--
			ls.last = g.now()
		}
	}
}

// registered is mcp-go's session-registration hook: the reservation in ctx
// becomes the session's slot. A session registered without one (a path that
// reserved nothing) is counted too, so the count never drifts below what is
// live.
func (g *sessionGuard) registered(ctx context.Context, session mcpserver.ClientSession) {
	id := session.SessionID()
	g.mu.Lock()
	defer g.mu.Unlock()
	if _, dup := g.live[id]; dup {
		return
	}
	ls := &liveSession{last: g.now()}
	if res, ok := ctx.Value(reservationCtxKey{}).(*sessionReservation); ok && !res.used {
		res.used, res.id = true, id
		ls.addr, ls.cred = res.addr, res.cred
		if res.stream {
			ls.streams = 1
		}
	} else {
		ls.addr, _ = ctx.Value(clientAddrCtxKey{}).(string)
		if cred, ok := ctx.Value(credCtxKey{}).(credFingerprint); ok {
			ls.cred = cred
		} else {
			// No request credential to bind to: a session no request can
			// match, never one every request matches.
			_, _ = rand.Read(ls.cred[:])
		}
		g.total++
		g.byAddr[ls.addr]++
	}
	g.live[id] = ls
}

// unregistered is mcp-go's session-unregistration hook.
func (g *sessionGuard) unregistered(_ context.Context, session mcpserver.ClientSession) {
	id := session.SessionID()
	g.mu.Lock()
	defer g.mu.Unlock()
	ls, ok := g.live[id]
	if !ok {
		return
	}
	delete(g.live, id)
	g.releaseLocked(ls.addr)
}

// count reports the live sessions and open reservations.
func (g *sessionGuard) count() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.total
}

// idle lists the sessions with no open stream and no request for ttl.
func (g *sessionGuard) idle(ttl time.Duration) []string {
	g.mu.Lock()
	defer g.mu.Unlock()
	now := g.now()
	var ids []string
	for id, ls := range g.live {
		if ls.streams <= 0 && now.Sub(ls.last) >= ttl {
			ids = append(ids, id)
		}
	}
	return ids
}

// sweep ends every idle session until ctx ends, checking every ttl/2: a
// session is ended at most 1.5 × ttl after its last request. end is a DELETE
// through the transport, so mcp-go drops the session's whole state and the
// unregistration hook frees its slot.
func (g *sessionGuard) sweep(ctx context.Context, ttl time.Duration, end func(id string)) {
	t := time.NewTicker(max(ttl/2, 10*time.Millisecond))
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			for _, id := range g.idle(ttl) {
				end(id)
			}
		}
	}
}

// middleware refuses a session-creating request past a cap: 429 when the
// caller's address holds its share, 503 when the process is full; both with
// Retry-After and a JSON-RPC error body. Requests on a live session pass and
// count as activity — when they carry the credential the session was opened
// with; with another one (or none) they are answered 404, as on a session
// that does not exist, whatever the method: a caller holding another's
// session id can neither use it, nor read its notification stream, nor end
// it with DELETE, nor learn that it is live.
func (g *sessionGuard) middleware(next http.Handler, addrOf func(*http.Request) string) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		stream := r.Method == http.MethodGet
		cred := credentialFingerprint(r.Header)
		if id := r.Header.Get(mcpserver.HeaderKeySessionID); id != "" {
			live, foreign, done := g.touch(id, stream, cred)
			if foreign {
				writeJSONRPCError(w, http.StatusNotFound, "session not found")
				return
			}
			if live {
				defer done()
				next.ServeHTTP(w, r)
				return
			}
		}
		ctx := context.WithValue(r.Context(), credCtxKey{}, cred)
		if !mayCreateSession(r) {
			next.ServeHTTP(w, r.WithContext(ctx))
			return
		}
		res, ok, perAddr := g.reserve(addrOf(r), stream, cred)
		if !ok {
			code, msg := http.StatusServiceUnavailable, "too many MCP sessions on this server"
			if perAddr {
				code, msg = http.StatusTooManyRequests, "too many MCP sessions from this address"
			}
			w.Header()[httpheader.RetryAfter] = []string{"60"}
			writeJSONRPCError(w, code, msg)
			return
		}
		defer g.settle(res)
		next.ServeHTTP(w, r.WithContext(context.WithValue(ctx, reservationCtxKey{}, res)))
	})
}

// writeJSONRPCError answers code with a JSON-RPC error body.
func writeJSONRPCError(w http.ResponseWriter, code int, msg string) {
	w.Header()[httpheader.ContentType] = []string{"application/json"}
	w.WriteHeader(code)
	body, _ := json.Marshal(map[string]any{
		"jsonrpc": "2.0", "id": nil,
		"error": map[string]any{"code": -32000, "message": msg},
	})
	_, _ = w.Write(body)
}

// mayCreateSession reports whether mcp-go could register a new session for a
// request not on a live session: an `initialize` POST (decided from the body
// the way mcp-go decides it; the body — already capped by limitBody — is read
// here and put back), or any GET. Everything else keeps no session.
func mayCreateSession(r *http.Request) bool {
	switch r.Method {
	case http.MethodGet:
		return true
	case http.MethodPost:
		if r.Body == nil {
			return false
		}
		body, err := io.ReadAll(r.Body)
		r.Body = io.NopCloser(bytes.NewReader(body))
		if err != nil {
			// mcp-go answers the read error itself; it cannot parse an
			// initialize out of a body cut short either.
			return false
		}
		var msg struct {
			Method string `json:"method"`
		}
		return json.Unmarshal(body, &msg) == nil && msg.Method == "initialize"
	}
	return false
}

// hook wires g into the server's hooks.
func (g *sessionGuard) hook(h *mcpserver.Hooks) {
	h.AddOnRegisterSession(g.registered)
	h.AddOnUnregisterSession(g.unregistered)
}

// endSession ends one session through the transport, as a client's DELETE
// would.
func endSession(transport http.Handler, id string) {
	r, _ := http.NewRequestWithContext(context.Background(), http.MethodDelete, EndpointPath, http.NoBody)
	r.Header.Set(mcpserver.HeaderKeySessionID, id)
	transport.ServeHTTP(discardResponse{h: http.Header{}}, r)
}

// discardResponse is the ResponseWriter of an internal request.
type discardResponse struct{ h http.Header }

func (d discardResponse) Header() http.Header         { return d.h }
func (d discardResponse) Write(b []byte) (int, error) { return len(b), nil }
func (d discardResponse) WriteHeader(int)             {}
