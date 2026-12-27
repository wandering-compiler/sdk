package egress

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc/codes"

	"github.com/wandering-compiler/sdk/go/lib/httpheader"
	"github.com/wandering-compiler/sdk/go/lib/sysevents"
)

// The client-credentials grant (auth=oauth2_cc, RFC 6749 section 4.4).
//
// A client trades its id and secret at the DSN's token_url for a bearer
// token and sends that token with every call until it nears expiry. The
// cache below holds one token per credential: the DSN's, or each customer's
// for a per-call client (keyed by a hash of the id, secret and token-request
// fields, so the secret is not a map key anywhere). Calls that need a token
// while one is being fetched wait for that fetch instead of starting their
// own, so a burst at expiry costs one token request. A 401 from the upstream
// drops the token and the call is tried once more with a new one (call.go).

// Reasons of a token-endpoint failure.
const (
	// ReasonTokenRefused: the token endpoint refused the client's
	// credentials (invalid_client, unauthorized_client, invalid_scope, …).
	ReasonTokenRefused = "TOKEN_REFUSED" //nolint:gosec // G101: a reason code, not a credential
	// ReasonTokenUndecodable: the token endpoint answered 2xx without a
	// bearer access_token.
	ReasonTokenUndecodable = "TOKEN_UNDECODABLE" //nolint:gosec // G101: a reason code, not a credential
)

const (
	// maxTokens bounds the cache of a per-call client: one entry per
	// customer, dropped when expired, and beyond the bound the oldest goes.
	maxTokens = 4096
	// defaultTokenLifetime is assumed for a token whose response names no
	// expires_in: the endpoint did not say, so it is fetched again soon
	// rather than kept forever.
	defaultTokenLifetime = 10 * time.Minute
	// renewAhead is how long before its expiry a token is replaced, at most
	// half its lifetime: a call must not set out with a token that dies on
	// the way.
	renewAhead = time.Minute
	// maxTokenBody caps the token endpoint's answer.
	maxTokenBody = 64 << 10
)

// now is the clock the cache reads; tests move it.
var now = time.Now

type tokenEntry struct {
	mu      sync.Mutex // held while the entry's token is fetched
	token   string
	renewAt time.Time
	used    time.Time
}

type tokenCache struct {
	mu      sync.Mutex
	entries map[string]*tokenEntry
}

func newTokenCache() *tokenCache { return &tokenCache{entries: map[string]*tokenEntry{}} }

// cacheKey is the credential's identity: a hash of everything the token
// request sends that differs between credentials.
func cacheKey(cv callEnv) string {
	h := sha256.New()
	_, _ = io.WriteString(h, cv.clientID)
	_, _ = h.Write([]byte{0})
	_, _ = io.WriteString(h, cv.clientSecret)
	_, _ = h.Write([]byte{0})
	_, _ = io.WriteString(h, cv.tokenParams.Encode())
	_, _ = h.Write([]byte{0})
	_, _ = io.WriteString(h, cv.certID)
	return hex.EncodeToString(h.Sum(nil))
}

func (tc *tokenCache) entry(key string) *tokenEntry {
	tc.mu.Lock()
	defer tc.mu.Unlock()
	e := tc.entries[key]
	if e == nil {
		if len(tc.entries) >= maxTokens {
			tc.evict()
		}
		e = &tokenEntry{}
		tc.entries[key] = e
	}
	e.used = now()
	return e
}

// evict makes room: every expired entry goes, and if none had, the least
// recently used one. Called with tc.mu held.
func (tc *tokenCache) evict() {
	t := now()
	for k, e := range tc.entries {
		if !e.renewAt.IsZero() && t.After(e.renewAt) {
			delete(tc.entries, k)
		}
	}
	if len(tc.entries) < maxTokens {
		return
	}
	oldest, at := "", time.Time{}
	for k, e := range tc.entries {
		if oldest == "" || e.used.Before(at) {
			oldest, at = k, e.used
		}
	}
	delete(tc.entries, oldest)
}

// token is the credential's bearer token: the cached one while it is not
// due for renewal, otherwise a new one from the token endpoint.
func (tc *tokenCache) token(ctx context.Context, c *caller, cv callEnv) (string, error) {
	e := tc.entry(cacheKey(cv))
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.token != "" && now().Before(e.renewAt) {
		return e.token, nil
	}
	tok, lifetime, err := c.fetchToken(ctx, cv)
	if err != nil {
		return "", err
	}
	e.token = tok
	e.renewAt = now().Add(lifetime - min(renewAhead, lifetime/2))
	return tok, nil
}

// drop forgets tok if it is still the credential's token, so the next call
// fetches a new one (a call that already replaced it keeps the new one).
func (tc *tokenCache) drop(cv callEnv, tok string) {
	e := tc.entry(cacheKey(cv))
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.token == tok {
		e.token, e.renewAt = "", time.Time{}
	}
}

// tokenResponse is RFC 6749 section 5.1's success, and 5.2's error.
type tokenResponse struct {
	AccessToken      string          `json:"access_token"`
	TokenType        string          `json:"token_type"`
	ExpiresIn        json.RawMessage `json:"expires_in"`
	Error            string          `json:"error"`
	ErrorDescription string          `json:"error_description"`
}

// fetchToken runs one token request. A refusal of the credentials ends the
// call (stop); an unreachable or failing endpoint is a transport failure the
// call's own retries cover.
func (c *caller) fetchToken(ctx context.Context, cv callEnv) (string, time.Duration, error) {
	span := sysevents.OutboundFromContext(ctx)
	form := url.Values{"grant_type": {"client_credentials"}}
	if c.dsn.Scope != "" {
		form.Set("scope", c.dsn.Scope)
	}
	if c.dsn.Audience != "" {
		form.Set("audience", c.dsn.Audience)
	}
	for k, vs := range cv.tokenParams {
		form[k] = append([]string(nil), vs...)
	}
	if c.dsn.ClientAuthInBody {
		form.Set("client_id", cv.clientID)
		form.Set("client_secret", cv.clientSecret)
	}
	ctx, cancel := context.WithTimeout(ctx, c.timeout())
	defer cancel()
	r, err := http.NewRequestWithContext(ctx, http.MethodPost, c.dsn.TokenURL.String(), strings.NewReader(form.Encode()))
	if err != nil {
		return "", 0, stop(callError(codes.Internal, c.client, ReasonTokenRefused, "token request: "+transportText(err), nil))
	}
	c.dsn.applyHeaders(r.Header)
	r.Header.Set(httpheader.ContentType, "application/x-www-form-urlencoded")
	r.Header.Set(httpheader.Accept, "application/json")
	if !c.dsn.ClientAuthInBody {
		// RFC 6749 section 2.3.1: the id and secret are form-encoded before
		// they go into HTTP Basic.
		r.SetBasicAuth(url.QueryEscape(cv.clientID), url.QueryEscape(cv.clientSecret))
	}
	resp, err := cv.http.Do(r)
	if err != nil {
		span.Note("egress.token_request", sysevents.String("outcome", "transport"))
		return "", 0, tokenTransportError{transportText(err)}
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxTokenBody))
	if err != nil {
		return "", 0, tokenTransportError{transportText(err)}
	}
	span.Note("egress.token_request", sysevents.Int("http.response.status_code", resp.StatusCode))
	var tr tokenResponse
	_ = json.Unmarshal(raw, &tr)
	meta := map[string]string{"http_status": strconv.Itoa(resp.StatusCode)}
	if tr.Error != "" {
		meta["error"] = truncate([]byte(tr.Error), 200)
	}
	if tr.ErrorDescription != "" {
		meta["error_description"] = truncate([]byte(tr.ErrorDescription), maxErrorBody)
	}
	switch {
	case resp.StatusCode/100 == 2:
	case resp.StatusCode >= 500 || resp.StatusCode == http.StatusTooManyRequests:
		return "", 0, tokenTransportError{"token endpoint answered HTTP " + strconv.Itoa(resp.StatusCode)}
	default:
		// The endpoint refused the credentials. A customer's own (per call)
		// are the caller's to fix; the DSN's are this deployment's.
		code := codes.Internal
		if c.dsn.PerCall {
			code = codes.InvalidArgument
		}
		return "", 0, stop(callError(code, c.client, ReasonTokenRefused,
			"the token endpoint refused the client credentials (HTTP "+strconv.Itoa(resp.StatusCode)+")", meta))
	}
	if tr.AccessToken == "" || (tr.TokenType != "" && !strings.EqualFold(tr.TokenType, "bearer")) {
		return "", 0, stop(callError(codes.Internal, c.client, ReasonTokenUndecodable,
			"the token endpoint's answer has no bearer access_token", meta))
	}
	return tr.AccessToken, tokenLifetime(tr.ExpiresIn), nil
}

// tokenLifetime reads expires_in, a number of seconds (some endpoints send it
// as a string); absent or unreadable, defaultTokenLifetime.
func tokenLifetime(raw json.RawMessage) time.Duration {
	s := strings.Trim(strings.TrimSpace(string(raw)), `"`)
	if n, err := strconv.ParseInt(s, 10, 64); err == nil && n > 0 {
		return time.Duration(n) * time.Second
	}
	return defaultTokenLifetime
}

// tokenTransportError is a token endpoint that could not be reached or
// failed on its side: the call treats it as a transport failure and retries
// it as it would its own.
type tokenTransportError struct{ msg string }

func (e tokenTransportError) Error() string { return "token endpoint: " + e.msg }

// mergeParams is the DSN's token-request fields overlaid with the call's.
func mergeParams(dsn, call url.Values) url.Values {
	if len(call) == 0 {
		return dsn
	}
	out := url.Values{}
	keys := make([]string, 0, len(dsn))
	for k := range dsn {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		out[k] = append([]string(nil), dsn[k]...)
	}
	for k, v := range call {
		out[k] = append([]string(nil), v...)
	}
	return out
}
