package egress

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/hex"
	"errors"
	"github.com/aws/aws-sdk-go-v2/aws"
	"io"
	"maps"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"

	"github.com/wandering-compiler/sdk/go/lib/egress/wire"
	"github.com/wandering-compiler/sdk/go/lib/httpheader"
	"github.com/wandering-compiler/sdk/go/lib/sysevents"
	w17pb "github.com/wandering-compiler/sdk/go/pb/w17"
)

// The call policy's defaults. A DSN overrides the attempt timeout, the
// attempt count and the whole call's deadline; the rest is fixed.
const (
	DefaultTimeout     = 10 * time.Second
	DefaultMaxAttempts = 3
	// TotalTimeout bounds the whole call, every attempt and back-off
	// included: counting attempts alone still allows an unbounded stall.
	TotalTimeout = 30 * time.Second
	// MaxResponseBytes caps a response body, enforced while reading.
	MaxResponseBytes = 10 << 20

	backoffBase = 200 * time.Millisecond
	// backoffCap caps one back-off, Retry-After included: an uncapped
	// exponential sleeps for hours by attempt fifteen.
	backoffCap = 5 * time.Second
)

// sleep waits d or until ctx is done; a variable so tests need not wait.
var sleep = func(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// method is one egress call of a client: what its options say about the
// HTTP request, read once at registration.
type method struct {
	client string
	name   string // the proto method name, for hooks
	call   *w17pb.EgressCall
}

// caller makes the calls of one client.
type caller struct {
	client string
	dsn    *DSN
	http   *http.Client
	// budget suspends a dynamic client's failing destinations; nil for a
	// fixed one.
	budget *budgets
	// tokens holds the client-credentials grant's tokens; nil for every
	// other auth scheme.
	tokens *tokenCache
	// aws signs every request of an auth=aws_sigv4 client (sigv4.go);
	// awsErr is why there is no provider (the default chain did not load).
	aws    aws.CredentialsProvider
	awsErr error
	// certs are the clients presenting the certificates calls brought, for
	// a DSN with tls_cert=per_call; nil otherwise (tlscert.go).
	certs *certClients
	// certErr is why a per-call certificate cannot be presented: the
	// transport is one this package did not build.
	certErr string
	// limits holds each destination host's adaptive concurrency limit,
	// which every HTTP attempt waits under; nil with `max_parallel=0`.
	limits *limiters
}

// callEnv is what one call goes to and sends: the DSN's, or what came with
// the call (calltime.go).
type callEnv struct {
	base *url.URL
	// exact is a per-call destination as it was given: an operation at `/`
	// goes there and appends nothing (a webhook to the URL a customer
	// registered). Nil for a DSN's base.
	exact                      *url.URL
	token, user, password, key string
	// The client-credentials grant's id, secret and extra token-request
	// fields; token above is then the bearer token they were traded for.
	clientID, clientSecret string
	tokenParams            url.Values
	// http sends the call: the caller's, or the one presenting the client
	// certificate the call brought; certID is that certificate's identity
	// ("" for none, or the DSN's own).
	http   *http.Client
	certID string
}

func newCaller(client string, dsn *DSN, rt http.RoundTripper, tlsConf *tls.Config) *caller {
	if rt == nil {
		t := http.DefaultTransport.(*http.Transport).Clone()
		if tlsConf != nil {
			t.TLSClientConfig = tlsConf.Clone()
		}
		if dsn.ClientCert != nil {
			// The deployment's own certificate, in every handshake.
			t.TLSClientConfig = withCertificate(t.TLSClientConfig, dsn.ClientCert)
		}
		// The proxy is the DSN's or none: the environment's HTTP_PROXY is
		// not this client's configuration.
		t.Proxy = nil
		if dsn.Proxy != nil {
			t.Proxy = http.ProxyURL(dsn.Proxy)
		}
		if dsn.Dynamic {
			// Every dial of a destination the caller's data chose is held to
			// the address policy, after resolution.
			t.DialContext = guardedDialer(dsn.Allow).DialContext
		}
		rt = t
	}
	c := &caller{client: client, dsn: dsn, http: &http.Client{
		Transport: rt,
		// A redirect is the upstream's answer, not a second request this
		// client decided to make — with the credential — elsewhere. For a
		// dynamic client it is also how an allowed destination would point
		// the call at an address the policy refuses.
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}
	if dsn.Dynamic {
		c.budget = newBudgets(dsn.Budget, dsn.Cooldown)
	}
	if dsn.Auth == AuthOAuth2CC {
		c.tokens = newTokenCache()
	}
	if dsn.Auth == AuthAWSSigV4 {
		c.aws, c.awsErr = sigv4Credentials(dsn)
	}
	c.limits = newLimiters(client, dsn)
	if dsn.CertPerCall {
		if t, ok := rt.(*http.Transport); ok {
			c.certs = &certClients{base: t, byCert: map[string]*http.Client{}, redirct: c.http.CheckRedirect}
		} else {
			c.certErr = "the client's transport was replaced (WithTransport), so a certificate that comes with the call cannot be presented"
		}
	}
	return c
}

// resolve is the call's destination and credential: the DSN's, or the ones
// the call brought (Bind) for a client that takes them per call. A per-call
// client called without them — through a connection of the project's own,
// say — is refused, never sent without.
func (c *caller) resolve(ctx context.Context) (callEnv, error) {
	cv := callEnv{base: c.dsn.Base, token: c.dsn.Token, user: c.dsn.User, password: c.dsn.Password, key: c.dsn.Key,
		clientID: c.dsn.ClientID, clientSecret: c.dsn.ClientSecret, tokenParams: c.dsn.TokenParams, http: c.http}
	v := callValuesOf(ctx)
	if c.dsn.Dynamic {
		if v.dest == nil || v.dest.base == nil {
			return cv, callError(codes.FailedPrecondition, c.client, ReasonNoDestination,
				"the client's destination comes with the call, and this call brought none (call it through the project's egress getter)", nil)
		}
		cv.base, cv.exact = v.dest.base, v.dest.exact
	}
	if c.dsn.PerCall {
		cr := v.cred
		if cr == nil || cr.empty() {
			return cv, callError(codes.FailedPrecondition, c.client, ReasonNoCredential,
				"the client's credential comes with the call, and this call brought none (call it through the project's egress getter)", nil)
		}
		if cr.auth != c.dsn.Auth {
			return cv, callError(codes.InvalidArgument, c.client, ReasonNoCredential,
				"the call brought a "+string(cr.auth)+" credential; the client's DSN says auth="+string(c.dsn.Auth), nil)
		}
		cv.token, cv.user, cv.password, cv.key = cr.token, cr.user, cr.password, cr.key
		if cr.auth == AuthOAuth2CC {
			cv.clientID, cv.clientSecret = cr.clientID, cr.clientSecret
			cv.tokenParams = mergeParams(c.dsn.TokenParams, cr.tokenParams)
		}
	}
	switch cr := v.cred; {
	case c.dsn.CertPerCall && !c.dsn.PerCall && cr != nil && cr.auth != "":
		return cv, callError(codes.InvalidArgument, c.client, ReasonNoCredential,
			"the call brought a "+string(cr.auth)+" credential; the client's DSN carries its own and takes only the TLS client certificate with the call (egress.ClientCertificate)", nil)
	case c.dsn.CertPerCall:
		if cr == nil || cr.cert == nil {
			return cv, callError(codes.FailedPrecondition, c.client, ReasonNoCredential,
				"the client's TLS client certificate comes with the call, and this call brought none (egress.ClientCertificate, or WithClientCertificate on its credential)", nil)
		}
		if c.certs == nil {
			return cv, callError(codes.Internal, c.client, ReasonUnconfigured, c.certErr, nil)
		}
		cv.http, cv.certID = c.certs.client(cr.cert), certID(cr.cert)
	case cr != nil && cr.cert != nil:
		// Never silently dropped: the caller meant it to be presented.
		return cv, callError(codes.InvalidArgument, c.client, ReasonNoCredential,
			"the call brought a TLS client certificate; the client's DSN does not take one (tls_cert=per_call)", nil)
	}
	return cv, nil
}

func (c *caller) timeout() time.Duration {
	if c.dsn.Timeout > 0 {
		return c.dsn.Timeout
	}
	return DefaultTimeout
}

func (c *caller) maxAttempts() int {
	if c.dsn.MaxAttempts > 0 {
		return c.dsn.MaxAttempts
	}
	return DefaultMaxAttempts
}

// do makes one call: in is the request message, out receives the decoded
// success body.
func (c *caller) do(ctx context.Context, m *method, in, out proto.Message) error {
	cv, err := c.resolve(ctx)
	if err != nil {
		return err
	}
	if c.budget != nil {
		if err := c.budget.admit(c.client, cv.base.Host); err != nil {
			return err
		}
	}
	// A SOAP call has no path of its own (every operation POSTs to the
	// endpoint): its operation names it.
	where := m.call.GetPath()
	if wire.IsSOAP(m.call) {
		where = m.call.GetOperationId()
	}
	// The call is a CLIENT span: a system event of the process's recorder,
	// and with observx linked (w17 0.2 and older) the OTel client span.
	ctx, span := sysevents.StartOutbound(ctx, c.client, sysevents.OutboundOptions{
		Name:          c.client + " " + m.call.GetMethod() + " " + where,
		Method:        m.call.GetMethod(),
		URLTemplate:   where,
		ServerAddress: cv.base.Host,
		AttemptsKey:   "w17.egress.attempts",
	})
	err = c.attempts(ctx, span, m, in, out, cv)
	if c.budget != nil {
		c.budget.record(cv.base.Host, err)
	}
	span.End(err)
	return err
}

func (c *caller) attempts(ctx context.Context, span *sysevents.Outbound, m *method, in, out proto.Message, cv callEnv) error {
	ctx, cancel := context.WithTimeout(ctx, c.dsn.CallDeadline())
	defer cancel()

	soap := wire.IsSOAP(m.call)
	req, body, contentType, err := encodeRequest(m.call, in)
	if err != nil {
		return callError(codes.InvalidArgument, c.client, ReasonBadRequest, err.Error(), nil)
	}
	target, err := c.target(m.call, req, cv)
	if err != nil {
		return callError(codes.InvalidArgument, c.client, ReasonBadRequest, err.Error(), nil)
	}

	retryable := idempotent(m.call.GetMethod()) || m.call.GetIdempotent()
	if h := m.call.GetIdempotencyHeader(); h != "" {
		// One key per call, every attempt reusing it, unless the caller
		// chose one.
		if req.Header.Get(h) == "" {
			req.Header.Set(h, newKey())
		}
		retryable = true
	}
	max := 1
	if retryable {
		max = c.maxAttempts()
	}

	renewed := false
	for attempt := 1; ; attempt++ {
		var status int
		var respBody []byte
		var location string
		var wait time.Duration
		var err error
		if c.tokens != nil {
			// The grant's token, cached or fetched now; a failure to get one
			// is this attempt's failure.
			if cv.token, err = c.tokens.token(ctx, c, cv); err == nil {
				status, respBody, location, wait, err = c.limitedAttempt(ctx, m, target, req.Header, body, contentType, out, cv)
			}
		} else {
			status, respBody, location, wait, err = c.limitedAttempt(ctx, m, target, req.Header, body, contentType, out, cv)
		}
		span.SetAttempts(attempt)
		if err == nil && wire.Accepted(m.call, status) {
			span.SetHTTPStatus(status)
			return nil
		}
		if err == nil && status == http.StatusUnauthorized && c.tokens != nil && !renewed {
			// The upstream refused a token the cache still held (revoked,
			// or its clock disagrees about expiry): drop it, fetch a new one
			// and try once more. The request was refused before it was
			// processed, so repeating it is safe even when it is not
			// idempotent; the second 401 is the answer.
			renewed = true
			c.tokens.drop(cv, cv.token)
			span.Note("egress.token_renewed", sysevents.String("cause", "HTTP 401"))
			attempt--
			continue
		}
		var final error
		var cause string
		var stopped stopError
		switch {
		case errors.As(err, &stopped):
			return stopped.err
		case err != nil && ctx.Err() != nil:
			return c.ended(ctx, attempt, "")
		case err != nil:
			msg := transportText(err)
			cause = "transport: " + msg
			final = callError(codes.Unavailable, c.client, ReasonTransport, "upstream unreachable: "+msg,
				map[string]string{"attempts": strconv.Itoa(attempt)})
		default:
			span.SetHTTPStatus(status)
			cause = "HTTP " + strconv.Itoa(status)
			final = httpError(c.client, status, attempt, respBody, location, c.dsn.PerCall)
			if soap {
				if f, ok := wire.ParseFault(respBody); ok {
					// A fault is the service's answer, not a wire failure:
					// a Client one never improves by repeating.
					cause = "SOAP fault " + f.Code
					final = faultError(c.client, status, attempt, f)
					if f.ClientFault() {
						return final
					}
				}
			}
			if !retryStatus(status) {
				return final
			}
		}
		limit := max
		var te tokenTransportError
		if errors.As(err, &te) {
			// The token request failed: nothing reached the upstream, so
			// repeating is safe for any call.
			limit = c.maxAttempts()
		}
		if attempt >= limit {
			return final
		}
		d := backoff(attempt)
		if wait > 0 {
			d = min(wait, backoffCap)
		}
		// Every retry is visible: a swallowed one makes a wedged client
		// look like an idle healthy one.
		span.Note("egress.retry",
			sysevents.Int("attempt", attempt),
			sysevents.String("cause", cause),
			sysevents.String("backoff", d.String()),
		)
		if sleep(ctx, d) != nil {
			return c.ended(ctx, attempt, cause)
		}
	}
}

// ended is the error of a call whose context ran out — the caller's
// deadline or the call's total one, or the caller went away: that is the
// answer, not the upstream. last is the failure the call was waiting to
// retry, if any.
func (c *caller) ended(ctx context.Context, attempts int, last string) error {
	code := codes.DeadlineExceeded
	if errors.Is(ctx.Err(), context.Canceled) {
		code = codes.Canceled
	}
	meta := map[string]string{"attempts": strconv.Itoa(attempts)}
	if last != "" {
		meta["last_failure"] = last
	}
	return callError(code, c.client, ReasonTransport, "call ended: "+ctx.Err().Error(), meta)
}

// stopError wraps an error that ends the call as it is, without a retry: a
// hook's refusal, a body over the cap, an undecodable success.
type stopError struct{ err error }

func (e stopError) Error() string { return e.err.Error() }

func stop(err error) error { return stopError{err} }

// limitedAttempt is attempt under the destination host's concurrency limit:
// it waits for a slot (a ctx that ends meanwhile is the call's end, as
// during a back-off) and reports the attempt's outcome to the limit.
func (c *caller) limitedAttempt(ctx context.Context, m *method, target *url.URL, header http.Header, body []byte, contentType string, out proto.Message, cv callEnv) (status int, failBody []byte, location string, wait time.Duration, err error) {
	if c.limits == nil {
		return c.attempt(ctx, m, target, header, body, contentType, out, cv)
	}
	tok, err := c.limits.forHost(target.Host).Acquire(ctx)
	if err != nil {
		return 0, nil, "", 0, err
	}
	status, failBody, location, wait, err = c.attempt(ctx, m, target, header, body, contentType, out, cv)
	tok.Done(limitOutcome(status, err))
	return status, failBody, location, wait, err
}

// attempt sends the request once. It returns the status and, for a failure,
// the (capped) body; for a success it decodes into out. wait is the
// upstream's Retry-After, zero when it sent none.
func (c *caller) attempt(ctx context.Context, m *method, target *url.URL, header http.Header, body []byte, contentType string, out proto.Message, cv callEnv) (status int, failBody []byte, location string, wait time.Duration, err error) {
	ctx, cancel := context.WithTimeout(ctx, c.timeout())
	defer cancel()
	var rd io.Reader
	if body != nil {
		rd = bytes.NewReader(body)
	}
	r, err := http.NewRequestWithContext(ctx, m.call.GetMethod(), target.String(), rd)
	if err != nil {
		return 0, nil, "", 0, stop(callError(codes.InvalidArgument, c.client, ReasonBadRequest, transportText(err), nil))
	}
	r.Header = header.Clone()
	c.dsn.applyHeaders(r.Header)
	if wire.IsSOAP(m.call) {
		r.Header.Set(httpheader.Accept, "text/xml, application/soap+xml")
	} else if wire.IsXMLResponse(m.call) {
		r.Header.Set(httpheader.Accept, "application/xml, text/xml")
	} else {
		r.Header.Set(httpheader.Accept, "application/json")
	}
	if contentType != "" {
		r.Header.Set(httpheader.ContentType, contentType)
	}
	c.authorize(r, cv)
	if c.dsn.Dynamic && c.dsn.Proxy != nil {
		// Through a proxy the dial is the proxy's: the destination is
		// resolved and checked here (a name that resolves differently for
		// the proxy a moment later is the proxy's policy to refuse).
		if err := checkResolved(ctx, target.Hostname(), c.dsn.Allow); err != nil {
			if re := refusedAddressCallError(c.client, err); re != nil {
				return 0, nil, "", 0, stop(re)
			}
			return 0, nil, "", 0, err
		}
	}
	for _, h := range hooksFor(&before, m) {
		if err := h(ctx, r); err != nil {
			return 0, nil, "", 0, stop(callError(codes.Internal, c.client, "HOOK_REFUSED", "before-request hook: "+err.Error(), nil))
		}
	}
	if c.dsn.Auth == AuthAWSSigV4 {
		// Last, after the hooks: the signature covers what is sent, and each
		// attempt is signed afresh (a signature is valid for 15 minutes).
		if err := c.signSigV4(ctx, r, body); err != nil {
			return 0, nil, "", 0, stop(callError(codes.Internal, c.client, ReasonUnconfigured, err.Error(), nil))
		}
	}
	resp, err := cv.http.Do(r)
	if err != nil {
		if re := refusedAddressCallError(c.client, err); re != nil {
			return 0, nil, "", 0, stop(re)
		}
		if re := c.certRejectedError(err); re != nil {
			return 0, nil, "", 0, stop(re)
		}
		return 0, nil, "", 0, err
	}
	defer func() { _ = resp.Body.Close() }()
	for _, h := range hooksFor(&after, m) {
		if err := h(ctx, resp); err != nil {
			return 0, nil, "", 0, stop(callError(codes.Internal, c.client, "HOOK_REFUSED", "after-response hook: "+err.Error(), nil))
		}
	}
	// An operation that declares no response body returns google.protobuf.Empty:
	// its success is the status alone. A webhook receiver answers "OK", an
	// HTML page or an echo of the request; decoding that would turn a
	// delivered call into INTERNAL, and the retry would deliver it again.
	// The body is drained up to the cap, so the connection can be reused,
	// and dropped.
	if resp.StatusCode/100 == 2 && declaresNoBody(out) && !wire.IsSOAP(m.call) {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, MaxResponseBytes))
		return resp.StatusCode, nil, "", 0, nil
	}
	// A status besides 2xx the operation lists as an outcome (accept_status,
	// a redirect to read): its headers and status are the answer, its body
	// (a redirect's HTML) is not decoded. Never followed — the client has
	// no redirect policy that would.
	if resp.StatusCode/100 != 2 && wire.Accepted(m.call, resp.StatusCode) {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, MaxResponseBytes))
		return resp.StatusCode, nil, "", 0, c.fillMeta(out, resp)
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, MaxResponseBytes+1))
	if err != nil {
		return 0, nil, "", 0, err
	}
	if len(raw) > MaxResponseBytes {
		return 0, nil, "", 0, stop(callError(codes.Internal, c.client, ReasonTooLarge,
			"upstream body exceeds "+strconv.Itoa(MaxResponseBytes)+" bytes",
			map[string]string{"http_status": strconv.Itoa(resp.StatusCode)}))
	}
	if resp.StatusCode/100 != 2 {
		return resp.StatusCode, raw, redirectLocation(resp), retryAfter(resp.Header.Get(httpheader.RetryAfter)), nil
	}
	if wire.IsSOAP(m.call) {
		// Some services answer a fault with 200.
		if f, ok := wire.ParseFault(raw); ok {
			return 0, nil, "", 0, stop(faultError(c.client, resp.StatusCode, 1, f))
		}
		if declaresNoBody(out) {
			return resp.StatusCode, nil, "", 0, nil
		}
		if err := wire.UnmarshalSOAP(raw, out); err != nil {
			return 0, nil, "", 0, stop(callError(codes.Internal, c.client, ReasonUndecodable,
				"upstream success body does not decode: "+err.Error(),
				map[string]string{"http_status": strconv.Itoa(resp.StatusCode), "body": truncate(raw, maxErrorBody)}))
		}
		return resp.StatusCode, nil, "", 0, nil
	}
	if wire.IsXMLResponse(m.call) {
		if len(bytes.TrimSpace(raw)) > 0 {
			if err := wire.UnmarshalXML(m.call, raw, out); err != nil {
				return 0, nil, "", 0, stop(callError(codes.Internal, c.client, ReasonUndecodable,
					"upstream success body does not decode: "+err.Error(),
					map[string]string{"http_status": strconv.Itoa(resp.StatusCode), "body": truncate(raw, maxErrorBody)}))
			}
		}
		return resp.StatusCode, nil, "", 0, c.fillMeta(out, resp)
	}
	if len(bytes.TrimSpace(raw)) > 0 {
		span := sysevents.OutboundFromContext(ctx)
		uo := wire.UnmarshalOptions{Report: func(i wire.Issue) {
			span.Note("egress.decode_issue", sysevents.String("path", i.Path), sysevents.String("issue", i.Message))
		}}
		if err := uo.Unmarshal(raw, out); err != nil {
			return 0, nil, "", 0, stop(callError(codes.Internal, c.client, ReasonUndecodable,
				"upstream success body does not decode: "+err.Error(),
				map[string]string{"http_status": strconv.Itoa(resp.StatusCode), "body": truncate(raw, maxErrorBody)}))
		}
	}
	return resp.StatusCode, nil, "", 0, c.fillMeta(out, resp)
}

// fillMeta sets the response's header and status fields; a header that does
// not parse as its field's kind is the upstream's answer not matching the
// client, as an undecodable body is.
func (c *caller) fillMeta(out proto.Message, resp *http.Response) error {
	if err := wire.FillResponse(out, resp.Header, resp.StatusCode); err != nil {
		return stop(callError(codes.Internal, c.client, ReasonUndecodable,
			"upstream response does not decode: "+err.Error(),
			map[string]string{"http_status": strconv.Itoa(resp.StatusCode)}))
	}
	return nil
}

// transportText is a transport error without the request URL. net/http
// wraps it in a *url.Error whose text is the whole URL, query included —
// and an api_key credential travels in the query. The operation and the
// cause are what a reader needs; the host is on the span already.
func transportText(err error) string {
	var ue *url.Error
	if errors.As(err, &ue) {
		inner := ue.Err
		var nested *url.Error
		for errors.As(inner, &nested) {
			inner = nested.Err
		}
		return ue.Op + ": " + inner.Error()
	}
	return err.Error()
}

// target is the request URL: the DSN's base, the path template filled in,
// the query.
func (c *caller) target(call *w17pb.EgressCall, req *wire.Request, cv callEnv) (*url.URL, error) {
	params := req.Path
	if c.dsn.KeyInPath {
		// The credential fills its path parameter; the request has no field
		// for it. One that names it anyway would put the key in a field —
		// and an operation whose path lacks it would go without the key.
		if _, ok := params[c.dsn.KeyName]; ok {
			return nil, errors.New("path parameter " + strconv.Quote(c.dsn.KeyName) + " is the credential's; the request must not set it")
		}
		if !strings.Contains(call.GetPath(), "{"+c.dsn.KeyName+"}") {
			return nil, errors.New("the operation's path has no {" + c.dsn.KeyName + "} for the credential")
		}
		params = maps.Clone(params)
		if params == nil {
			params = map[string]string{}
		}
		params[c.dsn.KeyName] = cv.key
	}
	path, err := fillPath(call.GetPath(), params)
	if err != nil {
		return nil, err
	}
	u := *cv.base
	u.Path = cv.base.Path + path
	u.RawPath = cv.base.EscapedPath() + escapedPath(call.GetPath(), params)
	// An operation at `/` of a per-call destination is the destination
	// itself. Appended, it turned a registered `…/hooks/shop` into
	// `…/hooks/shop/`, which many servers answer with 404 or a redirect the
	// client does not follow (an adopter's webhooks, 2026-11-29).
	if cv.exact != nil && call.GetPath() == "/" {
		u = *cv.exact
	}
	q := req.Query
	if c.dsn.Auth == AuthAPIKey && c.dsn.KeyInQuery {
		q = cloneValues(q)
		q.Set(c.dsn.KeyName, cv.key)
	}
	u.RawQuery = q.Encode()
	return &u, nil
}

// fillPath substitutes every {name} of the template. A parameter the
// template names but the request leaves empty would address another
// resource (`/orders/` lists them), so it is refused.
func fillPath(tmpl string, params map[string]string) (string, error) {
	var b strings.Builder
	for {
		i := strings.IndexByte(tmpl, '{')
		if i < 0 {
			b.WriteString(tmpl)
			return b.String(), nil
		}
		j := strings.IndexByte(tmpl[i:], '}')
		if j < 0 {
			return "", errors.New("path template " + strconv.Quote(tmpl) + " has an unclosed {")
		}
		name := tmpl[i+1 : i+j]
		v, ok := params[name]
		if !ok || v == "" {
			return "", errors.New("path parameter " + strconv.Quote(name) + " is empty")
		}
		// A dot segment is resolved away by servers and proxies
		// (`/orders/..` is `/`): another resource, like an empty one.
		if v == "." || v == ".." {
			return "", errors.New("path parameter " + strconv.Quote(name) + " is a dot segment")
		}
		b.WriteString(tmpl[:i])
		b.WriteString(v)
		tmpl = tmpl[i+j+1:]
	}
}

// escapedPath is fillPath with each value escaped as one path segment, so a
// value holding `/` or `?` cannot reach another path.
func escapedPath(tmpl string, params map[string]string) string {
	esc := make(map[string]string, len(params))
	for k, v := range params {
		esc[k] = url.PathEscape(v)
	}
	s, _ := fillPath(tmpl, esc)
	return s
}

// encodeRequest takes the request message apart for the wire: a SOAP call
// is all body — the envelope — plus its SOAPAction header.
func encodeRequest(call *w17pb.EgressCall, in proto.Message) (*wire.Request, []byte, string, error) {
	if wire.IsSOAP(call) {
		req := &wire.Request{Header: http.Header{}}
		if call.GetRequestEncoding() == w17pb.EgressEncoding_EGRESS_ENCODING_SOAP11 {
			req.Header.Set("SOAPAction", `"`+call.GetSoapAction()+`"`)
		}
		body, err := wire.MarshalSOAP(call, in)
		return req, body, wire.SOAPContentType(call), err
	}
	req, err := wire.Split(in)
	if err != nil {
		return nil, nil, "", err
	}
	body, contentType, err := encodeBody(call, req)
	return req, body, contentType, err
}

func encodeBody(call *w17pb.EgressCall, req *wire.Request) ([]byte, string, error) {
	if !req.HasBody() {
		return nil, "", nil
	}
	if call.GetRequestEncoding() == w17pb.EgressEncoding_EGRESS_ENCODING_XML {
		return nil, "", errors.New("a plain-XML request body is not supported (only a plain-XML response is) — regenerate the client")
	}
	if call.GetRequestEncoding() == w17pb.EgressEncoding_EGRESS_ENCODING_FORM {
		vals, err := req.Form()
		if err != nil {
			return nil, "", err
		}
		return []byte(vals.Encode()), "application/x-www-form-urlencoded", nil
	}
	b, err := req.JSON()
	return b, "application/json", err
}

func (c *caller) authorize(r *http.Request, cv callEnv) {
	switch c.dsn.Auth {
	case AuthBearer, AuthOAuth2CC:
		r.Header.Set(httpheader.Authorization, "Bearer "+cv.token)
	case AuthBasic:
		r.SetBasicAuth(cv.user, cv.password)
	case AuthAPIKey:
		if !c.dsn.KeyInQuery {
			r.Header.Set(c.dsn.KeyName, cv.key)
		}
	}
}

// idempotent reports the methods a retry cannot repeat the effect of.
func idempotent(m string) bool {
	switch m {
	case http.MethodGet, http.MethodHead, http.MethodPut, http.MethodDelete, http.MethodOptions:
		return true
	}
	return false
}

func retryStatus(s int) bool {
	return s == http.StatusTooManyRequests || s == http.StatusBadGateway ||
		s == http.StatusServiceUnavailable || s == http.StatusGatewayTimeout
}

// backoff is the wait after the attempt-th failure: 200 ms doubling, capped.
func backoff(attempt int) time.Duration {
	d := backoffBase
	for i := 1; i < attempt && d < backoffCap; i++ {
		d *= 2
	}
	return min(d, backoffCap)
}

// retryAfter reads a Retry-After header: seconds or an HTTP date.
func retryAfter(v string) time.Duration {
	if v == "" {
		return 0
	}
	if s, err := strconv.Atoi(strings.TrimSpace(v)); err == nil && s >= 0 {
		return time.Duration(s) * time.Second
	}
	if t, err := http.ParseTime(v); err == nil {
		if d := time.Until(t); d > 0 {
			return d
		}
	}
	return 0
}

func newKey() string {
	b := make([]byte, 16)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

func cloneValues(v url.Values) url.Values {
	out := make(url.Values, len(v)+1)
	for k, vs := range v {
		out[k] = append([]string(nil), vs...)
	}
	return out
}

// declaresNoBody reports a method whose response is google.protobuf.Empty:
// the operation declares no response body, so none is decoded.
func declaresNoBody(out proto.Message) bool {
	return out.ProtoReflect().Descriptor().FullName() == "google.protobuf.Empty"
}

// redirectLocation is where a 3xx points, resolved against the request's
// URL. The call never follows it (a per-call destination could be sent
// anywhere), but a redirect without its target is half an answer: the
// caller reads it from the error's ErrorInfo metadata `location`.
func redirectLocation(resp *http.Response) string {
	if resp.StatusCode/100 != 3 {
		return ""
	}
	loc, err := resp.Location()
	if err != nil {
		return ""
	}
	return loc.String()
}

// certRejectedError is the call's error when err is the upstream refusing
// the client certificate in the handshake (tlscert.go), nil for any other
// error or a call that presented none. Not retried: the same certificate is
// refused again. A customer's own (per call) is the caller's to renew.
func (c *caller) certRejectedError(err error) error {
	if (c.dsn.ClientCert == nil && !c.dsn.CertPerCall) || !certRejected(err) {
		return nil
	}
	code := codes.Internal
	if c.dsn.CertPerCall {
		code = codes.InvalidArgument
	}
	return callError(code, c.client, ReasonClientCertRejected,
		"the upstream refused the TLS client certificate ("+transportText(err)+"); it may have expired or been revoked", nil)
}
