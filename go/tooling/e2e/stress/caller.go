package stress

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"sync/atomic"
	"time"

	"github.com/valyala/fasthttp"
	"google.golang.org/grpc/codes"

	"github.com/wandering-compiler/sdk/go/tooling/e2e/runner"
)

// LoadCaller fires load requests over a tuned fasthttp client so the
// runner is not the bottleneck — fasthttp's zero-alloc request path keeps
// client CPU off the gateway-under-test even when co-located, and a large
// per-host connection pool avoids net/http's classic load failure modes
// (default MaxIdleConnsPerHost=2 → connection re-dial storm; HTTP/2 single
// connection → stream-limit serialization). Routing is shared with the
// asserting RESTCaller via runner.ResolveREST, so a load op maps to
// exactly the HTTP call e2e would make. REST (and the REST-shaped admin) go
// over HTTP; an RPC endpoint over gRPC when the caller has connections
// (WithRPC).
type LoadCaller struct {
	BaseURL string
	timeout time.Duration
	client  *fasthttp.Client

	signer runner.Signer // nil: Bearer, as before

	// gateName / gateValue are the closed environment's credential header
	// (runner.BasicAuthEnv) for BaseURL's host; "" without one.
	gateName, gateValue string

	// rpc are the connections an RPC endpoint (Transport "rpc") is fired
	// over, round robin: one HTTP/2 connection serializes its streams past
	// the server's limit, so load spreads over several (WithRPC).
	rpc  []*runner.RPCCaller
	next atomic.Uint64
}

// WithRPC makes the load fire an RPC endpoint natively: over conns gRPC
// connections to target (host:port), from the suite's baked descriptors.
// A gRPC status is counted as the HTTP status it corresponds to
// (rpcStatus), so the report's buckets read the same for every transport.
func (c *LoadCaller) WithRPC(target string, descriptors []byte, conns int) (*LoadCaller, error) {
	if conns < 1 {
		conns = 1
	}
	for range conns {
		rc, err := runner.NewRPCCaller(target, descriptors)
		if err != nil {
			return nil, err
		}
		c.rpc = append(c.rpc, rc)
	}
	return c, nil
}

// rpcStatus is the HTTP status a gRPC code stands for (the mapping
// grpc-gateway uses), so a load report buckets an RPC refusal the way it
// buckets the same refusal over REST.
func rpcStatus(code codes.Code) int {
	switch code {
	case codes.OK:
		return http.StatusOK
	case codes.InvalidArgument, codes.FailedPrecondition, codes.OutOfRange:
		return http.StatusBadRequest
	case codes.Unauthenticated:
		return http.StatusUnauthorized
	case codes.PermissionDenied:
		return http.StatusForbidden
	case codes.NotFound:
		return http.StatusNotFound
	case codes.AlreadyExists, codes.Aborted:
		return http.StatusConflict
	case codes.ResourceExhausted:
		return http.StatusTooManyRequests
	case codes.Canceled:
		return 499
	case codes.Unimplemented:
		return http.StatusNotImplemented
	case codes.Unavailable:
		return http.StatusServiceUnavailable
	case codes.DeadlineExceeded:
		return http.StatusGatewayTimeout
	}
	return http.StatusInternalServerError
}

func (c *LoadCaller) fireRPC(ep runner.Endpoint, input map[string]any, token string, headers map[string]string) (int, error) {
	if len(c.rpc) == 0 {
		return -1, fmt.Errorf("load: %s is an RPC endpoint and this load caller has no RPC connection (WithRPC)", ep.Ref)
	}
	if c.signer != nil {
		// Unreachable from generated presets: codegen refuses a
		// `transport: rpc` preset on a surface that binds devices, with the
		// same reason.
		return -1, fmt.Errorf("load: %s: the surface binds tokens to device keys, and the RPC load signs no DPoP proof yet — fire the load over rest (`transport: rest`)", ep.Ref)
	}
	rc := c.rpc[c.next.Add(1)%uint64(len(c.rpc))]
	ctx, cancel := context.WithTimeout(context.Background(), c.timeout)
	defer cancel()
	code, err := rc.Fire(ctx, ep, input, token, headers)
	if err != nil {
		return -1, err
	}
	return rpcStatus(code), nil
}

// WithSigner makes the load sign with device keys, as the asserting
// callers' WithSigner does (pass dpope2e.New()): a token goes out as
// `Authorization: DPoP <token>` with a fresh proof per request, a mint
// endpoint gets an unbound proof, and a nonce challenge is answered once.
// [Run] signs with the device that minted the setup's session. It returns
// c.
func (c *LoadCaller) WithSigner(s runner.Signer) *LoadCaller {
	c.signer = s
	return c
}

// NewLoadCaller builds a load caller against baseURL with a connection
// pool sized to the worker count (a tiny pool is the usual bottleneck).
func NewLoadCaller(baseURL string, concurrency int, timeout time.Duration) *LoadCaller {
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	maxConns := concurrency * 2
	if maxConns < 512 {
		maxConns = 512
	}
	base := strings.TrimRight(baseURL, "/")
	runner.GateHost(base)
	var gateName, gateValue string
	if u, err := url.Parse(base); err == nil {
		gateName, gateValue = runner.GateHeader(u.Host)
	}
	return &LoadCaller{
		gateName: gateName, gateValue: gateValue,
		BaseURL: base,
		timeout: timeout,
		client: &fasthttp.Client{
			MaxConnsPerHost:     maxConns,
			MaxIdleConnDuration: 90 * time.Second,
			ReadTimeout:         timeout,
			WriteTimeout:        timeout,
		},
	}
}

// Fire issues one load request and returns its HTTP status (or -1 on a
// transport/connection error, with the error). It drains+releases the
// response so the connection is reused; the body is discarded — load
// measures status + latency, not response contracts.
func (c *LoadCaller) Fire(ep runner.Endpoint, input map[string]any, token string, headers map[string]string) (int, error) {
	return c.FireAs(nil, ep, input, token, headers)
}

// FireAs is Fire signing as dev when the caller signs (WithSigner); a nil
// dev means the signer's own device. Without a signer dev is ignored.
func (c *LoadCaller) FireAs(dev *runner.Device, ep runner.Endpoint, input map[string]any, token string, headers map[string]string) (int, error) {
	if ep.Transport == "rpc" {
		return c.fireRPC(ep, input, token, headers)
	}
	method, target, body, err := runner.ResolveREST(c.BaseURL, ep, input)
	if err != nil {
		return -1, err
	}

	req := fasthttp.AcquireRequest()
	resp := fasthttp.AcquireResponse()
	defer fasthttp.ReleaseRequest(req)
	defer fasthttp.ReleaseResponse(resp)

	req.SetRequestURI(target)
	req.Header.SetMethod(method)
	if c.gateName != "" {
		req.Header.Set(c.gateName, c.gateValue)
	}
	if body != nil {
		req.Header.SetContentType("application/json")
		req.SetBody(body)
	}
	if token != "" && c.signer == nil {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	// Static per-op headers, after the built-ins so a preset can't
	// silently override Authorization (mirrors RESTCaller).
	for k, v := range headers {
		if strings.EqualFold(k, "Authorization") {
			continue
		}
		req.Header.Set(k, v)
	}

	if c.signer == nil {
		if err := c.client.DoTimeout(req, resp, c.timeout); err != nil {
			return -1, err
		}
		return resp.StatusCode(), nil
	}
	return c.signer.Do(dev, method, target, token, ep.Mint, func(h http.Header) (int, http.Header, []byte, error) {
		for k, vs := range h {
			req.Header.Del(k)
			for _, v := range vs {
				req.Header.Add(k, v)
			}
		}
		resp.Reset()
		if err := c.client.DoTimeout(req, resp, c.timeout); err != nil {
			return -1, nil, nil, err
		}
		// Only what the signer reads: the nonce and the challenge.
		out := http.Header{}
		for _, name := range []string{"DPoP-Nonce", "WWW-Authenticate"} {
			for _, v := range resp.Header.PeekAll(name) {
				out.Add(name, string(v))
			}
		}
		// The body only for a refusal: it may name a revoked device.
		var body []byte
		if st := resp.StatusCode(); st == http.StatusUnauthorized || st == http.StatusForbidden {
			body = append(body, resp.Body()...)
		}
		return resp.StatusCode(), out, body, nil
	})
}
