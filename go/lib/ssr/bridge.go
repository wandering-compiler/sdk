package ssr

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"path"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/wandering-compiler/sdk/go/lib/httpheader"
)

// BridgeAddr is the RemoteAddr of every in-process API call a render makes
// (TEST-NET-1, never a real client): the gateway's per-address limit gives
// renders one bucket of their own, and nothing of the bot's address reaches
// the API.
const BridgeAddr = "192.0.2.1:0"

// Bridge limits.
const (
	// MaxBridgeCalls is the most API calls one render may make.
	MaxBridgeCalls = 64
	// MaxBridgeBody is the largest request body a render may send.
	MaxBridgeBody = 8 << 20
	// MaxBridgeResponse is the largest API answer a render receives; a
	// larger one fails the render.
	MaxBridgeResponse = 16 << 20
)

// bridgeHeaders are the only request headers a render's call carries.
var bridgeHeaders = []string{httpheader.Accept, httpheader.ContentType, httpheader.AcceptLanguage}

// DefaultStreamPaths are API paths a render never calls: the events stream.
// The versioned stream a pre-0.3 gateway serves (`/api/v<N>/w17-events`) is
// refused whatever the list holds ([versionedStream]).
var DefaultStreamPaths = []string{"/api/events", "/api/w17-events"}

// versionedStream is the generated gateway's versioned events stream.
var versionedStream = regexp.MustCompile(`^/api/v[0-9]+/w17-events(?:/|$)`)

// Bridge is the [Host] of one render: it hands the render's API calls to the
// gateway's own HTTP handler, in memory, through the same middleware a
// browser's call passes (the public-only gate, the audience stamp, the
// per-address limit, validation). It never opens a connection.
//
// A call carries only Accept, Content-Type and Accept-Language, from
// [BridgeAddr], with the frontend's host: no Authorization, DPoP, Cookie,
// W17-Client or X-Forwarded-*, so the render sees what a signed-out visitor
// sees. Refused (and failing the render): a URL outside /api/, a stream
// (DefaultStreamPaths or the versioned `/api/v<N>/w17-events`, escaped or
// not; `Accept: text/event-stream`; a stream ticket), a
// method other than GET or HEAD, a body over MaxBridgeBody, more than
// MaxBridgeCalls calls, a call after the render's context ended.
type Bridge struct {
	handler http.Handler
	host    string
	streams []string
	reads   *Reads
	ctx     context.Context

	calls atomic.Int64
	mu    sync.Mutex
	// denied: an answer was 401 or 403 — the page needs a session, so it
	// is not cached and the bot gets the shell with noindex.
	denied bool
	// failure: the first call that makes the render worthless (refused, 429,
	// 5xx, an answer over MaxBridgeResponse).
	failure error
}

// NewBridge returns the bridge of one render. ctx is the render's: every
// call's context derives from it, carrying reads ([WithReads]).
func NewBridge(ctx context.Context, h http.Handler, host string, streams []string, reads *Reads) *Bridge {
	if streams == nil {
		streams = DefaultStreamPaths
	}
	return &Bridge{handler: h, host: host, streams: streams, reads: reads, ctx: ctx}
}

// Denied reports whether an API call answered 401 or 403.
func (b *Bridge) Denied() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.denied
}

// Failure is the first failed call, nil when none failed.
func (b *Bridge) Failure() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.failure
}

func (b *Bridge) fail(err error) error {
	b.mu.Lock()
	if b.failure == nil {
		b.failure = err
	}
	b.mu.Unlock()
	return err
}

// Fetch implements [Host].
func (b *Bridge) Fetch(ctx context.Context, req HostRequest) (HostResponse, error) {
	refuse := func(reason string) (HostResponse, error) {
		return HostResponse{}, b.fail(&BridgeRefusedError{Method: req.Method, URL: req.URL, Reason: reason})
	}
	if err := b.ctx.Err(); err != nil {
		return refuse("the render has ended")
	}
	if err := ctx.Err(); err != nil {
		return refuse("the render has ended")
	}
	if n := b.calls.Add(1); n > MaxBridgeCalls {
		return refuse(fmt.Sprintf("more than %d API calls in one render", MaxBridgeCalls))
	}
	method := strings.ToUpper(req.Method)
	if method == "" {
		method = http.MethodGet
	}
	if method != http.MethodGet && method != http.MethodHead {
		return refuse("a render only reads (GET or HEAD)")
	}
	if len(req.Body) > MaxBridgeBody {
		return refuse(fmt.Sprintf("a body over %d bytes", MaxBridgeBody))
	}
	u, err := url.Parse(req.URL)
	if err != nil {
		return refuse("not a URL")
	}
	if u.IsAbs() || u.Host != "" {
		if (u.Scheme != "https" && u.Scheme != "http") || !strings.EqualFold(u.Hostname(), strings.Trim(b.host, "[]")) {
			return refuse("not the frontend's own host")
		}
	}
	p := u.EscapedPath()
	if !strings.HasPrefix(p, "/api/") || !cleanPath(p) || !cleanPath(u.Path) {
		return refuse("outside the API (/api/)")
	}
	// The API's router matches the DECODED path (`/api/%65vents` is
	// `/api/events` to it), so the stream check runs on it too.
	if b.stream(p) || b.stream(u.Path) {
		return refuse("a stream")
	}
	if u.Query().Has("ticket") {
		return refuse("a stream ticket")
	}
	hdr := http.Header{}
	for k, v := range req.Header {
		for _, allowed := range bridgeHeaders {
			if strings.EqualFold(k, allowed) && headerValue(v) {
				hdr.Set(allowed, v)
			}
		}
	}
	if strings.Contains(strings.ToLower(httpheader.First(hdr, httpheader.Accept)), "text/event-stream") {
		return refuse("a stream")
	}

	callCtx := WithReads(ctx, b.reads)
	r, err := http.NewRequestWithContext(callCtx, method, u.RequestURI(), bytes.NewReader(req.Body))
	if err != nil {
		return refuse("not a request")
	}
	r.Header = hdr
	r.Host = b.host
	r.RemoteAddr = BridgeAddr
	r.RequestURI = u.RequestURI()
	w := &bridgeWriter{header: http.Header{}}
	if err := b.serve(w, r); err != nil {
		return HostResponse{}, b.fail(err)
	}
	status := w.status
	if status == 0 {
		status = http.StatusOK
	}
	if w.overflow {
		return HostResponse{}, b.fail(fmt.Errorf("the API's answer to %s %s is over %d bytes", method, p, MaxBridgeResponse))
	}
	switch {
	case status == http.StatusUnauthorized || status == http.StatusForbidden:
		b.mu.Lock()
		b.denied = true
		b.mu.Unlock()
	case status == http.StatusTooManyRequests || status >= 500:
		_ = b.fail(&APIError{Method: method, Path: p, Status: status})
	}
	out := HostResponse{Status: status, Header: map[string]string{}, Body: w.body.Bytes()}
	for k, v := range w.header {
		if len(v) > 0 {
			out.Header[strings.ToLower(k)] = v[0]
		}
	}
	return out, nil
}

// stream reports whether p is an events stream.
func (b *Bridge) stream(p string) bool {
	for _, s := range b.streams {
		if p == s || strings.HasPrefix(p, s+"/") {
			return true
		}
	}
	return versionedStream.MatchString(p)
}

// serve runs the handler, turning a panic that escaped it into a failure.
func (b *Bridge) serve(w http.ResponseWriter, r *http.Request) (err error) {
	defer func() {
		if p := recover(); p != nil {
			if e, ok := p.(error); ok && errors.Is(e, http.ErrAbortHandler) {
				err = fmt.Errorf("the API aborted %s %s", r.Method, r.URL.Path)
				return
			}
			err = fmt.Errorf("the API panicked on %s %s: %v", r.Method, r.URL.Path, p)
		}
	}()
	b.handler.ServeHTTP(w, r)
	return nil
}

// cleanPath reports a path with no `.` or `..` segment and no empty one
// but the last (a trailing slash).
func cleanPath(p string) bool {
	segs := strings.Split(strings.TrimPrefix(p, "/"), "/")
	for i, s := range segs {
		if s == "." || s == ".." || (s == "" && i != len(segs)-1) {
			return false
		}
	}
	return path.IsAbs(p)
}

func headerValue(v string) bool {
	for i := 0; i < len(v); i++ {
		if c := v[i]; c < 0x20 && c != '\t' || c == 0x7f {
			return false
		}
	}
	return true
}

// bridgeWriter is the in-memory ResponseWriter of one call.
type bridgeWriter struct {
	header   http.Header
	status   int
	body     bytes.Buffer
	overflow bool
}

func (w *bridgeWriter) Header() http.Header { return w.header }

func (w *bridgeWriter) WriteHeader(code int) {
	if w.status == 0 {
		w.status = code
	}
}

func (w *bridgeWriter) Write(p []byte) (int, error) {
	if w.status == 0 {
		w.status = http.StatusOK
	}
	if w.body.Len()+len(p) > MaxBridgeResponse {
		w.overflow = true
		return 0, errors.New("ssr: the API's answer is over the bridge's limit")
	}
	return w.body.Write(p)
}

// Flush is a no-op: the answer is read when the handler returns.
func (w *bridgeWriter) Flush() {}
