package restgw

import (
	"mime"
	"net/http"
	"strings"
	"time"

	"github.com/wandering-compiler/sdk/go/lib/httpheader"
)

// DefaultBodyReadTimeout is the bound [BodyReadDeadline] puts on reading a
// request body in the generated gateways. A body the gateway decodes whole
// is capped at MaxRequestBodyBytes, so a minute is a generous budget on any
// real link.
const DefaultBodyReadTimeout = 60 * time.Second

// BodyReadDeadline returns a middleware that bounds how long reading a
// request's BODY may take: the connection's read deadline is set to now+d
// before the handler runs, so a client trickling its body gets a read error
// at d instead of holding a goroutine and a connection for as long as it
// likes. ReadHeaderTimeout bounds only the header phase, and the decode caps
// bytes, not time.
//
// It applies to a request that carries a body the gateway reads whole. A
// request without one — an SSE GET, a WebSocket upgrade, whose connection
// then lives for as long as the stream does — is untouched, and so is a
// multipart upload, whose size is the author's declared cap and whose time
// is the uploader's bandwidth. d <= 0 disables it.
func BodyReadDeadline(d time.Duration) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		if d <= 0 {
			return next
		}
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if hasWholeBody(r) {
				// Best effort: a writer that cannot set a deadline (a
				// test recorder, an HTTP/2 stream on an old server)
				// keeps the previous behaviour.
				setReadDeadline(w, time.Now().Add(d))
			}
			next.ServeHTTP(w, r)
		})
	}
}

// DefaultResponseWriteTimeout is the bound [ResponseWriteDeadline] puts on
// the whole answer to one request: from the moment the handler starts to the
// last byte of its response. It matches the admin listener's WriteTimeout. It
// is generous on purpose — it counts the backend call too, not only the
// write — because what it is for is the client that never reads: without it,
// a response larger than the socket buffers holds the handler goroutine and
// its connection for as long as that client keeps the TCP connection open.
const DefaultResponseWriteTimeout = 5 * time.Minute

// minDownloadRate is the slowest reader a download is waited on for: a
// file's write deadline is DefaultResponseWriteTimeout plus its size at this
// rate (see liftForDownload).
const minDownloadRate = 16 << 10 // bytes per second

// ResponseWriteDeadline returns a middleware that bounds how long the answer
// to a request may take to write: the connection's write deadline is set to
// now+d before the handler runs, so a client that stops reading is cut at d
// instead of pinning the handler on a blocked write. http.Server.WriteTimeout
// would do the same for every request — and cut every stream with it, which
// is why the listener cannot use it.
//
// It is set on every request, whatever its headers say: a client chooses its
// own Accept and Upgrade, so a header that lifted the deadline would let the
// client that never reads switch it off. A stream lifts it where it starts,
// on the route that is one (WriteSSEHeaders, AcceptWebSocket; a hand-written
// stream calls LiftWriteDeadline), and each of its frames carries its own
// write deadline (WriteSSEEventWithTimeout, WSWriteProtoWithTimeout). A
// download extends it by its size (ServeDownload).
//
// No allocation on the request path: the writer that sets the deadline is
// found down the Unwrap chain like http.ResponseController finds it, without
// building one. d <= 0 disables it.
func ResponseWriteDeadline(d time.Duration) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		if d <= 0 {
			return next
		}
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			setWriteDeadline(w, time.Now().Add(d))
			next.ServeHTTP(w, r)
		})
	}
}

// ResponseWriteDeadlinePerWrite bounds each write of an answer by d instead
// of the answer as a whole: a client that stops reading is cut d after the
// write it blocks, while the handler may work for as long as it needs before
// it writes. The MCP listener uses it — a tool call answers when the tool is
// done, and some run for longer than any bound on the whole would allow. A
// request isStream answers true for has its deadline lifted and its writer
// left as it is.
func ResponseWriteDeadlinePerWrite(d time.Duration, isStream func(*http.Request) bool) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		if d <= 0 {
			return next
		}
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			// A keep-alive connection can carry an earlier request's.
			setWriteDeadline(w, time.Time{})
			if !isStream(r) {
				w = &perWriteDeadline{ResponseWriter: w, d: d}
			}
			next.ServeHTTP(w, r)
		})
	}
}

// perWriteDeadline renews the connection's write deadline before each write
// and flush. The last one also covers what net/http flushes after the
// handler returns.
type perWriteDeadline struct {
	http.ResponseWriter
	d time.Duration
}

func (w *perWriteDeadline) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w *perWriteDeadline) WriteHeader(code int) {
	setWriteDeadline(w.ResponseWriter, time.Now().Add(w.d))
	w.ResponseWriter.WriteHeader(code)
}

func (w *perWriteDeadline) Write(b []byte) (int, error) {
	setWriteDeadline(w.ResponseWriter, time.Now().Add(w.d))
	return w.ResponseWriter.Write(b)
}

func (w *perWriteDeadline) Flush() {
	setWriteDeadline(w.ResponseWriter, time.Now().Add(w.d))
	_ = http.NewResponseController(w.ResponseWriter).Flush()
}

// LiftWriteDeadline removes the write deadline [ResponseWriteDeadline] set,
// for a handler that turns out to answer with a stream it bounds frame by
// frame itself. Best effort, like the deadline it lifts.
func LiftWriteDeadline(w http.ResponseWriter) { setWriteDeadline(w, time.Time{}) }

// liftForDownload replaces the request's write deadline with one sized for a
// file of n bytes: the default budget plus the time the file takes at
// minDownloadRate. A slow link still finishes a large file; a reader that
// stops altogether is still cut. The deadline stays one deadline (no
// per-write wrapper), so http.ServeContent keeps its sendfile path.
func liftForDownload(w http.ResponseWriter, n int64) {
	if n < 0 {
		n = 0
	}
	extra := time.Duration(n/minDownloadRate+1) * time.Second
	setWriteDeadline(w, time.Now().Add(DefaultResponseWriteTimeout+extra))
}

// writeDeadliner is a writer that sets its connection's write deadline
// itself: net/http's own (HTTP/1 and HTTP/2) are.
type writeDeadliner interface{ SetWriteDeadline(time.Time) error }

// setWriteDeadline is http.NewResponseController(w).SetWriteDeadline(t),
// best effort, without the controller's allocation (see setReadDeadline).
func setWriteDeadline(w http.ResponseWriter, t time.Time) {
	for {
		switch rw := w.(type) {
		case writeDeadliner:
			_ = rw.SetWriteDeadline(t)
			return
		case interface{ Unwrap() http.ResponseWriter }:
			w = rw.Unwrap()
		default:
			return
		}
	}
}

// hasWholeBody reports a request with a body the gateway reads in one go.
func hasWholeBody(r *http.Request) bool {
	if r.Body == nil || r.Body == http.NoBody || r.ContentLength == 0 {
		return false
	}
	if strings.EqualFold(httpheader.First(r.Header, httpheader.Upgrade), "websocket") {
		return false
	}
	return !isMultipart(httpheader.First(r.Header, httpheader.ContentType))
}

// readDeadliner is a writer that sets its connection's read deadline
// itself: net/http's own (HTTP/1 and HTTP/2) are.
type readDeadliner interface{ SetReadDeadline(time.Time) error }

// setReadDeadline is http.NewResponseController(w).SetReadDeadline(t),
// best effort, without the controller's allocation: the writer that sets
// the deadline is found by the controller's own rule — w itself, or the
// first writer down its Unwrap chain that can — and a chain ending in a
// writer that cannot is left alone.
func setReadDeadline(w http.ResponseWriter, t time.Time) {
	for {
		switch rw := w.(type) {
		case readDeadliner:
			_ = rw.SetReadDeadline(t)
			return
		case interface{ Unwrap() http.ResponseWriter }:
			w = rw.Unwrap()
		default:
			return
		}
	}
}

// isMultipart reports whether mime.ParseMediaType accepts ct and gives a
// multipart/ media type — the decision it made before, for every value —
// without building its parameter map for a body that is not multipart.
//
// ParseMediaType lower-cases and trims what comes before the first ';' and
// can only answer multipart/ when that starts with it. For an ASCII media
// type, lower-casing is ASCII folding, so one that does not start with
// "multipart/" in any case is answered here. Everything else — a multipart
// candidate (whose type and parameters ParseMediaType must still accept)
// and any non-ASCII media type (whose Unicode lower-casing can turn into
// ASCII) — goes to ParseMediaType itself.
func isMultipart(ct string) bool {
	const prefix = "multipart/"
	base, _, _ := strings.Cut(ct, ";")
	base = strings.TrimSpace(base)
	if isASCII(base) && (len(base) < len(prefix) || !strings.EqualFold(base[:len(prefix)], prefix)) {
		return false
	}
	mt, _, err := mime.ParseMediaType(ct)
	return err == nil && strings.HasPrefix(mt, prefix)
}

func isASCII(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] >= 0x80 {
			return false
		}
	}
	return true
}
