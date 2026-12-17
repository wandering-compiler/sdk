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
