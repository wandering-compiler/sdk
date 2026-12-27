package restgw

import (
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// bigAnswer is larger than any socket buffer pair, so a client that never
// reads blocks the server's write.
var bigAnswer = []byte(strings.Repeat("x", 32<<20))

// giveUp is how long a write that should block is watched before the test
// calls it blocked.
const giveUp = 2 * time.Second

// serveNoReader runs h behind mw on a real listener, sends one request with
// the given headers from a client that then never reads, and answers the
// error the handler's write ended with (nil when the write completed) and
// how long it took.
func serveNoReader(t *testing.T, mw func(http.Handler) http.Handler, hdr string, h func(http.ResponseWriter, *http.Request) error) (error, time.Duration) {
	t.Helper()
	type result struct {
		err  error
		took time.Duration
	}
	done := make(chan result, 1)
	srv := httptest.NewServer(mw(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		err := h(w, r)
		done <- result{err, time.Since(start)}
	})))
	defer srv.Close()
	c, err := net.Dial("tcp", strings.TrimPrefix(srv.URL, "http://"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	if tc, ok := c.(*net.TCPConn); ok {
		_ = tc.SetReadBuffer(4096)
	}
	fmt.Fprintf(c, "GET / HTTP/1.1\r\nHost: x\r\n%s\r\n", hdr)
	select {
	case r := <-done:
		return r.err, r.took
	case <-time.After(giveUp):
		return nil, giveUp
	}
}

func writeBig(w http.ResponseWriter, _ *http.Request) error {
	_, err := w.Write(bigAnswer)
	return err
}

// A client that stops reading is cut at the deadline: the handler's blocked
// write returns an error instead of pinning the goroutine for as long as the
// client keeps the connection open.
func TestResponseWriteDeadline_CutsAClientThatStopsReading(t *testing.T) {
	err, took := serveNoReader(t, ResponseWriteDeadline(200*time.Millisecond), "", writeBig)
	if err == nil {
		t.Fatalf("the write to a client that never reads completed (or never returned) after %v", took)
	}
	if took > 3*time.Second {
		t.Fatalf("the write returned after %v, want about the 200ms deadline", took)
	}
}

// Red without the middleware: the same write blocks until the test gives up.
func TestResponseWriteDeadline_WithoutItTheWriteBlocks(t *testing.T) {
	none := func(h http.Handler) http.Handler { return h }
	if err, took := serveNoReader(t, none, "", writeBig); err != nil || took < giveUp {
		t.Fatalf("without a deadline the write ended with %v after %v; this test no longer shows what the deadline is for", err, took)
	}
}

// A stream keeps the connection for as long as it lives, so its whole
// answer is never bounded: one that starts with WriteSSEHeaders lifts the
// deadline itself. What the client's headers say lifts nothing.
func TestResponseWriteDeadline_NeverBoundsAStream(t *testing.T) {
	mw := ResponseWriteDeadline(100 * time.Millisecond)
	slowFrames := func(w http.ResponseWriter, _ *http.Request) error {
		f, _ := w.(http.Flusher)
		for i := 0; i < 4; i++ {
			time.Sleep(60 * time.Millisecond) // 240ms in all, past the deadline
			if _, err := w.Write([]byte("data: {}\n\n")); err != nil {
				return err
			}
			f.Flush()
		}
		return nil
	}
	viaHeaders := func(w http.ResponseWriter, r *http.Request) error {
		if _, ok := WriteSSEHeaders(w); !ok {
			return fmt.Errorf("no flusher")
		}
		return slowFrames(w, r)
	}
	if err, _ := serveNoReader(t, mw, "", viaHeaders); err != nil {
		t.Errorf("a stream started with WriteSSEHeaders was cut: %v", err)
	}
	// The control: the same slow frames on a plain request ARE cut.
	if err, _ := serveNoReader(t, mw, "", slowFrames); err == nil {
		t.Errorf("slow frames on a plain request were not cut: the stream checks above prove nothing")
	}
	for _, hdr := range []string{"Accept: text/event-stream\r\n", "Upgrade: websocket\r\nConnection: Upgrade\r\n"} {
		if err, took := serveNoReader(t, mw, hdr, writeBig); err == nil || took >= giveUp {
			t.Errorf("a client that never reads switched its deadline off with %q", hdr)
		}
	}
}

// The per-write form (the MCP listener's) bounds a blocked write and not the
// work before it, and leaves the listener's streams alone.
func TestResponseWriteDeadlinePerWrite(t *testing.T) {
	post := func(*http.Request) bool { return false }
	mw := ResponseWriteDeadlinePerWrite(200*time.Millisecond, post)
	if err, took := serveNoReader(t, mw, "", writeBig); err == nil || took >= giveUp {
		t.Errorf("a client that never reads was not cut: %v after %v", err, took)
	}
	slowTool := func(w http.ResponseWriter, _ *http.Request) error {
		for range 3 {
			time.Sleep(300 * time.Millisecond) // longer than the bound, each time
			if _, err := w.Write([]byte("data: {}\n\n")); err != nil {
				return err
			}
			f, ok := w.(http.Flusher)
			if !ok {
				return fmt.Errorf("no flusher")
			}
			f.Flush()
		}
		return nil
	}
	if err, took := serveNoReader(t, mw, "", slowTool); err != nil || took >= giveUp {
		t.Errorf("a tool slower than the bound was cut: %v after %v", err, took)
	}
	stream := ResponseWriteDeadlinePerWrite(200*time.Millisecond, func(r *http.Request) bool { return r.Method == http.MethodGet })
	if err, took := serveNoReader(t, stream, "", writeBig); err != nil || took < giveUp {
		t.Errorf("the listener's own stream was bounded: %v after %v", err, took)
	}
}

// A download's deadline is sized for its file: the default budget plus the
// file at the slowest rate waited on.
func TestLiftForDownload_SizesTheDeadlineByTheFile(t *testing.T) {
	rec := &deadlineRecorder{ResponseWriter: httptest.NewRecorder()}
	before := time.Now()
	liftForDownload(rec, 100*minDownloadRate)
	got := rec.write.Sub(before)
	want := DefaultResponseWriteTimeout + 100*time.Second
	if got < want || got > want+2*time.Second {
		t.Fatalf("download deadline %v from now, want about %v", got, want)
	}
}

type deadlineRecorder struct {
	http.ResponseWriter
	write time.Time
}

func (d *deadlineRecorder) SetWriteDeadline(t time.Time) error { d.write = t; return nil }

type wrapped struct{ http.ResponseWriter }

func (w wrapped) Unwrap() http.ResponseWriter { return w.ResponseWriter }

// The deadline is set through wrappers (found down the Unwrap chain) and
// costs the request no allocation.
func TestResponseWriteDeadline_SetsThroughWrappersWithoutAllocating(t *testing.T) {
	rec := &deadlineRecorder{ResponseWriter: httptest.NewRecorder()}
	var w http.ResponseWriter = wrapped{wrapped{rec}}
	h := ResponseWriteDeadline(time.Minute)(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	r := httptest.NewRequest(http.MethodPost, "/", nil)
	r.Header.Set("Accept", "application/json")
	h.ServeHTTP(w, r)
	if time.Until(rec.write) < 50*time.Second {
		t.Fatalf("write deadline %v, want about a minute from now", rec.write)
	}
	if n := testing.AllocsPerRun(200, func() { h.ServeHTTP(w, r) }); n != 0 {
		t.Fatalf("%v allocations per request, want 0", n)
	}
	s := httptest.NewRequest(http.MethodGet, "/", nil)
	s.Header.Set("Accept", "Text/Event-Stream")
	h.ServeHTTP(w, s)
	if time.Until(rec.write) < 50*time.Second {
		t.Fatalf("an Accept header lifted the write deadline (%v)", rec.write)
	}
}
