//go:build unix

package procengine

import (
	"os"
	"strings"
	"testing"
	"time"

	"github.com/wandering-compiler/sdk/go/lib/ssr/internal/wire"
)

// Break-proof (review 2, L1): a write to a worker that stops reading its
// stdin ends at the deadline it is given (a render's deadline plus Grace),
// not after a fixed 10 s, and leaves the process failed.
func TestSendEndsAtTheRendersDeadline(t *testing.T) {
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = r.Close(); _ = w.Close() }()
	p := newProcess(1, 1)
	p.in, p.logf = w, func(string, ...any) {}
	close(p.ready)
	big := &wire.Msg{T: wire.TReply, Seq: 1, ID: 1, Body: []byte(strings.Repeat("a", 4<<20))} // past the pipe's buffer
	start := time.Now()
	err = p.send(big, time.Now().Add(200*time.Millisecond))
	took := time.Since(start)
	if err == nil {
		t.Fatal("a write nobody reads succeeded")
	}
	if took > 2*time.Second {
		t.Fatalf("the write held on for %s past a 200 ms deadline", took)
	}
	if !p.isBroken() {
		t.Fatal("the process is not failed after a broken write")
	}
	// Failed: the next write returns at once.
	start = time.Now()
	if err := p.send(&wire.Msg{T: wire.TCancel, Seq: 1}, time.Time{}); err == nil || time.Since(start) > 100*time.Millisecond {
		t.Fatalf("a write to a failed process: %v after %s", err, time.Since(start))
	}
}
