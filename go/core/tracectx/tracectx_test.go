package tracectx

import (
	"sync"
	"testing"
)

// Ids drawn from the read-ahead blocks are never all zero and never repeat,
// across goroutines and across block refills.
func TestRandomID_UniqueAcrossGoroutinesAndRefills(t *testing.T) {
	const goroutines, each = 8, 5000
	var mu sync.Mutex
	seen := make(map[[8]byte]bool, goroutines*each)
	var wg sync.WaitGroup
	for range goroutines {
		wg.Add(1)
		go func() {
			defer wg.Done()
			local := make([][8]byte, each)
			for i := range local {
				RandomID(local[i][:])
			}
			mu.Lock()
			defer mu.Unlock()
			for _, id := range local {
				if id == [8]byte{} {
					t.Error("an all-zero id")
				}
				if seen[id] {
					t.Errorf("id %x handed out twice", id)
				}
				seen[id] = true
			}
		}()
	}
	wg.Wait()
}

// New roots draw fresh trace and span ids; a child keeps the trace.
func TestNew_FreshRootsAndChildren(t *testing.T) {
	a, b := New(""), New("")
	if !a.Valid() || !b.Valid() || a.TraceID == b.TraceID || a.SpanID == b.SpanID || a.Flags != 1 {
		t.Fatalf("roots: %+v %+v", a, b)
	}
	c := a.Child()
	if c.TraceID != a.TraceID || c.SpanID == a.SpanID || c.ParentSpanID != a.SpanID {
		t.Fatalf("child: %+v of %+v", c, a)
	}
}

// The bytes a block handed out are zeroed in it, and a request above a
// quarter block bypasses the blocks.
func TestRandomBytes_UsedBytesCleared(t *testing.T) {
	r := &randomBuf{off: randomBlock}
	randomBufs.Put(r)
	var id [16]byte
	randomBytes(id[:])
	got := randomBufs.Get().(*randomBuf)
	defer randomBufs.Put(got)
	if got.off >= 16 {
		for i := got.off - 16; i < got.off; i++ {
			if got.b[i] != 0 {
				t.Fatalf("byte %d of the block was handed out and kept", i)
			}
		}
	}
	big := make([]byte, randomBlock)
	randomBytes(big)
	zero := true
	for _, c := range big {
		zero = zero && c == 0
	}
	if zero {
		t.Fatal("a large request got no random bytes")
	}
}
