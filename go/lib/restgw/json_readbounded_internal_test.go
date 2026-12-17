package restgw

import (
	"bytes"
	"errors"
	"io"
	"strings"
	"testing"
	"testing/iotest"
)

// readBounded must read exactly what buf.ReadFrom(io.LimitReader(body,
// limit+1)) read: the whole body up to limit+1 bytes, the error of a failed
// read, nothing more.
func TestReadBounded_MatchesLimitReader(t *testing.T) {
	bodies := []string{"", "a", strings.Repeat("x", 511), strings.Repeat("y", 512), strings.Repeat("z", 513), strings.Repeat("q", 5000)}
	limits := []int64{-1, 0, 1, 511, 512, 513, 4999, 5000, 5001, 1 << 20}
	for _, body := range bodies {
		for _, limit := range limits {
			for name, wrap := range map[string]func(io.Reader) io.Reader{
				"plain":   func(r io.Reader) io.Reader { return r },
				"onebyte": iotest.OneByteReader,
				"half":    iotest.HalfReader,
				"dataerr": iotest.DataErrReader,
			} {
				var want bytes.Buffer
				wn, werr := want.ReadFrom(io.LimitReader(wrap(strings.NewReader(body)), limit+1))
				var got bytes.Buffer
				gn, gerr := readBounded(&got, wrap(strings.NewReader(body)), limit)
				if gn != wn || got.String() != want.String() || (gerr == nil) != (werr == nil) {
					t.Fatalf("%s body %d limit %d: got (%d, %v, %d bytes) want (%d, %v, %d bytes)", name, len(body), limit, gn, gerr, got.Len(), wn, werr, want.Len())
				}
			}
		}
	}
}

func TestReadBounded_ReadError(t *testing.T) {
	boom := errors.New("boom")
	var buf bytes.Buffer
	n, err := readBounded(&buf, io.MultiReader(strings.NewReader("abc"), iotest.ErrReader(boom)), 100)
	if !errors.Is(err, boom) || n != 3 || buf.String() != "abc" {
		t.Fatalf("got (%d, %v, %q)", n, err, buf.String())
	}
}

func TestReadBounded_HugeLimit(t *testing.T) {
	var buf bytes.Buffer
	n, err := readBounded(&buf, strings.NewReader("hello"), 1<<63-1)
	if err != nil || n != 5 || buf.String() != "hello" {
		t.Fatalf("got (%d, %v, %q)", n, err, buf.String())
	}
}

func TestReadBounded_NoAllocs(t *testing.T) {
	var buf bytes.Buffer
	buf.Grow(4096)
	r := strings.NewReader(strings.Repeat("b", 300))
	allocs := testing.AllocsPerRun(100, func() {
		buf.Reset()
		r.Reset(strings.Repeat("b", 0) + "0123456789")
		if _, err := readBounded(&buf, r, 1<<20); err != nil {
			t.Fatal(err)
		}
	})
	if allocs != 0 {
		t.Fatalf("readBounded allocates %.1f times per call, want 0", allocs)
	}
}
