package wire

import (
	"bytes"
	"errors"
	"io"
	"strings"
	"testing"
)

func TestRoundTrip(t *testing.T) {
	var buf bytes.Buffer
	in := &Msg{T: TResult, Seq: 7, HTML: "<p>a & b</p>", Head: "<title>t</title>", Status: 404, Body: []byte{0, 1, 2}}
	if err := Write(&buf, in); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(buf.String(), "<p>a & b</p>") {
		t.Fatal("HTML was escaped")
	}
	out, err := NewReader(&buf, 1<<20).Read()
	if err != nil {
		t.Fatal(err)
	}
	if out.T != TResult || out.Seq != 7 || out.HTML != in.HTML || out.Head != in.Head || out.Status != 404 || !bytes.Equal(out.Body, in.Body) {
		t.Fatalf("%+v", out)
	}
	if _, err := NewReader(&buf, 1<<20).Read(); !errors.Is(err, io.EOF) {
		t.Fatalf("after the last frame: %v", err)
	}
}

// Break-proof: a frame over the cap is refused from its length alone; a
// frame that is not a message, one without a type and one cut short are
// errors.
func TestReaderRefuses(t *testing.T) {
	big := []byte{0x01, 0x00, 0x00, 0x00, '{'}
	if _, err := NewReader(bytes.NewReader(big), 1<<20).Read(); !errors.Is(err, ErrFrameTooLarge) {
		t.Fatalf("oversized: %v", err)
	}
	for name, b := range map[string][]byte{
		"garbage": {0, 0, 0, 5, 'h', 'e', 'l', 'l', 'o'},
		"no type": {0, 0, 0, 2, '{', '}'},
		"short":   {0, 0, 0, 9, '{'},
	} {
		if _, err := NewReader(bytes.NewReader(b), 1<<20).Read(); err == nil || errors.Is(err, io.EOF) {
			t.Errorf("%s: %v", name, err)
		}
	}
}
