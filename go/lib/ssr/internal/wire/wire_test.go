package wire

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestRoundTrip(t *testing.T) {
	var buf bytes.Buffer
	in := &Msg{T: TResult, Seq: 7, RT: 3, HTML: "<p>a & b</p>", Head: "<title>t</title>", Status: 404, Body: []byte{0, 1, 2}}
	if err := Write(&buf, in); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(buf.String(), "<p>a & b</p>") {
		t.Fatal("HTML was escaped")
	}
	if !strings.HasPrefix(buf.String()[4:], `{"t":"result"`) {
		t.Fatalf("the type is not the frame's first member: %q", buf.String()[4:30])
	}
	out, err := NewReader(&buf, FromWorker).Read()
	if err != nil {
		t.Fatal(err)
	}
	if out.T != TResult || out.Seq != 7 || out.RT != 3 || out.HTML != in.HTML || out.Head != in.Head || out.Status != 404 || !bytes.Equal(out.Body, in.Body) {
		t.Fatalf("%+v", out)
	}
	if _, err := NewReader(&buf, FromWorker).Read(); !errors.Is(err, io.EOF) {
		t.Fatalf("after the last frame: %v", err)
	}
	buf.Reset()
	h := map[string]string{"accept": "application/json", "x-a": "1"}
	if err := Write(&buf, &Msg{T: TFetch, Seq: 1, ID: 2, Method: "GET", URL: "/api/v1/x", Header: h}); err != nil {
		t.Fatal(err)
	}
	out, err = NewReader(&buf, FromWorker).Read()
	if err != nil || len(out.Header) != 2 || out.Header["accept"] != "application/json" {
		t.Fatalf("fetch: %+v %v", out, err)
	}
}

func frame(body string) []byte {
	b := make([]byte, 4, 4+len(body))
	binary.BigEndian.PutUint32(b, uint32(len(body)))
	return append(b, body...)
}

// Break-proof: a frame over the cap is refused from its length alone; a
// frame that is not a message, one without a type and one cut short are
// errors; from a worker, a type it may not send, a frame over its type's cap
// and one that does not start with its type are refused before the rest is
// read.
func TestReaderRefuses(t *testing.T) {
	big := []byte{0x01, 0x80, 0x00, 0x01, '{'}
	if _, err := NewReader(bytes.NewReader(big), FromWorker).Read(); !errors.Is(err, ErrFrameTooLarge) {
		t.Fatalf("oversized: %v", err)
	}
	for name, b := range map[string][]byte{
		"garbage": {0, 0, 0, 5, 'h', 'e', 'l', 'l', 'o'},
		"no type": {0, 0, 0, 2, '{', '}'},
		"short":   {0, 0, 0, 9, '{'},
	} {
		if _, err := NewReader(bytes.NewReader(b), ToWorker).Read(); err == nil || errors.Is(err, io.EOF) {
			t.Errorf("%s: %v", name, err)
		}
		if _, err := NewReader(bytes.NewReader(b), FromWorker).Read(); err == nil || errors.Is(err, io.EOF) {
			t.Errorf("from a worker, %s: %v", name, err)
		}
	}
	for name, c := range map[string]struct {
		b    []byte
		want error
	}{
		"a type a worker may not send": {frame(`{"t":"start","source":"eA=="}`), ErrRefused},
		"a log over its cap":           {frame(`{"t":"log","message":"` + strings.Repeat("a", 70<<10) + `"}`), ErrFrameTooLarge},
		"the type not first":           {frame(`{"seq":1,"t":"result"}`), nil},
	} {
		_, err := NewReader(bytes.NewReader(c.b), FromWorker).Read()
		if err == nil || (c.want != nil && !errors.Is(err, c.want)) {
			t.Errorf("%s: %v, want %v", name, err, c.want)
		}
	}
	// A log frame's length over its cap is refused from the length and the
	// type: nothing more is read.
	hdr := make([]byte, 4)
	binary.BigEndian.PutUint32(hdr, 1<<20)
	r := &countingReader{r: io.MultiReader(bytes.NewReader(hdr), strings.NewReader(`{"t":"log","message":"`), neverEnding{})}
	if _, err := NewReader(r, FromWorker).Read(); !errors.Is(err, ErrFrameTooLarge) {
		t.Fatalf("a long log: %v", err)
	}
	if r.n > 64<<10+4 {
		t.Fatalf("read %d bytes of a refused frame", r.n)
	}
}

type countingReader struct {
	r io.Reader
	n int
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n += n
	return n, err
}

type neverEnding struct{}

func (neverEnding) Read(p []byte) (int, error) {
	for i := range p {
		p[i] = 'a'
	}
	return len(p), nil
}

// Break-proof (review 2, M2): a fetch frame whose header holds millions of
// names is refused while it is decoded — the gateway never builds the map
// (it held ~218 MiB for a 23 MiB frame before) — and a header over the
// count or byte cap is refused at once.
func TestHeaderBombIsRefusedBeforeTheMap(t *testing.T) {
	var b bytes.Buffer
	b.WriteString(`{"t":"fetch","seq":1,"id":1,"method":"GET","header":{`)
	limit := FromWorker.Types[TFetch] - 64
	for i := 0; b.Len() < limit; i++ {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(`"` + strconv.FormatInt(int64(i), 36) + `":""`)
	}
	b.WriteString(`}}`)
	f := frame(b.String())
	runtime.GC()
	var m0, m1 runtime.MemStats
	runtime.ReadMemStats(&m0)
	_, err := NewReader(bytes.NewReader(f), FromWorker).Read()
	runtime.ReadMemStats(&m1)
	if !errors.Is(err, ErrRefused) {
		t.Fatalf("a header bomb of %d MiB: %v", len(f)>>20, err)
	}
	// The frame itself, its validation and the first names: a small multiple
	// of the frame, never the map's ~10x.
	if alloc := m1.TotalAlloc - m0.TotalAlloc; alloc > uint64(allocSlack*len(f)) {
		t.Fatalf("decoding a %d MiB frame allocated %d MiB", len(f)>>20, alloc>>20)
	}
	many := `{"t":"fetch","seq":1,"id":1,"method":"GET","header":{`
	for i := 0; i <= MaxHeaders; i++ {
		if i > 0 {
			many += ","
		}
		many += `"h` + strconv.Itoa(i) + `":"v"`
	}
	if _, err := NewReader(bytes.NewReader(frame(many+`}}`)), FromWorker).Read(); !errors.Is(err, ErrRefused) {
		t.Fatalf("%d headers: %v", MaxHeaders+1, err)
	}
	long := `{"t":"fetch","seq":1,"id":1,"method":"GET","header":{"a":"` + strings.Repeat("v", MaxHeaderBytes) + `"}}`
	if _, err := NewReader(bytes.NewReader(frame(long)), FromWorker).Read(); !errors.Is(err, ErrRefused) {
		t.Fatalf("a header of %d bytes: %v", MaxHeaderBytes+1, err)
	}
	for _, bad := range []string{`"header":[1]`, `"header":{"a":1}`, `"header":"x"`} {
		m := `{"t":"fetch","seq":1,"id":1,"method":"GET",` + bad + `}`
		if _, err := NewReader(bytes.NewReader(frame(m)), FromWorker).Read(); err == nil {
			t.Errorf("%s: accepted", bad)
		}
	}
	// The worker's side reads an API answer's header whole.
	var buf bytes.Buffer
	h := map[string]string{}
	for i := 0; i < 100; i++ {
		h["h"+strconv.Itoa(i)] = "v"
	}
	_ = Write(&buf, &Msg{T: TReply, Seq: 1, ID: 1, Status: 200, Header: h})
	if m, err := NewReader(&buf, ToWorker).Read(); err != nil || len(m.Header) != 100 {
		t.Fatalf("a reply's header: %v", err)
	}
}

// Break-proof (review 2, M2): a frame's length allocates nothing; the
// buffer grows as the bytes arrive, so a worker that announces 24 MiB and
// stops makes the gateway hold what it sent, not what it announced.
func TestAnnouncedLengthAllocatesNothing(t *testing.T) {
	pr, pw := io.Pipe()
	defer func() { _ = pw.Close() }()
	go func() {
		hdr := make([]byte, 4)
		binary.BigEndian.PutUint32(hdr, MaxFrameFromWorker)
		_, _ = pw.Write(hdr)
		_, _ = pw.Write([]byte(`{"t":"result","html":"`))
	}()
	runtime.GC()
	var m0, m1 runtime.MemStats
	runtime.ReadMemStats(&m0)
	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _ = NewReader(pr, FromWorker).Read()
	}()
	time.Sleep(200 * time.Millisecond)
	runtime.ReadMemStats(&m1)
	if alloc := m1.TotalAlloc - m0.TotalAlloc; alloc > 1<<20 {
		t.Fatalf("a 24 MiB length with 22 bytes behind it allocated %d KiB", alloc>>10)
	}
	_ = pw.CloseWithError(io.ErrUnexpectedEOF)
	<-done
}

// Break-proof (review 3): the type a frame's cap was chosen by is the type
// it decodes as — a second "t" (or "T": JSON names match without case)
// cannot turn a log-capped frame into a result, nor a result-capped one
// into a fetch past the fetch cap.
func TestTypeIsTheOneTheCapWasChosenBy(t *testing.T) {
	big := strings.Repeat("a", 12<<20) // over the fetch cap, under the result cap
	for _, body := range []string{
		`{"t":"result","html":"` + big + `","t":"fetch","method":"GET","url":"/api/x"}`,
		`{"t":"result","html":"` + big + `","T":"fetch","method":"GET","url":"/api/x"}`,
		`{"t":"log","message":"x","t":"result","html":"page"}`,
	} {
		m, err := NewReader(bytes.NewReader(frame(body)), FromWorker).Read()
		if !errors.Is(err, ErrRefused) {
			typ := ""
			if m != nil {
				typ = m.T
			}
			t.Errorf("a frame that starts as %.12q: read as %q (%v), want ErrRefused", body, typ, err)
		}
	}
	// The worker's reader has no types to hold to.
	if m, err := NewReader(bytes.NewReader(frame(`{"t":"log","T":"close"}`)), ToWorker).Read(); err != nil || m.T != "close" {
		t.Fatalf("%v %v", m, err)
	}
}
