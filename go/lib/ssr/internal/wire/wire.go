// Package wire is the protocol between the gateway (lib/ssr/procengine) and
// its render workers (lib/ssr/worker): frames on the worker's stdin and
// stdout, each a 4-byte big-endian length and a JSON message. It is shared by
// both sides and imports no JavaScript engine.
//
//	gateway → worker                 worker → gateway
//	start  {options, bundle}         ready  {isolation}  | error {kind}
//	render {seq, url, timeout}       fetch  {seq, id, method, url, header, body}
//	reply  {seq, id, status, ...}    log    {seq, level, message}
//	cancel {seq}                     result {seq, html, head, status, location} | error {seq, kind, message}
//
// Everything the worker sends is untrusted: the gateway reads it with
// [Reader] under a frame cap and checks every field.
package wire

import (
	"bufio"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
)

// Arg is the hidden first argument that starts a program as a render
// worker: `<program> __w17-ssr-worker`.
const Arg = "__w17-ssr-worker"

// EnvHeap is the one variable a worker is started with besides GOMAXPROCS:
// the heap cap in bytes, which its address-space limit is sized from before
// it reads anything.
const EnvHeap = "W17_SSR_WORKER_HEAP"

// Message types.
const (
	TStart  = "start"
	TReady  = "ready"
	TRender = "render"
	TFetch  = "fetch"
	TReply  = "reply"
	TLog    = "log"
	TCancel = "cancel"
	TResult = "result"
	TError  = "error"
)

// Error kinds.
const (
	KindTimeout   = "timeout"
	KindOOM       = "oom"
	KindJS        = "js"
	KindNotLoaded = "notloaded"
	KindCompile   = "compile"
	KindSpawn     = "spawn"
	KindIsolation = "isolation"
	KindProtocol  = "protocol"
)

// Msg is every message; a type uses the fields its line in the package
// comment names.
type Msg struct {
	T   string `json:"t"`
	Seq uint64 `json:"seq,omitempty"`

	// start
	Heap              int64   `json:"heap,omitempty"`
	Locale            string  `json:"locale,omitempty"`
	SpawnTimeout      int64   `json:"spawnTimeout,omitempty"` // ns
	MaxInFlight       int     `json:"maxInFlight,omitempty"`
	SoftDeadline      float64 `json:"softDeadline,omitempty"`
	MutableIntrinsics bool    `json:"mutableIntrinsics,omitempty"`
	Name              string  `json:"name,omitempty"`
	Source            []byte  `json:"source,omitempty"`

	// ready
	Isolation string `json:"isolation,omitempty"`

	// render
	URL     string `json:"url,omitempty"`
	Timeout int64  `json:"timeout,omitempty"` // ns

	// fetch, reply
	ID     int               `json:"id,omitempty"`
	Method string            `json:"method,omitempty"`
	Header map[string]string `json:"header,omitempty"`
	Body   []byte            `json:"body,omitempty"`
	Status int               `json:"status,omitempty"`
	Err    string            `json:"err,omitempty"`

	// result
	HTML     string `json:"html,omitempty"`
	Head     string `json:"head,omitempty"`
	Location string `json:"location,omitempty"`

	// error, log
	Kind    string `json:"kind,omitempty"`
	Message string `json:"message,omitempty"`
	Level   int    `json:"level,omitempty"`
}

// Caps on what a worker sends (the gateway's side).
const (
	// MaxFrameFromWorker bounds one frame from a worker: a page of
	// MaxHTML with its escapes.
	MaxFrameFromWorker = 24 << 20
	// MaxHTML and MaxHead bound a rendered page's body and head.
	MaxHTML = 8 << 20
	MaxHead = 1 << 20
	// MaxMessage bounds an error's or a log line's text.
	MaxMessage = 4 << 10
	// MaxHeaders, MaxHeaderBytes bound a fetch's header.
	MaxHeaders     = 32
	MaxHeaderBytes = 8 << 10
	// MaxFetchBody bounds a fetch's body (the bridge refuses past 8 MiB).
	MaxFetchBody = 8 << 20
	// MaxFetches is the most fetches one render may send.
	MaxFetches = 256
	// MaxLogs is the most log lines of one render the gateway keeps.
	MaxLogs = 100
)

// MaxFrameToWorker bounds one frame to a worker: a bundle, or an API answer
// (the bridge caps those at 16 MiB) in base64.
const MaxFrameToWorker = 96 << 20

// ErrFrameTooLarge: a frame's length is over the reader's cap.
var ErrFrameTooLarge = errors.New("ssr/wire: frame over the size cap")

// Write writes one frame (no HTML escaping: a page goes as it is).
func Write(w io.Writer, m *Msg) error {
	var buf jsonBuffer
	buf.b = append(buf.b, 0, 0, 0, 0)
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(m); err != nil {
		return err
	}
	b := buf.b
	b = b[:len(b)-1] // Encode's newline
	binary.BigEndian.PutUint32(b, uint32(len(b)-4))
	_, err := w.Write(b)
	return err
}

type jsonBuffer struct{ b []byte }

func (j *jsonBuffer) Write(p []byte) (int, error) {
	j.b = append(j.b, p...)
	return len(p), nil
}

// Reader reads frames of at most Max bytes.
type Reader struct {
	r   *bufio.Reader
	Max int
}

// NewReader reads frames from r, each at most max bytes.
func NewReader(r io.Reader, max int) *Reader {
	return &Reader{r: bufio.NewReaderSize(r, 64<<10), Max: max}
}

// Read reads one frame. A frame over the cap is ErrFrameTooLarge and nothing
// of it is read; one that is not a JSON message, or names no type, is an
// error.
func (r *Reader) Read() (*Msg, error) {
	var hdr [4]byte
	if _, err := io.ReadFull(r.r, hdr[:]); err != nil {
		return nil, err
	}
	n := binary.BigEndian.Uint32(hdr[:])
	if int64(n) > int64(r.Max) {
		return nil, fmt.Errorf("%w: %d bytes, cap %d", ErrFrameTooLarge, n, r.Max)
	}
	b := make([]byte, n)
	if _, err := io.ReadFull(r.r, b); err != nil {
		if errors.Is(err, io.EOF) {
			err = io.ErrUnexpectedEOF
		}
		return nil, err
	}
	m := new(Msg)
	if err := json.Unmarshal(b, m); err != nil {
		return nil, fmt.Errorf("ssr/wire: a frame that is not a message: %w", err)
	}
	if m.T == "" {
		return nil, errors.New("ssr/wire: a message without a type")
	}
	return m, nil
}
