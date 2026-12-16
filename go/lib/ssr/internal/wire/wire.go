// Package wire is the protocol between the gateway (lib/ssr/procengine) and
// its render worker processes (lib/ssr/worker): frames on the worker's stdin
// and stdout, each a 4-byte big-endian length and a JSON message whose first
// member is its type (`{"t":"…"`). It is shared by both sides and imports no
// JavaScript engine.
//
// One worker process holds several runtimes; every request the gateway
// makes carries a sequence number of its own (seq), and every answer the
// worker sends names the request it belongs to:
//
//	gateway → worker                       worker → gateway
//	start  {options, bundle}      seq 0    ready  {isolation}  | error {kind}       seq 0
//	spawn  {seq, rt}                       spawned {seq}       | error {seq, kind}
//	render {seq, rt, url, timeout}         fetch  {seq, id, method, url, header, body}
//	reply  {seq, id, status, ...}          log    {seq, level, message}
//	cancel {seq}                           result {seq, html, head, status, location}
//	close  {rt}                                                | error {seq, kind, message}
//
// A log may come with any request (the bundle's top level logs during
// spawn), at most [MaxLogs] of one request.
//
// Everything the worker sends is untrusted: the gateway reads it with
// [FromWorker]'s limits — the type is read and checked before the rest of
// the frame, each type has its own size cap, the frame's buffer grows only
// as its bytes arrive, and a fetch's header is counted while it is decoded,
// before any map is built.
package wire

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
)

// Arg is the first argument the gateway starts a worker program with:
// `<program> __w17-ssr-worker`. A worker program refuses to run without it.
const Arg = "__w17-ssr-worker"

// The worker's environment: the only variables it is started with besides
// GOMAXPROCS. It reads them before it confines itself (its limits are sized
// from them), then clears its environment.
const (
	// EnvHeap is a runtime's JavaScript heap cap in bytes.
	EnvHeap = "W17_SSR_WORKER_HEAP"
	// EnvRuntimes is the most runtimes the process may hold.
	EnvRuntimes = "W17_SSR_WORKER_RUNTIMES"
	// EnvProcesses is how many worker processes of the gateway share the
	// user's task count (the thread bound is sized for all of them).
	EnvProcesses = "W17_SSR_WORKER_PROCESSES"
	// EnvUID is the user (and group) id a worker started as root switches
	// to; "" or "-1" keeps the user it was started as.
	EnvUID = "W17_SSR_WORKER_UID"
	// EnvAllowCgo, "1", lets a worker built with cgo run without the
	// layers a cgo binary cannot apply to every thread (tests only).
	EnvAllowCgo = "W17_SSR_WORKER_ALLOW_CGO"
	// EnvCgoArenas is in the environment of a cgo worker (tests only):
	// glibc's malloc arenas bounded to one. Each otherwise reserves 64 MiB
	// of address space (up to eight per core), which RLIMIT_AS does not
	// leave room for on a host with many cores. A binary without cgo
	// ignores it.
	EnvCgoArenas = "MALLOC_ARENA_MAX=1"
)

// Message types.
const (
	TStart   = "start"
	TReady   = "ready"
	TSpawn   = "spawn"
	TSpawned = "spawned"
	TRender  = "render"
	TFetch   = "fetch"
	TReply   = "reply"
	TLog     = "log"
	TCancel  = "cancel"
	TClose   = "close"
	TResult  = "result"
	TError   = "error"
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
	// RT names a runtime of the process (spawn, render, close).
	RT int `json:"rt,omitempty"`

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
	// MaxHTML with its escapes (a result; other types are capped far
	// lower, see FromWorker).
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
	// MaxLogs is the most log lines one request (a spawn, a render, the
	// start) may send; the worker drops the rest, so more is a violation.
	MaxLogs = 100
	// MaxFetchURL bounds a fetch's URL.
	MaxFetchURL = 16 << 10
)

// MaxThreads is the Go runtime's thread cap in a worker of n runtimes and
// gomaxprocs scheduler threads (GOMAXPROCS): one thread per P running Go
// code and as many again parked or blocked (the pipes, the confinement's
// measurement parks GOMAXPROCS+4), sysmon, and room to spare. A worker's
// thread bound (RLIMIT_NPROC) gives it this many beyond what its user runs
// when it confines itself, once per worker process sharing the user.
func MaxThreads(runtimes, gomaxprocs int) int { return 64 + 8*runtimes + 2*gomaxprocs }

// MaxFrameToWorker bounds one frame to a worker: a bundle, or an API answer
// (the bridge caps those at 16 MiB) in base64.
const MaxFrameToWorker = 96 << 20

// small is the cap of a frame that carries no page, body or bundle.
const small = 64 << 10

// Limits are what a Reader accepts.
type Limits struct {
	// Max bounds a frame's length.
	Max int
	// Types, when set, are the only message types accepted, each with its
	// own cap on the frame's length; the type is read before the rest of
	// the frame.
	Types map[string]int
	// MaxHeaders and MaxHeaderBytes, when set, bound a message's header
	// while it is decoded (count of names, bytes of names and values).
	MaxHeaders, MaxHeaderBytes int
}

// FromWorker are the gateway's limits on a worker's frames.
var FromWorker = Limits{
	Max: MaxFrameFromWorker,
	Types: map[string]int{
		TReady:   small,
		TSpawned: small,
		TLog:     small,
		TError:   small,
		// base64 of the body, the URL and the header, with room for the
		// JSON around them.
		TFetch:  (MaxFetchBody+2)/3*4 + MaxFetchURL + 2*MaxHeaderBytes + small,
		TResult: MaxFrameFromWorker,
	},
	MaxHeaders:     MaxHeaders,
	MaxHeaderBytes: MaxHeaderBytes,
}

// ToWorker are the worker's limits on the gateway's frames.
var ToWorker = Limits{Max: MaxFrameToWorker}

// Errors of Read.
var (
	// ErrFrameTooLarge: a frame's length is over the reader's cap (for its
	// type).
	ErrFrameTooLarge = errors.New("ssr/wire: frame over the size cap")
	// ErrRefused: a frame of a type the reader does not accept, or whose
	// header is over the caps.
	ErrRefused = errors.New("ssr/wire: frame refused")
)

// Write writes one frame (no HTML escaping: a page goes as it is). The
// type is the frame's first member.
func Write(w io.Writer, m *Msg) error {
	b, err := Encode(m)
	if err != nil {
		return err
	}
	_, err = w.Write(b)
	return err
}

// Encode returns m's frame.
func Encode(m *Msg) ([]byte, error) {
	var buf jsonBuffer
	buf.b = append(buf.b, 0, 0, 0, 0)
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(m); err != nil {
		return nil, err
	}
	b := buf.b
	b = b[:len(b)-1] // Encode's newline
	binary.BigEndian.PutUint32(b, uint32(len(b)-4))
	return b, nil
}

type jsonBuffer struct{ b []byte }

func (j *jsonBuffer) Write(p []byte) (int, error) {
	j.b = append(j.b, p...)
	return len(p), nil
}

// Reader reads frames under its Limits.
type Reader struct {
	r *bufio.Reader
	l Limits
}

// NewReader reads frames from r under l.
func NewReader(r io.Reader, l Limits) *Reader {
	return &Reader{r: bufio.NewReaderSize(r, 64<<10), l: l}
}

// typePrefix is how every frame starts: the type is its first member.
const typePrefix = `{"t":"`

// Read reads one frame. A frame over the cap (its type's cap, when the
// reader has Types) is ErrFrameTooLarge and nothing past its type is read;
// a type the reader does not accept, a header over the caps, or a frame
// that decodes as another type than the one it starts with, is ErrRefused;
// one that is not a JSON message, or names no type, is an error. The
// frame's buffer grows as its bytes arrive, so a length alone allocates
// nothing.
func (r *Reader) Read() (*Msg, error) {
	var hdr [4]byte
	if _, err := io.ReadFull(r.r, hdr[:]); err != nil {
		return nil, err
	}
	n := int64(binary.BigEndian.Uint32(hdr[:]))
	if n > int64(r.l.Max) {
		return nil, fmt.Errorf("%w: %d bytes, cap %d", ErrFrameTooLarge, n, r.l.Max)
	}
	var buf bytes.Buffer
	var typ string
	if r.l.Types != nil {
		// The type, then its cap, before the rest is read.
		head := min(n, int64(len(typePrefix)+16))
		if _, err := io.CopyN(&buf, r.r, head); err != nil {
			return nil, short(err)
		}
		b := buf.Bytes()
		if !bytes.HasPrefix(b, []byte(typePrefix)) {
			return nil, errors.New("ssr/wire: a frame that does not start with its type")
		}
		end := bytes.IndexByte(b[len(typePrefix):], '"')
		if end < 0 {
			return nil, errors.New("ssr/wire: a frame whose type is not a short name")
		}
		t := string(b[len(typePrefix) : len(typePrefix)+end])
		limit, ok := r.l.Types[t]
		if !ok {
			return nil, fmt.Errorf("%w: a %q message", ErrRefused, clip(t))
		}
		if n > int64(limit) {
			return nil, fmt.Errorf("%w: a %s frame of %d bytes, cap %d", ErrFrameTooLarge, t, n, limit)
		}
		n -= head
		typ = t
	}
	if _, err := io.CopyN(&buf, r.r, n); err != nil {
		return nil, short(err)
	}
	m, err := r.decode(buf.Bytes())
	if err != nil {
		return nil, err
	}
	if m.T == "" {
		return nil, errors.New("ssr/wire: a message without a type")
	}
	if r.l.Types != nil && m.T != typ {
		// A second "t" (or "T": JSON names match without case) after the
		// one the cap was chosen by.
		return nil, fmt.Errorf("%w: a %s frame that decodes as %q", ErrRefused, typ, clip(m.T))
	}
	return m, nil
}

func short(err error) error {
	if errors.Is(err, io.EOF) {
		return io.ErrUnexpectedEOF
	}
	return err
}

func clip(s string) string {
	if len(s) > 16 {
		return s[:16]
	}
	return s
}

// msgFields is Msg without its methods, for decoding beside a raw header.
type msgFields Msg

// decode unmarshals a frame; under header caps the header is decoded on its
// own, counted token by token, before any map is built.
func (r *Reader) decode(b []byte) (*Msg, error) {
	m := new(Msg)
	if r.l.MaxHeaders == 0 && r.l.MaxHeaderBytes == 0 {
		if err := json.Unmarshal(b, m); err != nil {
			return nil, fmt.Errorf("ssr/wire: a frame that is not a message: %w", err)
		}
		return m, nil
	}
	var aux struct {
		*msgFields
		// Shallower than msgFields.Header, so it takes "header".
		Header json.RawMessage `json:"header,omitempty"`
	}
	aux.msgFields = (*msgFields)(m)
	if err := json.Unmarshal(b, &aux); err != nil {
		return nil, fmt.Errorf("ssr/wire: a frame that is not a message: %w", err)
	}
	h, err := decodeHeader(aux.Header, r.l.MaxHeaders, r.l.MaxHeaderBytes)
	if err != nil {
		return nil, err
	}
	m.Header = h
	return m, nil
}

// decodeHeader decodes a JSON object of strings, refusing it as soon as it
// holds more than maxN names or more than maxBytes of names and values.
func decodeHeader(raw json.RawMessage, maxN, maxBytes int) (map[string]string, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return nil, nil
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	if t, err := dec.Token(); err != nil || t != json.Delim('{') {
		return nil, fmt.Errorf("%w: a header that is not an object", ErrRefused)
	}
	type kv struct{ k, v string }
	var kvs []kv
	size := 0
	for dec.More() {
		k, err := dec.Token()
		if err != nil {
			return nil, fmt.Errorf("%w: a header: %w", ErrRefused, err)
		}
		v, err := dec.Token()
		if err != nil {
			return nil, fmt.Errorf("%w: a header: %w", ErrRefused, err)
		}
		ks, ok1 := k.(string)
		vs, ok2 := v.(string)
		if !ok1 || !ok2 {
			return nil, fmt.Errorf("%w: a header value that is not a string", ErrRefused)
		}
		size += len(ks) + len(vs)
		if (maxN > 0 && len(kvs) >= maxN) || (maxBytes > 0 && size > maxBytes) {
			return nil, fmt.Errorf("%w: a header over %d names or %d bytes", ErrRefused, maxN, maxBytes)
		}
		kvs = append(kvs, kv{ks, vs})
	}
	out := make(map[string]string, len(kvs))
	for _, e := range kvs {
		out[e.k] = e.v
	}
	return out, nil
}
