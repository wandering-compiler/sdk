// Package storagegrpc serves a business tier's store aliases over gRPC: the
// w17.common.stores.W17Stores service (proto/common/stores/stores.proto),
// mapped one to one onto the handles lib/storage gives a Go business tier.
//
//	Go business tier                                  W17Stores
//	w.PutPlaced(ctx, gen.<Msg><Field>Placement, body) Put {alias, field}
//	w.Put(ctx, w.Key(name), body)                     Put {alias, name}
//	r.Open / r.Stat / w.Delete                        Open / Stat / Delete
//	kv.Get / kvw.Set / kvw.Delete                     KvGet / KvSet / KvDelete
//
// The server holds the business tier's [storage.Registry] and serves only
// what it holds, with the access it gives: a reader alias is never written,
// and a system feature's alias is not in the registry's app-facing API, so
// it cannot be named here. Every refusal is a status carrying a
// google.rpc.ErrorInfo with domain [Domain]; no message contains a store's
// location or a credential — a driver's own error text goes to the error
// sink, never to the caller.
package storagegrpc

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"syscall"
	"time"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/wandering-compiler/sdk/go/core/observx/obscore"
	"github.com/wandering-compiler/sdk/go/lib/kvfs"
	"github.com/wandering-compiler/sdk/go/lib/storage"
	storespb "github.com/wandering-compiler/sdk/go/pb/common/stores"
)

// Domain is the ErrorInfo domain of every refusal this server answers with.
const Domain = "w17.stores"

// The ErrorInfo reasons, one per row of the error table in stores.proto.
const (
	ReasonNotFound     = "NOT_FOUND"
	ReasonTooLarge     = "TOO_LARGE"
	ReasonUnknownAlias = "UNKNOWN_ALIAS"
	ReasonUnknownField = "UNKNOWN_FIELD"
	ReasonReadOnly     = "READ_ONLY_ALIAS"
	ReasonWrongKind    = "WRONG_KIND"
	ReasonOutside      = "OUTSIDE_ALIAS"
	ReasonTTLRequired  = "TTL_REQUIRED"
	ReasonBadRequest   = "BAD_REQUEST"
	ReasonStoreError   = "STORE_ERROR"
)

const (
	// MaxChunkBytes is the largest Put chunk the server accepts.
	MaxChunkBytes = 1 << 20
	// ChunkBytes is the size of the chunks Open sends; the SDKs send Put
	// chunks of the same size.
	ChunkBytes = 64 << 10
)

// Placement is a business-written table field's placement: the alias it is
// stored on and its upload knobs, as codegen bakes them into a Go tier's
// placement.
type Placement struct {
	Alias string
	kvfs.Placement
}

// DefaultMaxPutBytes caps a Put by name when [WithMaxPutBytes] does not
// set the cap. A field Put is capped by its placement's max_size_bytes.
const DefaultMaxPutBytes = 64 << 20

// Option tunes a [NewServer].
type Option func(*server)

// WithMaxPutBytes caps the body of a Put by name at n bytes (n == 0 keeps
// [DefaultMaxPutBytes]); one byte more is TOO_LARGE, and nothing is stored.
// The body is staged before it is stored, on the store's own filesystem
// for a local store, so a name Put is never uncapped.
func WithMaxPutBytes(n uint64) Option {
	return func(s *server) {
		if n > 0 {
			s.maxPut = n
		}
	}
}

// NewServer serves reg's aliases and placements (keyed by the field's full
// proto name). The map is not copied; the caller must not change it.
func NewServer(reg *storage.Registry, placements map[string]Placement, opts ...Option) storespb.W17StoresServer {
	s := &server{reg: reg, placements: placements, maxPut: DefaultMaxPutBytes}
	for _, o := range opts {
		o(s)
	}
	return s
}

type server struct {
	storespb.UnimplementedW17StoresServer
	reg        *storage.Registry
	placements map[string]Placement
	maxPut     uint64
}

// handle resolves alias to the tier's handle.
func (s *server) handle(alias string) (storage.Handle, error) {
	if alias == "" {
		return nil, badRequest("the alias is empty")
	}
	h, err := s.reg.Instance(alias)
	if err != nil {
		if errors.Is(err, storage.ErrNotConfigured) {
			return nil, fail(codes.FailedPrecondition, ReasonStoreError, "the store of alias "+alias+" is not configured", map[string]string{"alias": alias})
		}
		return nil, fail(codes.InvalidArgument, ReasonUnknownAlias,
			fmt.Sprintf("%q is not a store alias of this business tier", alias), map[string]string{"alias": alias})
	}
	return h, nil
}

func (s *server) objectReader(alias string) (*storage.ObjectReader, error) {
	h, err := s.handle(alias)
	if err != nil {
		return nil, err
	}
	switch v := h.(type) {
	case *storage.ObjectReader:
		return v, nil
	case *storage.ObjectWriter:
		return &v.ObjectReader, nil
	}
	return nil, wrongKind(alias, "an object")
}

func (s *server) objectWriter(alias string) (*storage.ObjectWriter, error) {
	h, err := s.handle(alias)
	if err != nil {
		return nil, err
	}
	switch v := h.(type) {
	case *storage.ObjectWriter:
		return v, nil
	case *storage.ObjectReader:
		return nil, readOnly(alias)
	}
	return nil, wrongKind(alias, "an object")
}

func (s *server) kvReader(alias string) (*storage.KVReader, error) {
	h, err := s.handle(alias)
	if err != nil {
		return nil, err
	}
	switch v := h.(type) {
	case *storage.KVReader:
		return v, nil
	case *storage.KVWriter:
		return &v.KVReader, nil
	}
	return nil, wrongKind(alias, "a KV")
}

func (s *server) kvWriter(alias string) (*storage.KVWriter, error) {
	h, err := s.handle(alias)
	if err != nil {
		return nil, err
	}
	switch v := h.(type) {
	case *storage.KVWriter:
		return v, nil
	case *storage.KVReader:
		return nil, readOnly(alias)
	}
	return nil, wrongKind(alias, "a KV")
}

// Put stores the body that follows the header: by the field's placement
// (kvfs.Put, capped by its max_size_bytes), or at `<path>/<name>` (capped
// by the server's max put bytes). Only the end marker completes the body;
// a stream that closes without it stores nothing.
func (s *server) Put(stream storespb.W17Stores_PutServer) error {
	ctx := stream.Context()
	first, err := stream.Recv()
	if err != nil {
		if errors.Is(err, io.EOF) {
			return badRequest("an empty Put: the first message must be the header")
		}
		return recvError(ctx, err)
	}
	hdr := first.GetHeader()
	if hdr == nil {
		return badRequest("the first message of a Put must be the header")
	}
	alias := hdr.GetAlias()
	var put func(body io.Reader) (string, error)
	var limit uint64
	what := alias
	switch t := hdr.GetTarget().(type) {
	case *storespb.PutHeader_Field:
		p, ok := s.placements[t.Field]
		if !ok {
			return fail(codes.InvalidArgument, ReasonUnknownField,
				fmt.Sprintf("%q is not a field this business tier writes files for", t.Field),
				map[string]string{"field": t.Field})
		}
		if p.Alias != alias {
			return fail(codes.InvalidArgument, ReasonUnknownField,
				fmt.Sprintf("%s is stored on alias %s, not on %s", t.Field, p.Alias, alias),
				map[string]string{"field": t.Field, "alias": alias})
		}
		w, err := s.objectWriter(alias)
		if err != nil {
			return err
		}
		limit, what = p.MaxSizeBytes, t.Field
		put = func(body io.Reader) (string, error) { return w.PutPlaced(ctx, p.Placement, body) }
	case *storespb.PutHeader_Name:
		w, err := s.objectWriter(alias)
		if err != nil {
			return err
		}
		key, err := w.Key(t.Name)
		if err != nil {
			return outside(alias)
		}
		limit = s.maxPut
		put = func(body io.Reader) (string, error) { return w.Put(ctx, key, body) }
	default:
		return badRequest("a Put header names a field or a name")
	}
	body := &putBody{stream: stream, limit: limit}
	handle, err := put(body)
	if err == nil {
		return stream.SendAndClose(&storespb.PutResponse{Handle: handle})
	}
	var bad badRequestError
	switch {
	case ctx.Err() != nil:
		return status.FromContextError(ctx.Err()).Err()
	case errors.As(err, &bad):
		return badRequest(bad.msg)
	case body.recvErr != nil:
		return recvError(ctx, body.recvErr)
	case errors.Is(err, kvfs.ErrTooLarge):
		l := strconv.FormatUint(limit, 10)
		return fail(codes.InvalidArgument, ReasonTooLarge,
			fmt.Sprintf("the file is larger than %s allows (%s bytes)", what, l),
			map[string]string{"alias": alias, "limit_bytes": l})
	case errors.Is(err, storage.ErrOutsideAlias):
		return outside(alias)
	}
	return storeError(ctx, "put", alias, err)
}

// putBody is the Put stream's body as an io.Reader (the W17Files protocol):
// io.EOF only after the end marker whose size matches the chunks.
type putBody struct {
	stream storespb.W17Stores_PutServer
	// limit > 0 caps the body: a chunk past it is kvfs.ErrTooLarge, before
	// it is staged.
	limit   uint64
	buf     []byte
	size    int64
	ended   bool
	err     error
	recvErr error
}

func (b *putBody) Read(p []byte) (int, error) {
	for len(b.buf) == 0 {
		if b.err != nil {
			return 0, b.err
		}
		msg, err := b.stream.Recv()
		switch {
		case errors.Is(err, io.EOF) && b.ended:
			b.err = io.EOF
		case errors.Is(err, io.EOF):
			b.err = badRequestError{"the Put stream closed before its end marker: the body is incomplete, and nothing is stored"}
		case err != nil:
			b.recvErr, b.err = err, err
		case b.ended:
			b.err = badRequestError{"a Put's end marker is its last message; another one followed it"}
		case msg.GetHeader() != nil:
			b.err = badRequestError{"a Put carries one header, first; this one repeats it"}
		case msg.GetEnd() != nil:
			if got := msg.GetEnd().GetSize(); got != b.size {
				b.err = badRequestError{fmt.Sprintf("the Put's end marker says %d bytes; its chunks carried %d", got, b.size)}
				break
			}
			b.ended = true
		default:
			c, ok := msg.GetPart().(*storespb.PutRequest_Chunk)
			if !ok {
				b.err = badRequestError{"a Put message after the header must be a chunk or the end marker"}
				break
			}
			if len(c.Chunk) > MaxChunkBytes {
				b.err = badRequestError{fmt.Sprintf("a Put chunk is at most %d bytes; this one has %d", MaxChunkBytes, len(c.Chunk))}
				break
			}
			b.size += int64(len(c.Chunk))
			if b.limit > 0 && uint64(b.size) > b.limit {
				b.err = kvfs.ErrTooLarge
				break
			}
			b.buf = c.Chunk
		}
	}
	n := copy(p, b.buf)
	b.buf = b.buf[n:]
	return n, nil
}

type badRequestError struct{ msg string }

func (e badRequestError) Error() string { return e.msg }

// Open streams the stored object in chunks of at most [ChunkBytes].
func (s *server) Open(req *storespb.OpenRequest, stream storespb.W17Stores_OpenServer) error {
	ctx := stream.Context()
	r, err := s.objectReader(req.GetAlias())
	if err != nil {
		return err
	}
	rc, err := r.Open(ctx, req.GetHandle())
	if err != nil {
		return objectError(ctx, "open", req.GetAlias(), err)
	}
	defer func() { _ = rc.Close() }()
	buf := make([]byte, ChunkBytes)
	for {
		n, rerr := io.ReadFull(rc, buf)
		if n > 0 {
			if err := stream.Send(&storespb.OpenResponse{Chunk: buf[:n]}); err != nil {
				return err
			}
		}
		switch {
		case rerr == nil:
			continue
		case errors.Is(rerr, io.EOF), errors.Is(rerr, io.ErrUnexpectedEOF):
			return nil
		}
		return storeError(ctx, "read", req.GetAlias(), rerr)
	}
}

// Stat reports the stored object's size and modification time.
func (s *server) Stat(ctx context.Context, req *storespb.StatRequest) (*storespb.StatResponse, error) {
	r, err := s.objectReader(req.GetAlias())
	if err != nil {
		return nil, err
	}
	info, err := r.Stat(ctx, req.GetHandle())
	if err != nil {
		return nil, objectError(ctx, "stat", req.GetAlias(), err)
	}
	return &storespb.StatResponse{Size: info.Size, ModTime: timestamppb.New(info.ModTime)}, nil
}

// Delete removes a stored object of an alias the tier writes.
func (s *server) Delete(ctx context.Context, req *storespb.DeleteRequest) (*storespb.DeleteResponse, error) {
	w, err := s.objectWriter(req.GetAlias())
	if err != nil {
		return nil, err
	}
	if err := w.Delete(ctx, req.GetHandle()); err != nil {
		return nil, objectError(ctx, "delete", req.GetAlias(), err)
	}
	return &storespb.DeleteResponse{}, nil
}

// KvGet reads a key.
func (s *server) KvGet(ctx context.Context, req *storespb.KvGetRequest) (*storespb.KvGetResponse, error) {
	r, err := s.kvReader(req.GetAlias())
	if err != nil {
		return nil, err
	}
	if req.GetKey() == "" {
		return nil, badRequest("the key is empty")
	}
	v, found, err := r.Get(ctx, req.GetKey())
	if err != nil {
		return nil, storeError(ctx, "get", req.GetAlias(), err)
	}
	return &storespb.KvGetResponse{Found: found, Value: v}, nil
}

// KvSet writes a key under the TTL rule of storage.KVWriter.Set.
func (s *server) KvSet(ctx context.Context, req *storespb.KvSetRequest) (*storespb.KvSetResponse, error) {
	w, err := s.kvWriter(req.GetAlias())
	if err != nil {
		return nil, err
	}
	if req.GetKey() == "" {
		return nil, badRequest("the key is empty")
	}
	var ttl time.Duration
	switch {
	case req.GetNoExpiry() && req.GetTtl() != nil:
		return nil, badRequest("ttl and no_expiry exclude each other")
	case req.GetNoExpiry():
		ttl = storage.NoExpiry
	case req.GetTtl() != nil:
		if err := req.GetTtl().CheckValid(); err != nil {
			return nil, badRequest("the ttl is not a valid duration")
		}
		ttl = req.GetTtl().AsDuration()
		if ttl <= 0 {
			return nil, badRequest("a ttl is positive; leave it unset for the alias's default_ttl, or set no_expiry")
		}
	}
	if err := w.Set(ctx, req.GetKey(), req.GetValue(), ttl); err != nil {
		if errors.Is(err, storage.ErrTTLRequired) {
			return nil, fail(codes.InvalidArgument, ReasonTTLRequired,
				"alias "+req.GetAlias()+" has no default_ttl: state the key's ttl, or no_expiry",
				map[string]string{"alias": req.GetAlias()})
		}
		return nil, storeError(ctx, "set", req.GetAlias(), err)
	}
	return &storespb.KvSetResponse{}, nil
}

// KvDelete removes a key; a missing one is not an error.
func (s *server) KvDelete(ctx context.Context, req *storespb.KvDeleteRequest) (*storespb.KvDeleteResponse, error) {
	w, err := s.kvWriter(req.GetAlias())
	if err != nil {
		return nil, err
	}
	if req.GetKey() == "" {
		return nil, badRequest("the key is empty")
	}
	if err := w.Delete(ctx, req.GetKey()); err != nil {
		return nil, storeError(ctx, "delete", req.GetAlias(), err)
	}
	return &storespb.KvDeleteResponse{}, nil
}

// objectError maps an object call's failure: outside the alias, a missing
// object (a handle below a stored object, ENOTDIR on a local store, names
// none either), else a store error — an unreadable directory included.
func objectError(ctx context.Context, op, alias string, err error) error {
	switch {
	case errors.Is(err, storage.ErrOutsideAlias):
		return outside(alias)
	case errors.Is(err, kvfs.ErrNotFound), errors.Is(err, syscall.ENOTDIR):
		return fail(codes.NotFound, ReasonNotFound, "no stored object has this handle on "+alias,
			map[string]string{"alias": alias})
	}
	return storeError(ctx, op, alias, err)
}

// storeError is a driver failure: INTERNAL. The driver's text (which can
// name a bucket or a path) goes to the error sink, never into the status.
func storeError(ctx context.Context, op, alias string, err error) error {
	if ctxErr := ctx.Err(); ctxErr != nil {
		return status.FromContextError(ctxErr).Err()
	}
	obscore.ReportError(ctx, fmt.Errorf("storagegrpc: %s on alias %s: %w", op, alias, err))
	return fail(codes.Internal, ReasonStoreError, "the store of "+alias+" failed to "+op,
		map[string]string{"alias": alias})
}

func recvError(ctx context.Context, err error) error {
	if ctxErr := ctx.Err(); ctxErr != nil {
		return status.FromContextError(ctxErr).Err()
	}
	if _, ok := status.FromError(err); ok {
		return err
	}
	return status.Error(codes.Unknown, err.Error())
}

func badRequest(msg string) error {
	return fail(codes.InvalidArgument, ReasonBadRequest, msg, nil)
}

func readOnly(alias string) error {
	return fail(codes.FailedPrecondition, ReasonReadOnly,
		"another tier writes "+alias+"; this business tier only reads it",
		map[string]string{"alias": alias})
}

func wrongKind(alias, want string) error {
	return fail(codes.InvalidArgument, ReasonWrongKind,
		fmt.Sprintf("alias %s is not on %s store", alias, want),
		map[string]string{"alias": alias})
}

func outside(alias string) error {
	return fail(codes.InvalidArgument, ReasonOutside,
		"the handle or name is not one under alias "+alias+" (no empty, . or .. segment, no backslash or control character)",
		map[string]string{"alias": alias})
}

// fail is a status with the stores ErrorInfo.
func fail(code codes.Code, reason, msg string, meta map[string]string) error {
	st := status.New(code, Domain+": "+strings.TrimSpace(msg))
	if withInfo, err := st.WithDetails(&errdetails.ErrorInfo{Domain: Domain, Reason: reason, Metadata: meta}); err == nil {
		st = withInfo
	}
	return st.Err()
}
