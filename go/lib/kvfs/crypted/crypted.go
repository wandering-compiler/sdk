// Package crypted is a kvfs driver that keeps every object encrypted in the
// store underneath it: an uploaded file field declared `crypted`
// ((w17.field).upload.crypted). Whoever takes the bucket — a leaked policy, a
// copied backup, the provider's breach — and not the application's keys gets
// nothing readable. A process holding the keys reads and writes through the
// wrapper as through any driver: the gateway's uploads and downloads, image
// variants, the business tier's Store().
//
// It does not defend against a compromised process that holds the keys, as
// CRYPTED_SECRET does not.
//
// # Format (w17 crypted object, version 1)
//
// An object is a fixed-size header and a run of chunks:
//
//	header  (HeaderSize bytes)
//	  magic        "W17CF1\n\x00"                       8
//	  wrapped len  uint16 big-endian                    2
//	  wrapped key  the object's data key, sealed by the keyring
//	               (fieldcrypt randomised: w17c.<ver>.r.…)
//	  nonce base   8 random bytes
//	  zero padding to HeaderSize
//	chunk i (ChunkSize plaintext bytes, the last one shorter, possibly empty)
//	  AES-256-GCM(data key, nonce = nonce base ‖ uint32 i,
//	              aad = sha256(header) ‖ uint32 i ‖ final flag)
//
// Every object has its own random data key, so the keyring encrypts 32 bytes
// per object and a key rotation keeps working the way it does for
// CRYPTED_SECRET (the wrapped key names its key version). The additional data
// ties each chunk to its header, its place and whether it is the last: a
// reordered, spliced, truncated or extended object fails to open. An empty
// file is one empty final chunk, so even it is authenticated.
//
// The header's size is fixed and every chunk but the last is full, so the
// plaintext size follows from the stored size alone (PlainSize): Stat costs
// no read, and a seek lands on its chunk directly (Range requests).
package crypted

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/wandering-compiler/sdk/go/lib/fieldcrypt"
	"github.com/wandering-compiler/sdk/go/lib/kvfs"
)

const (
	// HeaderSize is the fixed header in front of every object.
	HeaderSize = 256
	// ChunkSize is the plaintext of one full chunk.
	ChunkSize = 64 << 10
	tagSize   = 16
	// sealedChunk is a full chunk as stored.
	sealedChunk = ChunkSize + tagSize
	magic       = "W17CF1\n\x00"
	dataKeySize = 32
)

// ErrCorrupt is an object that is not a crypted object, or one that was
// altered: a wrong header, a chunk that does not authenticate, a size no
// object of this format has.
var ErrCorrupt = errors.New("crypted: the stored object is not an intact crypted object")

// Keys seals and opens the data keys: a *fieldcrypt.Keyring.
type Keys interface {
	EncryptRandomised(plain string) (string, error)
	Decrypt(stored string) (string, error)
}

var _ Keys = (*fieldcrypt.Keyring)(nil)

// PlainSize is the plaintext size of an object stored as size bytes.
func PlainSize(stored int64) (int64, error) {
	body := stored - HeaderSize
	if body < tagSize {
		return 0, ErrCorrupt
	}
	chunks := (body + sealedChunk - 1) / sealedChunk
	last := body - (chunks-1)*sealedChunk
	if last < tagSize {
		return 0, ErrCorrupt
	}
	return body - chunks*tagSize, nil
}

// StoredSize is the stored size of a plain-byte object.
func StoredSize(plain int64) int64 {
	chunks := plain/ChunkSize + 1
	if plain > 0 && plain%ChunkSize == 0 {
		chunks--
	}
	return HeaderSize + plain + chunks*tagSize
}

// header is an object's parsed header.
type header struct {
	aead  cipher.AEAD
	nonce [8]byte
	sum   [sha256.Size]byte
}

func (h *header) nonceFor(i uint32) []byte {
	n := make([]byte, 12)
	copy(n, h.nonce[:])
	binary.BigEndian.PutUint32(n[8:], i)
	return n
}

func (h *header) aad(i uint32, final bool) []byte {
	a := make([]byte, 0, sha256.Size+5)
	a = append(a, h.sum[:]...)
	a = binary.BigEndian.AppendUint32(a, i)
	if final {
		return append(a, 1)
	}
	return append(a, 0)
}

func newAEAD(key []byte) (cipher.AEAD, error) {
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	return cipher.NewGCM(block)
}

// newHeader makes a fresh data key and the header that carries it sealed.
func newHeader(keys Keys) ([]byte, *header, error) {
	dk := make([]byte, dataKeySize)
	if _, err := rand.Read(dk); err != nil {
		return nil, nil, fmt.Errorf("crypted: data key: %w", err)
	}
	wrapped, err := keys.EncryptRandomised(base64.RawStdEncoding.EncodeToString(dk))
	if err != nil {
		return nil, nil, fmt.Errorf("crypted: sealing the data key: %w", err)
	}
	if len(magic)+2+len(wrapped)+8 > HeaderSize {
		return nil, nil, fmt.Errorf("crypted: a sealed data key of %d bytes does not fit the header", len(wrapped))
	}
	h := &header{}
	if _, err := rand.Read(h.nonce[:]); err != nil {
		return nil, nil, fmt.Errorf("crypted: nonce: %w", err)
	}
	buf := make([]byte, HeaderSize)
	copy(buf, magic)
	binary.BigEndian.PutUint16(buf[len(magic):], uint16(len(wrapped)))
	off := len(magic) + 2
	off += copy(buf[off:], wrapped)
	copy(buf[off:], h.nonce[:])
	if h.aead, err = newAEAD(dk); err != nil {
		return nil, nil, err
	}
	h.sum = sha256.Sum256(buf)
	return buf, h, nil
}

// parseHeader opens the header's data key.
func parseHeader(buf []byte, keys Keys) (*header, error) {
	if len(buf) != HeaderSize || string(buf[:len(magic)]) != magic {
		return nil, ErrCorrupt
	}
	n := int(binary.BigEndian.Uint16(buf[len(magic):]))
	off := len(magic) + 2
	if off+n+8 > HeaderSize {
		return nil, ErrCorrupt
	}
	for _, b := range buf[off+n+8:] {
		if b != 0 {
			return nil, ErrCorrupt
		}
	}
	plain, err := keys.Decrypt(string(buf[off : off+n]))
	if err != nil {
		return nil, fmt.Errorf("crypted: opening the data key: %w", err)
	}
	dk, err := base64.RawStdEncoding.DecodeString(plain)
	if err != nil || len(dk) != dataKeySize {
		return nil, ErrCorrupt
	}
	h := &header{}
	copy(h.nonce[:], buf[off+n:off+n+8])
	if h.aead, err = newAEAD(dk); err != nil {
		return nil, err
	}
	h.sum = sha256.Sum256(buf)
	return h, nil
}

// Encrypt writes src, sealed, to dst. size is src's length in bytes: the
// last chunk is known by it, so src is never read ahead.
func Encrypt(keys Keys, dst io.Writer, src io.Reader, size int64) error {
	buf, h, err := newHeader(keys)
	if err != nil {
		return err
	}
	if _, err := dst.Write(buf); err != nil {
		return err
	}
	chunk := make([]byte, ChunkSize)
	sealed := make([]byte, 0, sealedChunk)
	left := size
	for i := uint32(0); ; i++ {
		n := int64(ChunkSize)
		if left < n {
			n = left
		}
		if _, err := io.ReadFull(src, chunk[:n]); err != nil {
			return fmt.Errorf("crypted: reading the plaintext: %w", err)
		}
		left -= n
		final := left == 0
		sealed = h.aead.Seal(sealed[:0], h.nonceFor(i), chunk[:n], h.aad(i, final))
		if _, err := dst.Write(sealed); err != nil {
			return err
		}
		if final {
			return nil
		}
		if i == ^uint32(0) {
			return errors.New("crypted: the object has more chunks than the format counts")
		}
	}
}

// reader decrypts an object; it seeks when the stored stream does.
type reader struct {
	src    io.Reader
	closer io.Closer
	h      *header
	plain  int64 // plaintext size
	chunks int64
	pos    int64 // plaintext offset of the next Read
	cur    int64 // index of the chunk in buf, -1 for none
	next   int64 // index of the chunk the stored stream stands at
	buf    []byte
	sealed []byte
}

func newReader(keys Keys, src io.ReadCloser, stored int64) (*reader, error) {
	plain, err := PlainSize(stored)
	if err != nil {
		return nil, err
	}
	hb := make([]byte, HeaderSize)
	if _, err := io.ReadFull(src, hb); err != nil {
		return nil, ErrCorrupt
	}
	h, err := parseHeader(hb, keys)
	if err != nil {
		return nil, err
	}
	body := stored - HeaderSize
	return &reader{
		src: src, closer: src, h: h, plain: plain,
		chunks: (body + sealedChunk - 1) / sealedChunk,
		cur:    -1,
		buf:    make([]byte, 0, ChunkSize),
		sealed: make([]byte, sealedChunk),
	}, nil
}

// load decrypts chunk i into buf, seeking the stored stream to it unless it
// already stands there (a sequential read never seeks).
func (r *reader) load(i int64) error {
	if r.next != i {
		s, ok := r.src.(io.Seeker)
		if !ok {
			return errors.New("crypted: the stored stream cannot seek")
		}
		if _, err := s.Seek(HeaderSize+i*sealedChunk, io.SeekStart); err != nil {
			return err
		}
		r.next = i
	}
	n := int64(sealedChunk)
	final := i == r.chunks-1
	if final {
		n = r.plain - i*ChunkSize + tagSize
	}
	r.cur = -1
	if _, err := io.ReadFull(r.src, r.sealed[:n]); err != nil {
		return ErrCorrupt
	}
	r.next = i + 1
	out, err := r.h.aead.Open(r.buf[:0], r.h.nonceFor(uint32(i)), r.sealed[:n], r.h.aad(uint32(i), final))
	if err != nil {
		return ErrCorrupt
	}
	r.buf, r.cur = out, i
	return nil
}

func (r *reader) Read(p []byte) (int, error) {
	if r.pos >= r.plain {
		// An empty object still has its final chunk to authenticate.
		if r.plain == 0 && r.cur < 0 {
			if err := r.load(0); err != nil {
				return 0, err
			}
		}
		return 0, io.EOF
	}
	i := r.pos / ChunkSize
	if i != r.cur {
		if err := r.load(i); err != nil {
			return 0, err
		}
	}
	n := copy(p, r.buf[r.pos-i*ChunkSize:])
	r.pos += int64(n)
	return n, nil
}

func (r *reader) Seek(offset int64, whence int) (int64, error) {
	var abs int64
	switch whence {
	case io.SeekStart:
		abs = offset
	case io.SeekCurrent:
		abs = r.pos + offset
	case io.SeekEnd:
		abs = r.plain + offset
	default:
		return 0, errors.New("crypted: invalid whence")
	}
	if abs < 0 {
		return 0, errors.New("crypted: negative position")
	}
	r.pos = abs
	return abs, nil
}

func (r *reader) Close() error { return r.closer.Close() }

// Driver is a kvfs.Driver that encrypts what it stores in the driver it
// wraps. Optional capabilities of the wrapped driver it can keep (staging,
// listing, touching, sized seeks) it keeps.
type Driver struct {
	inner kvfs.Driver
	keys  Keys
}

// Wrap is d with every object encrypted under keys.
func Wrap(d kvfs.Driver, keys Keys) *Driver { return &Driver{inner: d, keys: keys} }

// Unwrap is the driver underneath: ciphertext, for what moves objects
// without reading them (a GC deleting, a copy between stores).
func (d *Driver) Unwrap() kvfs.Driver { return d.inner }

// ContentBlindKeys says objects in this store must not be named by their
// content (kvfs.KeyFor): a key carrying the plaintext's hash would tell the
// bucket's reader which objects hold the same bytes, and lets anyone who
// can guess a file confirm it is there.
func (d *Driver) ContentBlindKeys() bool { return true }

func (d *Driver) Stat(ctx context.Context, key string) (kvfs.Info, error) {
	info, err := d.inner.Stat(ctx, key)
	if err != nil {
		return info, err
	}
	if info.Size, err = PlainSize(info.Size); err != nil {
		return kvfs.Info{}, fmt.Errorf("%s: %w", key, err)
	}
	return info, nil
}

func (d *Driver) Open(ctx context.Context, key string) (io.ReadCloser, error) {
	info, err := d.inner.Stat(ctx, key)
	if err != nil {
		return nil, err
	}
	rc, err := d.inner.Open(ctx, key)
	if err != nil {
		return nil, err
	}
	r, err := newReader(d.keys, rc, info.Size)
	if err != nil {
		_ = rc.Close()
		return nil, fmt.Errorf("%s: %w", key, err)
	}
	return r, nil
}

func (d *Driver) OpenSeekable(ctx context.Context, key string) (io.ReadSeekCloser, error) {
	info, err := d.inner.Stat(ctx, key)
	if err != nil {
		return nil, err
	}
	return d.openSeekable(ctx, key, info.Size)
}

// OpenSeekableSized takes the PLAINTEXT size the caller read with Stat.
func (d *Driver) OpenSeekableSized(ctx context.Context, key string, size int64) (io.ReadSeekCloser, error) {
	return d.openSeekable(ctx, key, StoredSize(size))
}

func (d *Driver) openSeekable(ctx context.Context, key string, stored int64) (io.ReadSeekCloser, error) {
	rc, err := kvfs.OpenSeekableSized(ctx, d.inner, key, stored)
	if err != nil {
		return nil, err
	}
	r, err := newReader(d.keys, rc, stored)
	if err != nil {
		_ = rc.Close()
		return nil, fmt.Errorf("%s: %w", key, err)
	}
	return r, nil
}

// PutFromTempFile encrypts the file at tmpPath beside it and stores that.
// As the contract says, the plaintext file is gone after a success and left
// in place after an error.
func (d *Driver) PutFromTempFile(ctx context.Context, key, tmpPath string) (string, error) {
	src, err := os.Open(tmpPath)
	if err != nil {
		return "", err
	}
	defer func() { _ = src.Close() }()
	st, err := src.Stat()
	if err != nil {
		return "", err
	}
	enc, err := os.CreateTemp(filepath.Dir(tmpPath), filepath.Base(tmpPath)+".w17c-*")
	if err != nil {
		return "", fmt.Errorf("crypted: staging the ciphertext: %w", err)
	}
	encPath := enc.Name()
	defer func() { _ = os.Remove(encPath) }() // renamed away on success
	if err := Encrypt(d.keys, enc, src, st.Size()); err != nil {
		_ = enc.Close()
		return "", err
	}
	if err := enc.Close(); err != nil {
		return "", err
	}
	handle, err := d.inner.PutFromTempFile(ctx, key, encPath)
	if err != nil {
		return "", err
	}
	_ = os.Remove(tmpPath)
	return handle, nil
}

func (d *Driver) Delete(ctx context.Context, key string) error { return d.inner.Delete(ctx, key) }

// StagingDir is the wrapped driver's, so the ciphertext lands beside it.
func (d *Driver) StagingDir() (string, error) {
	if sp, ok := d.inner.(kvfs.StagingDirProvider); ok {
		return sp.StagingDir()
	}
	return "", nil // os.TempDir, as for any driver without one
}

// List reports plaintext sizes.
func (d *Driver) List(ctx context.Context, prefix string) ([]kvfs.Entry, error) {
	l, ok := d.inner.(kvfs.Lister)
	if !ok {
		return nil, errors.New("crypted: the wrapped driver cannot list")
	}
	entries, err := l.List(ctx, prefix)
	if err != nil {
		return nil, err
	}
	for i := range entries {
		if n, err := PlainSize(entries[i].Info.Size); err == nil {
			entries[i].Info.Size = n
		}
	}
	return entries, nil
}

func (d *Driver) Touch(ctx context.Context, key string) error {
	t, ok := d.inner.(kvfs.Toucher)
	if !ok {
		return errors.New("crypted: the wrapped driver cannot touch")
	}
	return t.Touch(ctx, key)
}

var (
	_ kvfs.Driver              = (*Driver)(nil)
	_ kvfs.SizedSeekableOpener = (*Driver)(nil)
	_ kvfs.StagingDirProvider  = (*Driver)(nil)
	_ kvfs.Lister              = (*Driver)(nil)
	_ kvfs.Toucher             = (*Driver)(nil)
)
