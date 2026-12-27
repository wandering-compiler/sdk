package storage

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"github.com/wandering-compiler/sdk/go/lib/kvfs"
)

// confine checks that key lies under path: `<path>/<rest>` with a non-empty
// rest, no empty, `.` or `..` segment anywhere, no NUL, backslash or other
// control byte (checkSegment), and no segment of
// rest starting with `.` (a local store's in-flight staging files live
// under such a name; no handle a writer makes has one). Keys are
// store-root keys, so every handle stored before aliases existed (a 0.2
// upload's `<bucket_path>/<sub-bucket>/<object>`) passes on the alias of
// the same path.
func confine(alias, path, key string) error {
	if !strings.HasPrefix(key, path+"/") || len(key) == len(path)+1 {
		return fmt.Errorf("%w: %q is not a key under alias %s (path %s/)", ErrOutsideAlias, key, alias, path)
	}
	for _, seg := range strings.Split(key, "/") {
		if err := checkSegment(seg); err != nil {
			return fmt.Errorf("%w: key %q of alias %s has %s", ErrOutsideAlias, key, alias, err.Error())
		}
	}
	for _, seg := range strings.Split(key[len(path)+1:], "/") {
		if strings.HasPrefix(seg, ".") {
			return fmt.Errorf("%w: key %q of alias %s has the hidden segment %q", ErrOutsideAlias, key, alias, seg)
		}
	}
	return nil
}

// confinedReader is a kvfs.Reader that answers only keys under its alias's
// path. It has no write method, so neither a type assertion nor a caller
// holding it can write.
type confinedReader struct {
	d     kvfs.Driver
	path  string
	alias string
	// root is a local store's directory ("" for a bucket): the key must
	// also RESOLVE under <root>/<path>, so a symbolic link inside one
	// alias's directory does not reach another alias of the store. The
	// driver itself only confines to the store root.
	root string
}

// check is confine plus, on a local store, the resolved-path check.
func (c confinedReader) check(key string) error {
	if err := confine(c.alias, c.path, key); err != nil {
		return err
	}
	if c.root == "" {
		return nil
	}
	realRoot, err := filepath.EvalSymlinks(c.root)
	if err != nil {
		// No root yet: nothing under it to follow; the driver reports the
		// missing path.
		return nil
	}
	aliasDir := filepath.Join(realRoot, filepath.FromSlash(c.path))
	target, err := resolveExisting(filepath.Join(c.root, filepath.FromSlash(key)))
	if errors.Is(err, errDanglingLink) || err == nil && !withinDir(aliasDir, target) {
		return fmt.Errorf("%w: key %q of alias %s resolves outside the alias's directory (through a symbolic link)", ErrOutsideAlias, key, c.alias)
	}
	if err != nil {
		// Not an escape: a key below a file (ENOTDIR), a directory the
		// process may not read (EACCES), a failing disk. Reported as
		// itself, so the operator is not sent after a link that is not
		// there.
		return fmt.Errorf("storage: resolve key %q of alias %s: %w", key, c.alias, err)
	}
	return nil
}

// errDanglingLink is resolveExisting's refusal of a link to nothing.
var errDanglingLink = errors.New("a dangling symbolic link")

// resolveExisting resolves every symbolic link on the existing part of p
// and re-appends the part that does not exist yet. A dangling link on the
// way is refused: creating "under" it would create wherever it points.
func resolveExisting(p string) (string, error) {
	var tail []string
	cur := p
	for {
		real, err := filepath.EvalSymlinks(cur)
		if err == nil {
			return filepath.Join(append([]string{real}, tail...)...), nil
		}
		if !errors.Is(err, fs.ErrNotExist) {
			return "", err
		}
		if fi, lerr := os.Lstat(cur); lerr == nil && fi.Mode()&fs.ModeSymlink != 0 {
			return "", errDanglingLink
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			return p, nil
		}
		tail = append([]string{filepath.Base(cur)}, tail...)
		cur = parent
	}
}

// withinDir reports whether p is dir or lies beneath it.
func withinDir(dir, p string) bool {
	rel, err := filepath.Rel(dir, p)
	return err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator))
}

func (c confinedReader) Open(ctx context.Context, key string) (io.ReadCloser, error) {
	if err := c.check(key); err != nil {
		return nil, err
	}
	return c.d.Open(ctx, key)
}

func (c confinedReader) Stat(ctx context.Context, key string) (kvfs.Info, error) {
	if err := c.check(key); err != nil {
		return kvfs.Info{}, err
	}
	return c.d.Stat(ctx, key)
}

func (c confinedReader) OpenSeekable(ctx context.Context, key string) (io.ReadSeekCloser, error) {
	if err := c.check(key); err != nil {
		return nil, err
	}
	return c.d.OpenSeekable(ctx, key)
}

// OpenSeekableSized keeps the driver's HEAD-saving open (kvfs.SizedSeekableOpener).
func (c confinedReader) OpenSeekableSized(ctx context.Context, key string, size int64) (io.ReadSeekCloser, error) {
	if err := c.check(key); err != nil {
		return nil, err
	}
	return kvfs.OpenSeekableSized(ctx, c.d, key, size)
}

// confinedDriver is the writer's kvfs.Driver: the reader's checks on every
// write too.
type confinedDriver struct {
	confinedReader
}

func (c confinedDriver) PutFromTempFile(ctx context.Context, key, tmpPath string) (string, error) {
	if err := c.check(key); err != nil {
		return "", err
	}
	return c.d.PutFromTempFile(ctx, key, tmpPath)
}

func (c confinedDriver) Delete(ctx context.Context, key string) error {
	if err := c.check(key); err != nil {
		return err
	}
	return c.d.Delete(ctx, key)
}

// ContentBlindKeys keeps an encrypting store's refusal of content-derived
// object keys (kvfs.ContentBlindKeyer) behind the confinement.
func (c confinedReader) ContentBlindKeys() bool {
	b, ok := c.d.(kvfs.ContentBlindKeyer)
	return ok && b.ContentBlindKeys()
}

// StagingDir keeps a local store's same-filesystem staging
// (kvfs.StagingDirProvider); "" is os.TempDir for a driver without one.
func (c confinedDriver) StagingDir() (string, error) {
	if sp, ok := c.d.(kvfs.StagingDirProvider); ok {
		return sp.StagingDir()
	}
	return "", nil
}

// ObjectReader reads an object alias. Its keys are store-root keys under
// the alias's path — the handles rows hold.
type ObjectReader struct {
	alias, store, path string
	r                  confinedReader
}

func (*ObjectReader) isHandle() {}

// Alias is the alias's key.
func (o *ObjectReader) Alias() string { return o.alias }

// Store is the store the alias is on.
func (o *ObjectReader) Store() string { return o.store }

// Path is the alias's normalised path.
func (o *ObjectReader) Path() string { return o.path }

// Key names an object of the alias: `<path>/<rel>`. rel is refused when it
// is empty or has an empty, `.` or `..` segment.
func (o *ObjectReader) Key(rel string) (string, error) {
	key := o.path + "/" + rel
	if err := confine(o.alias, o.path, key); err != nil {
		return "", err
	}
	return key, nil
}

// Open streams the object; kvfs.ErrNotFound when it is not there.
func (o *ObjectReader) Open(ctx context.Context, key string) (io.ReadCloser, error) {
	return o.r.Open(ctx, key)
}

// OpenSeekable opens the object for ranged reads.
func (o *ObjectReader) OpenSeekable(ctx context.Context, key string) (io.ReadSeekCloser, error) {
	return o.r.OpenSeekable(ctx, key)
}

// Stat reports the object's size and modification time.
func (o *ObjectReader) Stat(ctx context.Context, key string) (kvfs.Info, error) {
	return o.r.Stat(ctx, key)
}

// Get reads the whole object into memory.
func (o *ObjectReader) Get(ctx context.Context, key string) ([]byte, error) {
	rc, err := o.r.Open(ctx, key)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rc.Close() }()
	return io.ReadAll(rc)
}

// Reader is the alias as a kvfs.Reader, for code that takes one (the
// download route): confined to the alias, with no way to write.
func (o *ObjectReader) Reader() kvfs.Reader { return o.r }

// ObjectWriter writes an object alias: the reader's calls plus Put and
// Delete.
type ObjectWriter struct {
	ObjectReader
	d confinedDriver
}

// Driver is the alias as a kvfs.Driver, for the generated upload code
// (kvfs.Put with a field's placement): every key it is given must be under
// the alias's path.
func (w *ObjectWriter) Driver() kvfs.Driver { return w.d }

// Put stores body at key (a store-root key under the alias, e.g. from
// [ObjectReader.Key]), replacing an object already there, and returns the
// handle. The body is staged first, so a body that fails to read stores
// nothing.
func (w *ObjectWriter) Put(ctx context.Context, key string, body io.Reader) (string, error) {
	if err := w.d.check(key); err != nil {
		return "", err
	}
	dir, err := w.d.StagingDir()
	if err != nil {
		return "", fmt.Errorf("storage: staging dir: %w", err)
	}
	tmp, _, err := kvfs.StageTempFile(body, dir, 0)
	if err != nil {
		return "", err
	}
	defer func() { _ = os.Remove(tmp) }()
	if err := ctx.Err(); err != nil {
		return "", err
	}
	return w.d.PutFromTempFile(ctx, key, tmp)
}

// PutPlaced stores body as a new object laid out by placement p, as the
// upload code does (kvfs.Put); p's bucket path must be the alias's path or
// under it.
func (w *ObjectWriter) PutPlaced(ctx context.Context, p kvfs.Placement, body io.Reader) (string, error) {
	return kvfs.Put(ctx, w.d, p, body)
}

// Delete removes the object; a missing one is not an error.
func (w *ObjectWriter) Delete(ctx context.Context, key string) error {
	return w.d.Delete(ctx, key)
}
