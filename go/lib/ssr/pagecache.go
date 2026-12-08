package ssr

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/wandering-compiler/sdk/go/lib/kvfs"
	localfs "github.com/wandering-compiler/sdk/go/lib/kvfs/local_fs"
	"github.com/wandering-compiler/sdk/go/lib/storage"
)

// Entry is one cached page.
type Entry struct {
	// RenderedAt is when the render STARTED: an invalidation that arrives
	// while it runs leaves the page stale.
	RenderedAt time.Time `json:"rendered_at"`
	Status     int       `json:"status"`
	Location   string    `json:"location,omitempty"`
	HTML       string    `json:"html"`
	Head       string    `json:"head"`
	// Entities are the types the render's API calls read.
	Entities []Entity `json:"entities,omitempty"`
}

// entryVersion is the first byte of a stored entry; another one is a miss.
const entryVersion byte = 1

// maxEntry bounds what a read accepts from the store.
const maxEntry = 64 << 20

// PageCache stores rendered pages on an object store, nothing in memory: a
// hit costs one store read, and RAM stays free.
type PageCache struct {
	d    kvfs.Driver
	base string // <alias path>/<frontend>/<bundle12>
}

// NewPageCache returns the cache of one frontend and bundle on d under the
// alias path.
func NewPageCache(d kvfs.Driver, aliasPath, frontend, bundleID string) *PageCache {
	return &PageCache{d: d, base: joinKey(aliasPath, frontend, bundleID)}
}

func joinKey(parts ...string) string {
	var out []string
	for _, p := range parts {
		if p = strings.Trim(p, "/"); p != "" {
			out = append(out, p)
		}
	}
	return strings.Join(out, "/")
}

// KeyOf is where the page of a canonical key (hex SHA-256) is stored.
func (c *PageCache) KeyOf(key string) string {
	return c.base + "/p/" + key[:2] + "/" + key
}

// Get returns the stored entry, nil when there is none (or it cannot be
// read as one: an older version, a torn write the driver let through).
func (c *PageCache) Get(ctx context.Context, key string) (*Entry, error) {
	rc, err := c.d.Open(ctx, c.KeyOf(key))
	if err != nil {
		if errors.Is(err, kvfs.ErrNotFound) {
			return nil, nil
		}
		return nil, err
	}
	defer func() { _ = rc.Close() }()
	b, err := io.ReadAll(io.LimitReader(rc, maxEntry+1))
	if err != nil {
		return nil, err
	}
	if len(b) < 2 || len(b) > maxEntry || b[0] != entryVersion {
		return nil, nil
	}
	var e Entry
	if json.Unmarshal(b[1:], &e) != nil {
		return nil, nil
	}
	return &e, nil
}

// Put stores the entry: staged to a temporary file, then moved into place,
// so a reader sees the old entry or the new one, never half of it.
func (c *PageCache) Put(ctx context.Context, key string, e *Entry) error {
	b, err := json.Marshal(e)
	if err != nil {
		return err
	}
	return putBytes(ctx, c.d, c.KeyOf(key), append([]byte{entryVersion}, b...))
}

func putBytes(ctx context.Context, d kvfs.Driver, key string, b []byte) error {
	dir := ""
	if sp, ok := d.(kvfs.StagingDirProvider); ok {
		if s, err := sp.StagingDir(); err == nil {
			dir = s
		}
	}
	if dir == "" {
		dir = os.TempDir()
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	f, err := os.CreateTemp(dir, "w17-ssr-*")
	if err != nil {
		return err
	}
	tmp := f.Name()
	if _, err := f.Write(b); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return err
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	if _, err := d.PutFromTempFile(ctx, key, tmp); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return nil
}

// ObjectAlias is the page cache's store alias as the feature receives it
// (lib/storage/system's Store is one): the object store's driver, confined to
// the alias, and the alias's path.
type ObjectAlias interface {
	Objects() (kvfs.Driver, string, error)
}

// OpenStore returns the page cache's store: the SSR_PAGE_CACHE alias, or —
// with no alias (nil, or one whose store is left unset under W17_ENV=dev) —
// a new directory under the system's temporary directory,
// `<tmp>/w17-ssr-<prefix in lower case>-<random>` (os.MkdirTemp: a name
// nobody can predict, mode 0700, so another local user cannot plant pages
// in it), with a warning logged: it serves one replica and a restart starts
// a new, empty one. Nothing evicts its pages — a stale one is only skipped
// on read (TTL, stamps) — so it is meant for a laptop or one short-lived
// replica; the directories of earlier runs are left for the system's
// temporary-file cleanup. An alias on a KV store is refused: the page cache
// is an object alias.
func OpenStore(a ObjectAlias, prefix string, logf func(string, ...any)) (kvfs.Driver, string, error) {
	if logf == nil {
		logf = func(string, ...any) {}
	}
	if a != nil {
		d, p, err := a.Objects()
		switch {
		case err == nil:
			return d, p, nil
		case errors.Is(err, storage.ErrNotConfigured):
			logf("ssr: the page cache's store is not configured (%v)", err)
		default:
			return nil, "", fmt.Errorf("ssr: the page cache alias: %w", err)
		}
	}
	dir, err := os.MkdirTemp("", "w17-ssr-"+strings.ToLower(prefix)+"-*")
	if err != nil {
		return nil, "", fmt.Errorf("ssr: the page cache's temporary directory: %w", err)
	}
	if err := localfs.EnsureRoot(dir); err != nil {
		return nil, "", fmt.Errorf("ssr: the page cache's temporary directory: %w", err)
	}
	logf("ssr: no store alias of feature SSR_PAGE_CACHE: pages are cached in %s, which only this replica sees and a restart loses — declare an OBJECT alias `writer: WRITER_SYSTEM, feature: SSR_PAGE_CACHE` and set its store's W17_STORE_<NAME>_DSN", dir)
	return localfs.New(dir), "ssr", nil
}
