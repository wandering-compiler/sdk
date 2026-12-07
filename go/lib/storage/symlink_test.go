package storage

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"github.com/wandering-compiler/sdk/go/lib/kvfs"
)

// On a local store an alias's boundary holds on the RESOLVED path: a
// symlink planted inside one alias's directory (or an alias directory that
// is itself a link) does not reach another alias of the same store.
func TestObject_LocalSymlinksDoNotCrossAliases(t *testing.T) {
	dir := t.TempDir()
	mk := func(rel, body string) {
		t.Helper()
		p := filepath.Join(dir, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	link := func(target, rel string) {
		t.Helper()
		if err := os.Symlink(target, filepath.Join(dir, filepath.FromSlash(rel))); err != nil {
			t.Fatal(err)
		}
	}
	mk("invoices/inv.pdf", "SECRET-INVOICE")
	mk("avatars/sub/a.png", "AVATAR")
	link("../invoices", "avatars/link")          // a directory link to another alias
	link("../invoices/inv.pdf", "avatars/f.pdf") // a file link to another alias's object
	link("sub", "avatars/inside")                // a link that stays in the alias
	link("invoices", "mirror")                   // an alias directory that is a link

	r := openObject(t, dir,
		AliasSpec{Key: "avatars", Path: "avatars", Access: AccessWrite},
		AliasSpec{Key: "invoices", Path: "invoices", Access: AccessRead},
		AliasSpec{Key: "mirror", Path: "mirror", Access: AccessWrite})
	ctx := t.Context()
	w, err := r.ObjectWriter("avatars")
	if err != nil {
		t.Fatal(err)
	}
	m, err := r.ObjectWriter("mirror")
	if err != nil {
		t.Fatal(err)
	}
	type call struct {
		h   *ObjectWriter
		key string
	}
	for _, c := range []call{{w, "avatars/link/inv.pdf"}, {w, "avatars/f.pdf"}, {m, "mirror/inv.pdf"}} {
		if b, err := c.h.Get(ctx, c.key); !errors.Is(err, ErrOutsideAlias) {
			t.Errorf("Get(%q) = %q, %v; want ErrOutsideAlias", c.key, b, err)
		}
		if _, err := c.h.Stat(ctx, c.key); !errors.Is(err, ErrOutsideAlias) {
			t.Errorf("Stat(%q) = %v; want ErrOutsideAlias", c.key, err)
		}
		if _, err := c.h.OpenSeekable(ctx, c.key); !errors.Is(err, ErrOutsideAlias) {
			t.Errorf("OpenSeekable(%q) = %v; want ErrOutsideAlias", c.key, err)
		}
		if _, err := kvfs.OpenSeekableSized(ctx, c.h.Driver(), c.key, 1); !errors.Is(err, ErrOutsideAlias) {
			t.Errorf("OpenSeekableSized(%q) = %v; want ErrOutsideAlias", c.key, err)
		}
		if err := c.h.Delete(ctx, c.key); !errors.Is(err, ErrOutsideAlias) {
			t.Errorf("Delete(%q) = %v; want ErrOutsideAlias", c.key, err)
		}
	}
	for _, c := range []call{{w, "avatars/link/new.txt"}, {m, "mirror/new.txt"}} {
		if _, err := c.h.Put(ctx, c.key, strings.NewReader("x")); !errors.Is(err, ErrOutsideAlias) {
			t.Errorf("Put(%q) = %v; want ErrOutsideAlias", c.key, err)
		}
	}
	if _, err := os.Stat(filepath.Join(dir, "invoices", "new.txt")); err == nil {
		t.Error("a put through a link landed in another alias")
	}
	if b, err := os.ReadFile(filepath.Join(dir, "invoices", "inv.pdf")); err != nil || string(b) != "SECRET-INVOICE" {
		t.Errorf("another alias's object changed: %q, %v", b, err)
	}
	// A link that stays inside the alias, and the alias's own objects, work.
	if b, err := w.Get(ctx, "avatars/inside/a.png"); err != nil || string(b) != "AVATAR" {
		t.Errorf("Get through a link inside the alias = %q, %v", b, err)
	}
	if _, err := w.Put(ctx, "avatars/new/x.txt", strings.NewReader("x")); err != nil {
		t.Errorf("Put of a new key: %v", err)
	}
	inv, err := r.ObjectReader("invoices")
	if err != nil {
		t.Fatal(err)
	}
	if b, err := inv.Get(ctx, "invoices/inv.pdf"); err != nil || string(b) != "SECRET-INVOICE" {
		t.Errorf("the invoices alias's own read = %q, %v", b, err)
	}
}

// A resolve failure that is not a link leaving the alias is reported as
// itself: a key below a file is ENOTDIR, an unreadable directory EACCES —
// never ErrOutsideAlias, which would send the operator after a symbolic
// link that does not exist. A dangling link is still outside the alias.
func TestObject_ResolveErrorsAreNotEscapes(t *testing.T) {
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "avatars", "locked", "in"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "avatars", "f.png"), []byte("PNG"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(dir, "nowhere"), filepath.Join(dir, "avatars", "dangling")); err != nil {
		t.Fatal(err)
	}
	r := openObject(t, dir, AliasSpec{Key: "avatars", Path: "avatars", Access: AccessWrite})
	w, err := r.ObjectWriter("avatars")
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()

	_, err = w.Get(ctx, "avatars/f.png/x")
	if errors.Is(err, ErrOutsideAlias) || !errors.Is(err, syscall.ENOTDIR) {
		t.Errorf("Get below a file = %v; want ENOTDIR, not ErrOutsideAlias", err)
	}
	if _, err := w.Put(ctx, "avatars/f.png/x", strings.NewReader("x")); errors.Is(err, ErrOutsideAlias) || !errors.Is(err, syscall.ENOTDIR) {
		t.Errorf("Put below a file = %v; want ENOTDIR, not ErrOutsideAlias", err)
	}
	for _, key := range []string{"avatars/dangling", "avatars/dangling/x"} {
		if _, err := w.Put(ctx, key, strings.NewReader("x")); !errors.Is(err, ErrOutsideAlias) {
			t.Errorf("Put(%q) through a dangling link = %v; want ErrOutsideAlias", key, err)
		}
	}

	if os.Geteuid() == 0 {
		t.Log("running as root: a mode-000 directory is readable, the EACCES case is skipped")
		return
	}
	locked := filepath.Join(dir, "avatars", "locked")
	if err := os.Chmod(locked, 0); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(locked, 0o755) })
	_, err = w.Get(ctx, "avatars/locked/in/x")
	if errors.Is(err, ErrOutsideAlias) || !errors.Is(err, fs.ErrPermission) {
		t.Errorf("Get below an unreadable directory = %v; want EACCES, not ErrOutsideAlias", err)
	}
}
