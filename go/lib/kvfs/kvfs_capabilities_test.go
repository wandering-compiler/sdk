package kvfs_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sort"
	"testing"
	"time"

	"github.com/wandering-compiler/sdk/go/lib/kvfs"
	"github.com/wandering-compiler/sdk/go/lib/kvfs/local_fs"
	"github.com/wandering-compiler/sdk/go/lib/kvfs/memory"
)

type listToucher interface {
	kvfs.Driver
	kvfs.Lister
	kvfs.Toucher
}

func put(t *testing.T, d kvfs.Driver, key, body string) {
	t.Helper()
	tmp := filepath.Join(t.TempDir(), "x")
	if err := os.WriteFile(tmp, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := d.PutFromTempFile(context.Background(), key, tmp); err != nil {
		t.Fatal(err)
	}
}

// List reports exactly the objects under the prefix, with their sizes;
// Touch moves an object's modification time and leaves its content; a
// missing key is ErrNotFound.
func TestListAndTouch(t *testing.T) {
	root := t.TempDir()
	for name, d := range map[string]listToucher{"memory": memory.New(), "local_fs": local_fs.New(root)} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			put(t, d, "cache/o1/p1/a", "aa")
			put(t, d, "cache/o1/p1/b", "bbb")
			put(t, d, "cache/o1/p2/c", "c")
			put(t, d, "other/d", "d")
			got, err := d.List(ctx, "cache/o1/p1/")
			if err != nil {
				t.Fatal(err)
			}
			sort.Slice(got, func(i, j int) bool { return got[i].Key < got[j].Key })
			if len(got) != 2 || got[0].Key != "cache/o1/p1/a" || got[0].Info.Size != 2 || got[1].Key != "cache/o1/p1/b" || got[1].Info.Size != 3 {
				t.Fatalf("List = %+v", got)
			}
			if none, err := d.List(ctx, "nothing/"); err != nil || len(none) != 0 {
				t.Fatalf("List of an empty prefix = %+v, %v", none, err)
			}
			before, _ := d.Stat(ctx, "cache/o1/p1/a")
			time.Sleep(20 * time.Millisecond)
			if err := d.Touch(ctx, "cache/o1/p1/a"); err != nil {
				t.Fatal(err)
			}
			after, _ := d.Stat(ctx, "cache/o1/p1/a")
			if !after.ModTime.After(before.ModTime) || after.Size != 2 {
				t.Errorf("Touch: %v -> %v, size %d", before.ModTime, after.ModTime, after.Size)
			}
			if err := d.Touch(ctx, "cache/missing"); !errors.Is(err, kvfs.ErrNotFound) {
				t.Errorf("Touch of a missing key = %v, want ErrNotFound", err)
			}
		})
	}
}

// The local driver never lists its staging area.
func TestList_LocalSkipsStaging(t *testing.T) {
	d := local_fs.New(t.TempDir())
	dir, err := d.StagingDir()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "inflight"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	got, err := d.List(context.Background(), "")
	if err != nil || len(got) != 0 {
		t.Fatalf("List = %+v, %v; want nothing (staging is not part of the key space)", got, err)
	}
}
