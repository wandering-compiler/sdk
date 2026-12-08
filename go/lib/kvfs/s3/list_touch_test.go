package s3

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"sync"
	"testing"
)

// listTouchStore answers ListObjectsV2 in two pages, HEAD with a content type
// and user metadata, and records the copy a Touch sends.
func listTouchStore(t *testing.T, dsnPrefix string) (*Driver, *http.Request) {
	t.Helper()
	var mu sync.Mutex
	var copied http.Request
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		switch {
		case r.Method == http.MethodGet && q.Get("list-type") == "2":
			if !strings.HasPrefix(q.Get("prefix"), "pre/cache/") {
				t.Errorf("list prefix %q, want the driver's prefix in front", q.Get("prefix"))
			}
			w.Header().Set("Content-Type", "application/xml")
			if q.Get("continuation-token") == "" {
				fmt.Fprint(w, `<ListBucketResult><IsTruncated>true</IsTruncated><NextContinuationToken>t2</NextContinuationToken>`+
					`<Contents><Key>pre/cache/a</Key><Size>2</Size><LastModified>2026-12-01T10:00:00Z</LastModified></Contents></ListBucketResult>`)
				return
			}
			fmt.Fprint(w, `<ListBucketResult><IsTruncated>false</IsTruncated>`+
				`<Contents><Key>pre/cache/b</Key><Size>3</Size><LastModified>2026-12-02T10:00:00Z</LastModified></Contents></ListBucketResult>`)
		case r.Method == http.MethodHead:
			w.Header().Set("Content-Type", "application/x-w17")
			w.Header().Set("x-amz-meta-run", "r1")
			w.Header().Set("Content-Length", "2")
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodPut && r.Header.Get("x-amz-copy-source") != "":
			mu.Lock()
			copied = *r.Clone(context.Background())
			mu.Unlock()
			w.Header().Set("Content-Type", "application/xml")
			fmt.Fprint(w, `<CopyObjectResult><LastModified>2026-12-08T10:00:00Z</LastModified><ETag>"x"</ETag></CopyObjectResult>`)
		default:
			w.WriteHeader(http.StatusInternalServerError)
		}
	}))
	t.Cleanup(srv.Close)
	d, err := New(context.Background(), "s3://AKID:SECRET@bucket/"+dsnPrefix+"?endpoint="+srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	return d, &copied
}

// List follows the pages and hands back keys without the driver's prefix.
func TestList_FollowsPagesAndStripsThePrefix(t *testing.T) {
	d, _ := listTouchStore(t, "pre")
	got, err := d.List(context.Background(), "cache/")
	if err != nil {
		t.Fatal(err)
	}
	sort.Slice(got, func(i, j int) bool { return got[i].Key < got[j].Key })
	if len(got) != 2 || got[0].Key != "cache/a" || got[0].Info.Size != 2 || got[1].Key != "cache/b" || got[1].Info.ModTime.Day() != 2 {
		t.Fatalf("List = %+v", got)
	}
}

// Touch copies the object onto itself and keeps its content type and
// metadata.
func TestTouch_CopiesOntoItselfKeepingTheMetadata(t *testing.T) {
	d, copied := listTouchStore(t, "pre")
	if err := d.Touch(context.Background(), "cache/a b"); err != nil {
		t.Fatal(err)
	}
	if src := copied.Header.Get("x-amz-copy-source"); src != "bucket/pre/cache/a%20b" {
		t.Errorf("copy source %q", src)
	}
	if copied.Header.Get("x-amz-metadata-directive") != "REPLACE" {
		t.Errorf("metadata directive %q", copied.Header.Get("x-amz-metadata-directive"))
	}
	if copied.Header.Get("Content-Type") != "application/x-w17" || copied.Header.Get("x-amz-meta-run") != "r1" {
		t.Errorf("the copy dropped the object's own content type or metadata: %v", copied.Header)
	}
}
