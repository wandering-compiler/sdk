package azblob_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/blockblob"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/container"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/sas"

	"github.com/wandering-compiler/sdk/go/lib/kvfs"
	kvazblob "github.com/wandering-compiler/sdk/go/lib/kvfs/azblob"
)

// Live against a real Blob endpoint: W17_TEST_AZBLOB_DSN is an account-key
// DSN for it (Azurite:
// azblob://devstoreaccount1/kvfs?key=<its well-known key>&endpoint=http://azurite:10000/devstoreaccount1);
// each test swaps in a container of its own. W17_REQUIRE_LIVE_AZBLOB=1 turns
// a missing DSN into a failure, so CI cannot go green by skipping the only
// tests that touch the store.
func liveDSN(t *testing.T) kvazblob.Config {
	t.Helper()
	dsn := os.Getenv("W17_TEST_AZBLOB_DSN")
	if dsn == "" {
		if os.Getenv("W17_REQUIRE_LIVE_AZBLOB") == "1" {
			t.Fatal("W17_REQUIRE_LIVE_AZBLOB=1 but W17_TEST_AZBLOB_DSN is unset")
		}
		t.Skip("W17_TEST_AZBLOB_DSN unset — no Blob endpoint (Azurite) to test against")
	}
	cfg, err := kvazblob.ParseDSN(dsn)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.AccountKey == "" {
		t.Fatal("W17_TEST_AZBLOB_DSN must carry key= (the tests create containers and sign SAS tokens with it)")
	}
	return cfg
}

// dsnFor is cfg's DSN for another container and prefix, with the credential
// given as query (key=… or sas=…).
func dsnFor(cfg kvazblob.Config, ctr, prefix, cred string) string {
	p := "/" + ctr
	if prefix != "" {
		p += "/" + prefix
	}
	return "azblob://" + cfg.Account + p + "?" + cred + "&endpoint=" + cfg.Endpoint
}

func keyParam(cfg kvazblob.Config) string { return "key=" + url.QueryEscape(cfg.AccountKey) }

func rawContainer(t *testing.T, cfg kvazblob.Config, ctr string) *container.Client {
	t.Helper()
	cred, err := container.NewSharedKeyCredential(cfg.Account, cfg.AccountKey)
	if err != nil {
		t.Fatal(err)
	}
	c, err := container.NewClientWithSharedKeyCredential(cfg.Endpoint+"/"+ctr, cred, nil)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func containerName(t *testing.T) string {
	n := "kvfs-" + strings.ToLower(strings.NewReplacer("/", "-", "_", "-").Replace(t.Name()))
	n = strings.ReplaceAll(n, "--", "-")
	if len(n) > 63 {
		n = n[:63]
	}
	return strings.TrimRight(n, "-")
}

// liveDriver is a driver over a fresh container of the test's own, through
// the DSN's account key.
func liveDriver(t *testing.T, prefix string) (*kvazblob.Driver, *container.Client, kvazblob.Config) {
	t.Helper()
	cfg := liveDSN(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	ctr := containerName(t)
	raw := rawContainer(t, cfg, ctr)
	if _, err := raw.Create(ctx, nil); err != nil && !strings.Contains(err.Error(), "ContainerAlreadyExists") {
		t.Fatalf("create container: %v", err)
	}
	d, err := kvazblob.New(ctx, dsnFor(cfg, ctr, prefix, keyParam(cfg)))
	if err != nil {
		t.Fatal(err)
	}
	return d, raw, cfg
}

func stage(t *testing.T, body string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "upload.tmp")
	if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestLive_PutOpenStatDelete(t *testing.T) {
	d, _, _ := liveDriver(t, "")
	ctx := context.Background()
	body := "hello, object store"
	tmp := stage(t, body)
	h, err := d.PutFromTempFile(ctx, "a/b/c.txt", tmp)
	if err != nil {
		t.Fatalf("put: %v", err)
	}
	if h != "a/b/c.txt" {
		t.Errorf("handle = %q, want the key", h)
	}
	if _, err := os.Stat(tmp); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("the staging file is still there after a successful put (%v)", err)
	}
	info, err := d.Stat(ctx, h)
	if err != nil || info.Size != int64(len(body)) || info.ModTime.IsZero() {
		t.Fatalf("stat = %+v, %v", info, err)
	}
	rc, err := d.Open(ctx, h)
	if err != nil {
		t.Fatal(err)
	}
	got, _ := io.ReadAll(rc)
	_ = rc.Close()
	if string(got) != body {
		t.Errorf("open read %q", got)
	}
	// A second put of the key replaces the object whole.
	if _, err := d.PutFromTempFile(ctx, h, stage(t, "v2")); err != nil {
		t.Fatal(err)
	}
	if info, err := d.Stat(ctx, h); err != nil || info.Size != 2 {
		t.Errorf("stat after the overwrite = %+v, %v", info, err)
	}
	if err := d.Delete(ctx, h); err != nil {
		t.Fatal(err)
	}
	if err := d.Delete(ctx, h); err != nil {
		t.Errorf("a second delete of the same key failed: %v", err)
	}
	if _, err := d.Stat(ctx, h); !errors.Is(err, kvfs.ErrNotFound) {
		t.Errorf("stat after delete: %v, want ErrNotFound", err)
	}
}

// A missing key is kvfs.ErrNotFound on every read path — the download handler
// answers 404 from that sentinel and anything else becomes a 500.
func TestLive_MissingIsErrNotFound(t *testing.T) {
	d, _, _ := liveDriver(t, "")
	ctx := context.Background()
	if _, err := d.Open(ctx, "nope"); !errors.Is(err, kvfs.ErrNotFound) {
		t.Errorf("Open: %v", err)
	}
	if _, err := d.Stat(ctx, "nope"); !errors.Is(err, kvfs.ErrNotFound) {
		t.Errorf("Stat: %v", err)
	}
	if _, err := d.OpenSeekable(ctx, "nope"); !errors.Is(err, kvfs.ErrNotFound) {
		t.Errorf("OpenSeekable: %v", err)
	}
}

// A container that is not there is a misconfigured store, not a missing file:
// reads and deletes through it are store errors.
func TestLive_AMissingContainerIsNotAMissingFile(t *testing.T) {
	cfg := liveDSN(t)
	ctx := context.Background()
	d, err := kvazblob.New(ctx, dsnFor(cfg, "kvfs-no-such-container", "", keyParam(cfg)))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := d.Stat(ctx, "k"); err == nil || errors.Is(err, kvfs.ErrNotFound) {
		t.Errorf("Stat: %v, want a store error", err)
	}
	if _, err := d.Open(ctx, "k"); err == nil || errors.Is(err, kvfs.ErrNotFound) {
		t.Errorf("Open: %v, want a store error", err)
	}
	if err := d.Delete(ctx, "k"); err == nil {
		t.Error("Delete through a missing container succeeded")
	}
}

// The download handler serves through http.ServeContent, which seeks; a Range
// request must get exactly its bytes.
func TestLive_RangeThroughServeContent(t *testing.T) {
	d, _, _ := liveDriver(t, "")
	ctx := context.Background()
	body := strings.Repeat("0123456789", 1000)
	h, err := d.PutFromTempFile(ctx, "range.bin", stage(t, body))
	if err != nil {
		t.Fatal(err)
	}
	rs, err := d.OpenSeekable(ctx, h)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rs.Close() }()
	req := httptest.NewRequest(http.MethodGet, "/x", nil)
	req.Header.Set("Range", "bytes=4995-5004")
	rec := httptest.NewRecorder()
	http.ServeContent(rec, req, "range.bin", time.Time{}, rs)
	if rec.Code != http.StatusPartialContent || rec.Body.String() != body[4995:5005] {
		t.Fatalf("range: %d %q, want 206 %q", rec.Code, rec.Body.String(), body[4995:5005])
	}
	// A second, non-adjacent range on the same reader.
	req = httptest.NewRequest(http.MethodGet, "/x", nil)
	req.Header.Set("Range", "bytes=9990-")
	rec = httptest.NewRecorder()
	http.ServeContent(rec, req, "range.bin", time.Time{}, rs)
	if rec.Body.String() != body[9990:] {
		t.Errorf("tail range = %q", rec.Body.String())
	}
	// The sized open (the caller has Stat's size) reads the same bytes.
	sized, err := kvfs.OpenSeekableSized(ctx, d, h, int64(len(body)))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sized.Close() }()
	if _, err := sized.Seek(-5, io.SeekEnd); err != nil {
		t.Fatal(err)
	}
	if got, _ := io.ReadAll(sized); string(got) != body[len(body)-5:] {
		t.Errorf("sized tail = %q", got)
	}
}

// The prefix is applied to every key, and only inside the driver: the handle
// the caller stores stays the key it asked for, and the blob is named with
// real "/" separators (listed by its path, not an escaped one).
func TestLive_PrefixIsInsideTheContainer(t *testing.T) {
	d, raw, _ := liveDriver(t, "uploads/v1")
	ctx := context.Background()
	h, err := d.PutFromTempFile(ctx, "img/x.png", stage(t, "png"))
	if err != nil {
		t.Fatal(err)
	}
	if h != "img/x.png" {
		t.Errorf("handle = %q", h)
	}
	if _, err := raw.NewBlobClient("uploads/v1/img/x.png").GetProperties(ctx, nil); err != nil {
		t.Errorf("the object is not under the prefix: %v", err)
	}
	prefix := "uploads/"
	pager := raw.NewListBlobsFlatPager(&container.ListBlobsFlatOptions{Prefix: &prefix})
	var names []string
	for pager.More() {
		page, err := pager.NextPage(ctx)
		if err != nil {
			t.Fatal(err)
		}
		for _, b := range page.Segment.BlobItems {
			names = append(names, *b.Name)
		}
	}
	if len(names) != 1 || names[0] != "uploads/v1/img/x.png" {
		t.Errorf("listing under the prefix = %q, want [uploads/v1/img/x.png]", names)
	}
}

// A file past the single-put size goes in blocks, committed together: the
// blob reads back whole and is made of the committed blocks.
func TestLive_ALargeFileGoesInBlocks(t *testing.T) {
	d, raw, _ := liveDriver(t, "")
	ctx := context.Background()
	defer kvazblob.SmallBlocksForTest(1024, 1000)()
	var b strings.Builder
	for i := 0; b.Len() < 10_500; i++ {
		b.WriteString(time.Duration(i).String())
	}
	body := b.String()
	h, err := d.PutFromTempFile(ctx, "big.bin", stage(t, body))
	if err != nil {
		t.Fatalf("put: %v", err)
	}
	rc, err := d.Open(ctx, h)
	if err != nil {
		t.Fatal(err)
	}
	got, _ := io.ReadAll(rc)
	_ = rc.Close()
	if string(got) != body {
		t.Fatalf("read back %d bytes, want %d (same content: %v)", len(got), len(body), string(got) == body)
	}
	list, err := raw.NewBlockBlobClient("big.bin").GetBlockList(ctx, blockblob.BlockListTypeAll, nil)
	if err != nil {
		t.Fatal(err)
	}
	want := (len(body) + 999) / 1000
	if n := len(list.CommittedBlocks); n != want {
		t.Errorf("committed blocks = %d, want %d", n, want)
	}
	if n := len(list.UncommittedBlocks); n != 0 {
		t.Errorf("uncommitted blocks left = %d", n)
	}
}

// A failed put leaves the staging file for the caller, per the Driver contract.
func TestLive_FailedPutKeepsTheStagingFile(t *testing.T) {
	cfg := liveDSN(t)
	ctx := context.Background()
	missing, err := kvazblob.New(ctx, dsnFor(cfg, "kvfs-no-such-container", "", keyParam(cfg)))
	if err != nil {
		t.Fatal(err)
	}
	for _, big := range []bool{false, true} {
		restore := func() {}
		if big {
			restore = kvazblob.SmallBlocksForTest(2, 2)
		}
		tmp := stage(t, "kept")
		_, err := missing.PutFromTempFile(ctx, "k", tmp)
		restore()
		if err == nil {
			t.Fatalf("put (blocks: %v) into a container that does not exist succeeded", big)
		}
		if b, err := os.ReadFile(tmp); err != nil || !bytes.Equal(b, []byte("kept")) {
			t.Errorf("the staging file did not survive a failed put (blocks: %v): %v", big, err)
		}
	}
}

// EnsureContainer creates a missing container and leaves an existing one
// alone, so the gateway can call it on every boot.
func TestLive_EnsureContainerCreatesOnlyWhatIsMissing(t *testing.T) {
	cfg := liveDSN(t)
	ctx := context.Background()
	ctr := "kvfs-ensure-" + strings.ReplaceAll(time.Now().Format("150405.000000"), ".", "")
	raw := rawContainer(t, cfg, ctr)
	if _, err := raw.GetProperties(ctx, nil); err == nil {
		t.Fatalf("container %s exists before the test", ctr)
	}
	d, err := kvazblob.New(ctx, dsnFor(cfg, ctr, "", keyParam(cfg)))
	if err != nil {
		t.Fatal(err)
	}
	if err := d.EnsureContainer(ctx); err != nil {
		t.Fatalf("first EnsureContainer: %v", err)
	}
	h, err := d.PutFromTempFile(ctx, "k", stage(t, "v"))
	if err != nil {
		t.Fatalf("put into the ensured container: %v", err)
	}
	if err := d.EnsureContainer(ctx); err != nil {
		t.Fatalf("second EnsureContainer on an existing container: %v", err)
	}
	if _, err := d.Stat(ctx, h); err != nil {
		t.Errorf("the object did not survive a second EnsureContainer: %v", err)
	}
}

// The DSN's key is this store's own, and a wrong one is refused by the store
// (not read as a missing file), without the key in the error.
func TestLive_AWrongKeyIsRefused(t *testing.T) {
	_, _, cfg := liveDriver(t, "")
	ctx := context.Background()
	wrong := "d3Jvbmcta2V5LW5vdC10aGUtYWNjb3VudHM="
	bad, err := kvazblob.New(ctx, dsnFor(cfg, containerName(t), "", "key="+wrong))
	if err != nil {
		t.Fatal(err)
	}
	_, err = bad.Stat(ctx, "k")
	if err == nil || errors.Is(err, kvfs.ErrNotFound) {
		t.Fatalf("a wrong key was not refused by the store: %v", err)
	}
	if strings.Contains(err.Error(), wrong) {
		t.Errorf("the refusal echoes the key: %v", err)
	}
}

// A container SAS is a credential of its own: the driver puts, reads and
// deletes through it, the writer's EnsureContainer passes on the existing
// container, and no error carries the signature.
func TestLive_ContainerSAS(t *testing.T) {
	_, _, cfg := liveDriver(t, "")
	ctx := context.Background()
	ctr := containerName(t)
	cred, err := container.NewSharedKeyCredential(cfg.Account, cfg.AccountKey)
	if err != nil {
		t.Fatal(err)
	}
	perms := sas.ContainerPermissions{Read: true, Add: true, Create: true, Write: true, Delete: true, List: true}
	qp, err := sas.BlobSignatureValues{
		Protocol:      sas.ProtocolHTTPSandHTTP,
		ExpiryTime:    time.Now().UTC().Add(time.Hour),
		ContainerName: ctr,
		Permissions:   perms.String(),
	}.SignWithSharedKey(cred)
	if err != nil {
		t.Fatal(err)
	}
	token := qp.Encode()
	d, err := kvazblob.New(ctx, dsnFor(cfg, ctr, "", "sas="+url.QueryEscape(token)))
	if err != nil {
		t.Fatal(err)
	}
	if err := d.EnsureContainer(ctx); err != nil {
		t.Fatalf("EnsureContainer through a container SAS: %v", err)
	}
	h, err := d.PutFromTempFile(ctx, "sas/k.txt", stage(t, "through a sas"))
	if err != nil {
		t.Fatalf("put: %v", err)
	}
	if info, err := d.Stat(ctx, h); err != nil || info.Size != int64(len("through a sas")) {
		t.Fatalf("stat = %+v, %v", info, err)
	}
	if _, err := d.Stat(ctx, "sas/nope"); !errors.Is(err, kvfs.ErrNotFound) {
		t.Errorf("stat of a missing key through a SAS: %v, want ErrNotFound", err)
	}
	if err := d.Delete(ctx, h); err != nil {
		t.Fatal(err)
	}
	// A SAS for another container is refused, without its signature.
	other, err := kvazblob.New(ctx, dsnFor(cfg, "kvfs-not-this-one", "", "sas="+url.QueryEscape(token)))
	if err != nil {
		t.Fatal(err)
	}
	_, err = other.Stat(ctx, "k")
	if err == nil || errors.Is(err, kvfs.ErrNotFound) {
		t.Fatalf("a SAS for another container was not refused: %v", err)
	}
	if err := other.EnsureContainer(ctx); err == nil {
		t.Error("EnsureContainer through a SAS for another container succeeded")
	}
	q, _ := url.ParseQuery(token)
	if sig := q.Get("sig"); strings.Contains(err.Error(), sig) || strings.Contains(err.Error(), url.QueryEscape(sig)) {
		t.Errorf("the refusal carries the SAS signature: %v", err)
	}
}
