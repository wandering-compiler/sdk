package azblob

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/wandering-compiler/sdk/go/lib/kvfs"
)

// fakeKey is the fake store's account key, "SECRETKEY" in base64.
const fakeKey = "U0VDUkVUS0VZ"

// fakeStore answers just enough of the Blob wire for the driver's error
// mapping: a PUT succeeds, anything under `gone` answers 404 BlobNotFound (the
// code the service sets on every answer about a missing blob, a HEAD
// included), anything under `missing` a bare 404 (what a wrong endpoint or
// path answers), anything else 500.
func fakeStore(t *testing.T) *Driver {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPut:
			w.Header().Set("ETag", `"x"`)
			w.WriteHeader(http.StatusCreated)
		case strings.HasSuffix(r.URL.Path, "/gone"):
			w.Header().Set("x-ms-error-code", "BlobNotFound")
			w.WriteHeader(http.StatusNotFound)
		case strings.HasSuffix(r.URL.Path, "/missing"):
			w.WriteHeader(http.StatusNotFound)
		default:
			w.WriteHeader(http.StatusInternalServerError)
		}
	}))
	t.Cleanup(srv.Close)
	d, err := New(context.Background(), "azblob://acct/bucket?key="+fakeKey+"&endpoint="+srv.URL+"/acct")
	if err != nil {
		t.Fatal(err)
	}
	return d
}

// An object the store accepted is stored: a staging file that cannot be
// removed afterwards is a leak to report, not a failed put.
func TestPutFromTempFile_AStagingFileThatCannotBeRemovedIsNotAFailedPut(t *testing.T) {
	d := fakeStore(t)
	tmp := filepath.Join(t.TempDir(), "upload.tmp")
	if err := os.WriteFile(tmp, []byte("body"), 0o600); err != nil {
		t.Fatal(err)
	}
	prev := removeStaging
	removeStaging = func(string) error { return errors.New("read-only file system") }
	defer func() { removeStaging = prev }()
	key, err := d.PutFromTempFile(context.Background(), "k", tmp)
	if err != nil || key != "k" {
		t.Fatalf("PutFromTempFile = %q, %v; want the key and no error — the object is stored", key, err)
	}
}

// BlobNotFound is a missing blob on every call, a HEAD included; a 404
// without it names a wrong endpoint or path, and reading it as ErrNotFound
// would report a misconfigured store as a missing file (and a Delete through
// it as done).
func TestNotFound_OnlyBlobNotFoundIsMissing(t *testing.T) {
	d := fakeStore(t)
	ctx := context.Background()
	if _, err := d.Stat(ctx, "gone"); !errors.Is(err, kvfs.ErrNotFound) {
		t.Errorf("Stat over BlobNotFound = %v, want ErrNotFound", err)
	}
	if _, err := d.Open(ctx, "gone"); !errors.Is(err, kvfs.ErrNotFound) {
		t.Errorf("Open over BlobNotFound = %v, want ErrNotFound", err)
	}
	if err := d.Delete(ctx, "gone"); err != nil {
		t.Errorf("Delete over BlobNotFound = %v, want nil", err)
	}
	if _, err := d.Stat(ctx, "missing"); err == nil || errors.Is(err, kvfs.ErrNotFound) {
		t.Errorf("Stat over a bare 404 = %v, want a store error, not ErrNotFound", err)
	}
	if _, err := d.Open(ctx, "missing"); err == nil || errors.Is(err, kvfs.ErrNotFound) {
		t.Errorf("Open over a bare 404 = %v, want a store error, not ErrNotFound", err)
	}
	err := d.Delete(ctx, "missing")
	if err == nil {
		t.Fatal("Delete over a bare 404 succeeded: a wrong endpoint read as an already-deleted object")
	}
	if strings.Contains(err.Error(), fakeKey) || strings.Contains(err.Error(), "SECRETKEY") {
		t.Errorf("an error echoes the DSN's key: %v", err)
	}
	if !strings.Contains(err.Error(), "HTTP 404") || strings.Contains(err.Error(), "-----") {
		t.Errorf("the store's answer is not shortened to its status: %v", err)
	}
}

// A transport error quotes the request URL, which with a SAS is the token:
// the signature never reaches the message, in whatever encoding it travels.
func TestClean_CutsTheSASOutOfATransportError(t *testing.T) {
	sas := "sv=2024-11-04&sp=r&sig=TOP%2BSECRET%3D"
	d, err := New(context.Background(), "azblob://acct/media?sas="+url.QueryEscape(sas))
	if err != nil {
		t.Fatal(err)
	}
	raw := &url.Error{Op: "Get", URL: "https://acct.blob.core.windows.net/media/k?" + sas, Err: errors.New("connection refused")}
	got := d.clean(raw)
	for _, leak := range []string{"TOP", "SECRET"} {
		if strings.Contains(got.Error(), leak) {
			t.Errorf("the SAS signature leaks: %v", got)
		}
	}
	var ue *url.Error
	if !errors.As(got, &ue) {
		t.Error("the cleaned error lost its cause")
	}
	// A signature from a token the driver did not build is cut too.
	other := d.clean(errors.New(`Get "https://x/y?sv=1&sig=OTHERSIG&se=2"`))
	if strings.Contains(other.Error(), "OTHERSIG") {
		t.Errorf("a foreign signature leaks: %v", other)
	}
}
