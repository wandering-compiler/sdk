package crypted

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/wandering-compiler/sdk/go/lib/fieldcrypt"
	"github.com/wandering-compiler/sdk/go/lib/kvfs"
	"github.com/wandering-compiler/sdk/go/lib/kvfs/memory"
)

func keyring(t *testing.T, versions ...int) *fieldcrypt.Keyring {
	t.Helper()
	var spec []string
	for _, v := range versions {
		k := make([]byte, fieldcrypt.KeyBytes)
		// Deterministic per version, so two keyrings sharing a version share
		// its key (the rotation test).
		for i := range k {
			k[i] = byte(v*31 + i)
		}
		spec = append(spec, itoa(v)+":"+base64.StdEncoding.EncodeToString(k))
	}
	kr, err := fieldcrypt.Parse(strings.Join(spec, ","))
	if err != nil {
		t.Fatal(err)
	}
	return kr
}

func itoa(v int) string { return string(rune('0' + v)) }

func randomBytes(t *testing.T, n int) []byte {
	t.Helper()
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		t.Fatal(err)
	}
	return b
}

// put stores body under key through d, the way an upload does.
func put(t *testing.T, d kvfs.Driver, key string, body []byte) {
	t.Helper()
	tmp := filepath.Join(t.TempDir(), "upload")
	if err := os.WriteFile(tmp, body, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := d.PutFromTempFile(context.Background(), key, tmp); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(tmp); !os.IsNotExist(err) {
		t.Errorf("the plaintext staging file is still there after a put: %v", err)
	}
}

func readAll(t *testing.T, d kvfs.Reader, key string) ([]byte, error) {
	t.Helper()
	rc, err := d.Open(context.Background(), key)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rc.Close() }()
	return io.ReadAll(rc)
}

func rawOf(t *testing.T, m *memory.Driver, key string) []byte {
	t.Helper()
	b, err := readAll(t, m, key)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

var sizes = []int{0, 1, ChunkSize - 1, ChunkSize, ChunkSize + 1, 3*ChunkSize + 5}

// Whatever goes in comes out, the store holds none of it, and the sizes
// agree both ways.
func TestDriver_RoundTripAndTheStoreHoldsNoPlaintext(t *testing.T) {
	m := memory.New()
	d := Wrap(m, keyring(t, 1))
	for _, n := range sizes {
		body := randomBytes(t, n)
		if n > 0 {
			copy(body, "a recognisable statement line: IBAN CZ65 0800 0000 1920 0014 5399")
		}
		key := "k" + itoa(n%10) + "-" + string(rune('a'+len(body)%26))
		put(t, d, key, body)
		got, err := readAll(t, d, key)
		if err != nil || !bytes.Equal(got, body) {
			t.Fatalf("size %d: read back %d bytes, %v", n, len(got), err)
		}
		raw := rawOf(t, m, key)
		if int64(len(raw)) != StoredSize(int64(n)) {
			t.Errorf("size %d: stored %d bytes, StoredSize says %d", n, len(raw), StoredSize(int64(n)))
		}
		if p, err := PlainSize(int64(len(raw))); err != nil || p != int64(n) {
			t.Errorf("size %d: PlainSize(%d) = %d, %v", n, len(raw), p, err)
		}
		if n > 16 && bytes.Contains(raw, body[:16]) {
			t.Errorf("size %d: the stored object contains the plaintext", n)
		}
		info, err := d.Stat(context.Background(), key)
		if err != nil || info.Size != int64(n) {
			t.Errorf("size %d: Stat = %+v, %v", n, info, err)
		}
	}
}

// Seeks land on their chunk: what a Range request reads matches the plaintext
// at that offset, by OpenSeekable and by the sized open the gateway uses.
func TestDriver_SeeksAndRanges(t *testing.T) {
	m := memory.New()
	d := Wrap(m, keyring(t, 1))
	body := randomBytes(t, 3*ChunkSize+777)
	put(t, d, "obj", body)
	for _, open := range []func() (io.ReadSeekCloser, error){
		func() (io.ReadSeekCloser, error) { return d.OpenSeekable(context.Background(), "obj") },
		func() (io.ReadSeekCloser, error) {
			return kvfs.OpenSeekableSized(context.Background(), d, "obj", int64(len(body)))
		},
	} {
		rs, err := open()
		if err != nil {
			t.Fatal(err)
		}
		for _, off := range []int64{ChunkSize*2 + 10, 5, int64(len(body)) - 3, ChunkSize, 0} {
			if _, err := rs.Seek(off, io.SeekStart); err != nil {
				t.Fatal(err)
			}
			got := make([]byte, 100)
			n, err := io.ReadFull(rs, got)
			want := body[off:min(off+100, int64(len(body)))]
			if !bytes.Equal(got[:n], want) || (err != nil && !errors.Is(err, io.ErrUnexpectedEOF)) {
				t.Errorf("at %d: read %d bytes, %v", off, n, err)
			}
		}
		_ = rs.Close()
	}

	// http.ServeContent, as the download handler serves it.
	rs, err := d.OpenSeekable(context.Background(), "obj")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rs.Close() }()
	req := httptest.NewRequest(http.MethodGet, "/f", nil)
	req.Header.Set("Range", "bytes=70000-70099")
	rec := httptest.NewRecorder()
	http.ServeContent(rec, req, "f", time.Time{}, rs)
	if rec.Code != http.StatusPartialContent || !bytes.Equal(rec.Body.Bytes(), body[70000:70100]) {
		t.Errorf("Range: %d, %d bytes", rec.Code, rec.Body.Len())
	}
}

// An altered object does not open: a flipped byte, a cut-off end, a chunk
// moved, another object's header, a cipher text extended.
func TestDriver_AnAlteredObjectIsRefused(t *testing.T) {
	kr := keyring(t, 1)
	body := randomBytes(t, 2*ChunkSize+100)
	for name, alter := range map[string]func(raw, other []byte) []byte{
		"a flipped byte": func(raw, _ []byte) []byte { raw[HeaderSize+ChunkSize+7] ^= 1; return raw },
		"a cut-off last chunk": func(raw, _ []byte) []byte {
			return raw[:HeaderSize+2*sealedChunk]
		},
		"chunks swapped": func(raw, _ []byte) []byte {
			a := append([]byte(nil), raw[HeaderSize:HeaderSize+sealedChunk]...)
			copy(raw[HeaderSize:], raw[HeaderSize+sealedChunk:HeaderSize+2*sealedChunk])
			copy(raw[HeaderSize+sealedChunk:], a)
			return raw
		},
		"another object's header": func(raw, other []byte) []byte { copy(raw, other[:HeaderSize]); return raw },
		"extended":                func(raw, _ []byte) []byte { return append(raw, make([]byte, 40)...) },
		"not an object at all":    func(_, _ []byte) []byte { return []byte("plain bytes someone put in the bucket") },
	} {
		t.Run(name, func(t *testing.T) {
			m := memory.New()
			d := Wrap(m, kr)
			put(t, d, "obj", body)
			put(t, d, "other", body)
			raw := alter(rawOf(t, m, "obj"), rawOf(t, m, "other"))
			m.PutBytes("obj", raw)
			if got, err := readAll(t, d, "obj"); err == nil && bytes.Equal(got, body) {
				t.Fatal("an altered object read back as the original")
			} else if err == nil {
				t.Fatalf("an altered object read without an error (%d bytes)", len(got))
			}
		})
	}
}

// Another keyring cannot open an object; a rotated keyring that still holds
// the old key can, and writes new objects under the new one.
func TestDriver_KeysAndRotation(t *testing.T) {
	m := memory.New()
	body := randomBytes(t, 1000)
	put(t, Wrap(m, keyring(t, 1)), "old", body)
	if _, err := readAll(t, Wrap(m, keyring(t, 2)), "old"); err == nil {
		t.Error("a keyring without the object's key opened it")
	}
	rotated := Wrap(m, keyring(t, 1, 2))
	if got, err := readAll(t, rotated, "old"); err != nil || !bytes.Equal(got, body) {
		t.Errorf("the rotated keyring cannot read the old object: %v", err)
	}
	put(t, rotated, "new", body)
	if _, err := readAll(t, Wrap(m, keyring(t, 1)), "new"); err == nil {
		t.Error("a new object was sealed under the old key")
	}
}

// A failed put leaves the plaintext staging file for the caller, as the
// driver contract says, and stores nothing.
func TestDriver_AFailedPutLeavesTheStagingFile(t *testing.T) {
	d := Wrap(failing{memory.New()}, keyring(t, 1))
	tmp := filepath.Join(t.TempDir(), "upload")
	if err := os.WriteFile(tmp, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := d.PutFromTempFile(context.Background(), "k", tmp); err == nil {
		t.Fatal("a failing store's put succeeded")
	}
	if _, err := os.Stat(tmp); err != nil {
		t.Errorf("the staging file is gone after a failed put: %v", err)
	}
	entries, _ := os.ReadDir(filepath.Dir(tmp))
	if len(entries) != 1 {
		t.Errorf("the ciphertext staging file was left behind: %d files", len(entries))
	}
}

type failing struct{ *memory.Driver }

func (failing) PutFromTempFile(context.Context, string, string) (string, error) {
	return "", errors.New("store down")
}

// A crypted store's object keys carry nothing of the content.
func TestKeyFor_ACryptedStoreGetsContentBlindKeys(t *testing.T) {
	const hash = "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08"
	plain, err := kvfs.KeyFor(memory.New(), hash)
	if err != nil || !strings.HasPrefix(plain, hash+"-") {
		t.Errorf("a plain store's key %q does not start with the hash", plain)
	}
	blind, err := kvfs.KeyFor(Wrap(memory.New(), keyring(t, 1)), hash)
	if err != nil || strings.Contains(blind, hash) || len(blind) != len(plain) {
		t.Errorf("a crypted store's key %q carries the hash, or another shape", blind)
	}
}
