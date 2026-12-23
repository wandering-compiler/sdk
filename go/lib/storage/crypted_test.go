package storage

import (
	"bytes"
	"context"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/wandering-compiler/sdk/go/lib/fieldcrypt"
	"github.com/wandering-compiler/sdk/go/lib/kvfs"
)

// A crypted store: what the writer puts the reader gets back, the directory
// holds none of it, and the object key carries nothing of the content.
func TestOpen_ACryptedStoreKeepsItsFilesEncrypted(t *testing.T) {
	dir := t.TempDir()
	e := env{"W17_STORE_STATEMENTS_DSN": dir, "W17_FIELD_KEYS": fieldcrypt.DevKeys, "W17_ENV": "dev"}
	stores := []StoreSpec{{Name: "statements", Kind: KindObject, Crypted: true}}
	reg, err := Open(context.Background(), cfgWith(e, stores, []AliasSpec{{Key: "csv", Store: "statements", Path: "csv", Access: AccessWrite}}))
	if err != nil {
		t.Fatal(err)
	}
	w, err := reg.ObjectWriter("csv")
	if err != nil {
		t.Fatal(err)
	}
	body := []byte("date;amount;counterparty\n2026-12-23;-1200;a recognisable payee\n")
	handle, err := w.PutPlaced(context.Background(), kvfs.Placement{BucketPath: "csv"}, bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	rc, err := w.Open(context.Background(), handle)
	if err != nil {
		t.Fatal(err)
	}
	got, _ := io.ReadAll(rc)
	_ = rc.Close()
	if !bytes.Equal(got, body) {
		t.Fatalf("read back %q", got)
	}
	if info, err := w.Stat(context.Background(), handle); err != nil || info.Size != int64(len(body)) {
		t.Errorf("Stat = %+v, %v; want the plaintext size", info, err)
	}
	raw, err := os.ReadFile(filepath.Join(dir, handle))
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(raw, []byte("recognisable")) {
		t.Error("the stored file holds the plaintext")
	}
	if strings.Contains(handle, "e3b0c442") || len(handle) < 10 {
		t.Errorf("unexpected handle %q", handle)
	}

	// A reader tier of the same store decrypts too.
	reg2, err := Open(context.Background(), cfgWith(e, stores, []AliasSpec{{Key: "csv", Store: "statements", Path: "csv", Access: AccessRead}}))
	if err != nil {
		t.Fatal(err)
	}
	r, _ := reg2.ObjectReader("csv")
	rc, err = r.Open(context.Background(), handle)
	if err != nil {
		t.Fatal(err)
	}
	got, _ = io.ReadAll(rc)
	_ = rc.Close()
	if !bytes.Equal(got, body) {
		t.Errorf("the reader tier read %q", got)
	}
}

// Without a keyring, or with the public one outside dev, the tier does not
// boot; a KV store cannot be crypted.
func TestOpen_ACryptedStoreNeedsTheKeyring(t *testing.T) {
	dir := t.TempDir()
	stores := []StoreSpec{{Name: "statements", Kind: KindObject, Crypted: true}}
	aliases := []AliasSpec{{Key: "csv", Store: "statements", Path: "csv", Access: AccessWrite}}
	for name, e := range map[string]env{
		"no keyring":             {"W17_STORE_STATEMENTS_DSN": dir},
		"the public key in prod": {"W17_STORE_STATEMENTS_DSN": dir, "W17_FIELD_KEYS": fieldcrypt.DevKeys, "W17_ENV": "production"},
	} {
		if _, err := Open(context.Background(), cfgWith(e, stores, aliases)); err == nil || !strings.Contains(err.Error(), `"statements"`) {
			t.Errorf("%s: boot = %v, want a refusal naming the store", name, err)
		}
	}
	kv := []StoreSpec{{Name: "cache", Kind: KindKV, Crypted: true}}
	if _, err := Open(context.Background(), cfgWith(env{"W17_STORE_CACHE_DSN": "redis://127.0.0.1:1"}, kv,
		[]AliasSpec{{Key: "c", Store: "cache", Path: "c", Access: AccessWrite}})); err == nil || !strings.Contains(err.Error(), "cannot be crypted") {
		t.Errorf("a crypted KV store: %v", err)
	}
}
