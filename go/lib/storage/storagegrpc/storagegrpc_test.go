package storagegrpc_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/wandering-compiler/sdk/go/lib/kvfs"
	"github.com/wandering-compiler/sdk/go/lib/storage"
	"github.com/wandering-compiler/sdk/go/lib/storage/storagegrpc"
	storespb "github.com/wandering-compiler/sdk/go/pb/common/stores"
)

const invoiceField = "app.billing.Invoice.pdf"

type fixture struct {
	c    storespb.W17StoresClient
	root string
	mr   *miniredis.Miniredis
}

func newFixture(t *testing.T, opts ...storagegrpc.Option) *fixture {
	t.Helper()
	root := t.TempDir()
	mr := miniredis.RunT(t)
	env := map[string]string{"W17_STORE_MEDIA_DSN": root, "W17_STORE_CACHE_DSN": "redis://" + mr.Addr()}
	reg, err := storage.Open(context.Background(), storage.Config{
		Tier:   "business",
		Stores: []storage.StoreSpec{{Name: "media", Kind: storage.KindObject}, {Name: "cache", Kind: storage.KindKV, Eviction: storage.EvictionAllowed}},
		Aliases: []storage.AliasSpec{
			{Key: "avatars", Store: "media", Path: "avatars", Access: storage.AccessRead},
			{Key: "invoices", Store: "media", Path: "billing/invoices", Access: storage.AccessWrite},
			{Key: "rates", Store: "cache", Path: "billing:rates", Access: storage.AccessWrite, DefaultTTL: 15 * time.Minute},
			{Key: "flags", Store: "cache", Path: "billing:flags", Access: storage.AccessWrite},
			{Key: "seen", Store: "cache", Path: "billing:seen", Access: storage.AccessRead},
			{Key: "w17-dpop-replay", Store: "cache", Path: "w17:x", Feature: storage.FeatureSSRPageCache},
		},
		LookupEnv: func(k string) (string, bool) { v, ok := env[k]; return v, ok },
		Environ:   func() []string { return nil },
		Logger:    slog.New(slog.DiscardHandler),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reg.Close() })
	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer()
	storespb.RegisterW17StoresServer(srv, storagegrpc.NewServer(reg, map[string]storagegrpc.Placement{
		invoiceField:               {Alias: "invoices", Placement: kvfs.Placement{BucketPath: "/billing/invoices/pdf", ExpectedObjects: 1 << 20, MaxPerBucket: 1000, MaxSizeBytes: 10}},
		"app.billing.Avatar.image": {Alias: "avatars", Placement: kvfs.Placement{BucketPath: "/avatars"}},
	}, opts...))
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	cc, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cc.Close() })
	return &fixture{c: storespb.NewW17StoresClient(cc), root: root, mr: mr}
}

func ctx(t *testing.T) context.Context {
	c, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	return c
}

func (f *fixture) put(t *testing.T, hdr *storespb.PutHeader, body []byte, end bool) (string, error) {
	t.Helper()
	st, err := f.c.Put(ctx(t))
	if err != nil {
		t.Fatal(err)
	}
	if err := st.Send(&storespb.PutRequest{Part: &storespb.PutRequest_Header{Header: hdr}}); err != nil {
		t.Fatal(err)
	}
	if len(body) > 0 {
		_ = st.Send(&storespb.PutRequest{Part: &storespb.PutRequest_Chunk{Chunk: body}})
	}
	if end {
		_ = st.Send(&storespb.PutRequest{Part: &storespb.PutRequest_End{End: &storespb.PutEnd{Size: int64(len(body))}}})
	}
	resp, err := st.CloseAndRecv()
	if err != nil {
		return "", err
	}
	return resp.GetHandle(), nil
}

func reason(err error) string {
	st, _ := status.FromError(err)
	for _, d := range st.Details() {
		if info, ok := d.(*errdetails.ErrorInfo); ok {
			return info.Reason
		}
	}
	return ""
}

func (f *fixture) read(t *testing.T, alias, handle string) ([]byte, error) {
	t.Helper()
	st, err := f.c.Open(ctx(t), &storespb.OpenRequest{Alias: alias, Handle: handle})
	if err != nil {
		return nil, err
	}
	var out bytes.Buffer
	for {
		m, err := st.Recv()
		if errors.Is(err, io.EOF) {
			return out.Bytes(), nil
		}
		if err != nil {
			return nil, err
		}
		out.Write(m.GetChunk())
	}
}

func TestObjectRoundTrip(t *testing.T) {
	f := newFixture(t)
	h, err := f.put(t, &storespb.PutHeader{Alias: "invoices", Target: &storespb.PutHeader_Field{Field: invoiceField}}, []byte("%PDF"), true)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(h, "billing/invoices/pdf/") {
		t.Errorf("handle %q is not a store-root key under the field's placement", h)
	}
	got, err := f.read(t, "invoices", h)
	if err != nil || string(got) != "%PDF" {
		t.Fatalf("Open = %q, %v", got, err)
	}
	st, err := f.c.Stat(ctx(t), &storespb.StatRequest{Alias: "invoices", Handle: h})
	if err != nil || st.GetSize() != 4 {
		t.Fatalf("Stat = %v, %v", st, err)
	}
	h2, err := f.put(t, &storespb.PutHeader{Alias: "invoices", Target: &storespb.PutHeader_Name{Name: "2026/report.txt"}}, []byte("r"), true)
	if err != nil || h2 != "billing/invoices/2026/report.txt" {
		t.Fatalf("named Put = %q, %v", h2, err)
	}
	if _, err := os.Stat(filepath.Join(f.root, "billing", "invoices", "2026", "report.txt")); err != nil {
		t.Errorf("not on the store: %v", err)
	}
	if _, err := f.c.Delete(ctx(t), &storespb.DeleteRequest{Alias: "invoices", Handle: h2}); err != nil {
		t.Fatal(err)
	}
	if _, err := f.read(t, "invoices", h2); status.Code(err) != codes.NotFound || reason(err) != storagegrpc.ReasonNotFound {
		t.Errorf("a deleted object = %v", err)
	}
}

func TestPutStoresOnlyAfterTheEnd(t *testing.T) {
	f := newFixture(t)
	if _, err := f.put(t, &storespb.PutHeader{Alias: "invoices", Target: &storespb.PutHeader_Name{Name: "half.txt"}}, []byte("x"), false); reason(err) != storagegrpc.ReasonBadRequest {
		t.Errorf("a Put without its end = %v", err)
	}
	if _, err := os.Stat(filepath.Join(f.root, "billing", "invoices", "half.txt")); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("an incomplete body was stored: %v", err)
	}
	if _, err := f.put(t, &storespb.PutHeader{Alias: "invoices", Target: &storespb.PutHeader_Field{Field: invoiceField}}, []byte("01234567890"), true); reason(err) != storagegrpc.ReasonTooLarge {
		t.Errorf("a body over max_size_bytes = %v", err)
	}
}

func TestObjectRefusals(t *testing.T) {
	f := newFixture(t)
	cases := map[string]struct {
		hdr    *storespb.PutHeader
		reason string
	}{
		"a reader alias":          {&storespb.PutHeader{Alias: "avatars", Target: &storespb.PutHeader_Name{Name: "x"}}, storagegrpc.ReasonReadOnly},
		"a reader alias's field":  {&storespb.PutHeader{Alias: "avatars", Target: &storespb.PutHeader_Field{Field: "app.billing.Avatar.image"}}, storagegrpc.ReasonReadOnly},
		"an unknown alias":        {&storespb.PutHeader{Alias: "nope", Target: &storespb.PutHeader_Name{Name: "x"}}, storagegrpc.ReasonUnknownAlias},
		"a system alias":          {&storespb.PutHeader{Alias: "w17-dpop-replay", Target: &storespb.PutHeader_Name{Name: "x"}}, storagegrpc.ReasonUnknownAlias},
		"a field of another one":  {&storespb.PutHeader{Alias: "invoices", Target: &storespb.PutHeader_Field{Field: "app.billing.Avatar.image"}}, storagegrpc.ReasonUnknownField},
		"an unknown field":        {&storespb.PutHeader{Alias: "invoices", Target: &storespb.PutHeader_Field{Field: "x.Y.z"}}, storagegrpc.ReasonUnknownField},
		"a name escaping":         {&storespb.PutHeader{Alias: "invoices", Target: &storespb.PutHeader_Name{Name: "../../avatars/x"}}, storagegrpc.ReasonOutside},
		"a name with a backslash": {&storespb.PutHeader{Alias: "invoices", Target: &storespb.PutHeader_Name{Name: `a\..\..\x`}}, storagegrpc.ReasonOutside},
		"a name with a CR LF":     {&storespb.PutHeader{Alias: "invoices", Target: &storespb.PutHeader_Name{Name: "x\r\nInjected"}}, storagegrpc.ReasonOutside},
		"a KV alias":              {&storespb.PutHeader{Alias: "rates", Target: &storespb.PutHeader_Name{Name: "x"}}, storagegrpc.ReasonWrongKind},
		"no target":               {&storespb.PutHeader{Alias: "invoices"}, storagegrpc.ReasonBadRequest},
	}
	for name, c := range cases {
		if _, err := f.put(t, c.hdr, []byte("x"), true); reason(err) != c.reason {
			t.Errorf("%s: %v; want %s", name, err, c.reason)
		}
	}
	if _, err := f.read(t, "invoices", "avatars/x"); reason(err) != storagegrpc.ReasonOutside {
		t.Errorf("a handle of another alias = %v", err)
	}
	if _, err := f.read(t, "invoices", "billing/invoices/a\\b"); reason(err) != storagegrpc.ReasonOutside {
		t.Errorf("a handle with a backslash = %v", err)
	}
	if _, err := f.c.Delete(ctx(t), &storespb.DeleteRequest{Alias: "avatars", Handle: "avatars/x"}); reason(err) != storagegrpc.ReasonReadOnly {
		t.Errorf("Delete on a reader alias = %v", err)
	}
	// A reader alias reads.
	if err := os.MkdirAll(filepath.Join(f.root, "avatars"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(f.root, "avatars", "a.png"), []byte("png"), 0o600); err != nil {
		t.Fatal(err)
	}
	if got, err := f.read(t, "avatars", "avatars/a.png"); err != nil || string(got) != "png" {
		t.Errorf("reader Open = %q, %v", got, err)
	}
}

func TestKV(t *testing.T) {
	f := newFixture(t)
	c := ctx(t)
	if _, err := f.c.KvSet(c, &storespb.KvSetRequest{Alias: "rates", Key: "eur", Value: []byte("1")}); err != nil {
		t.Fatal(err)
	}
	if ttl := f.mr.TTL("billing:rates:eur"); ttl != 15*time.Minute {
		t.Errorf("default ttl = %s", ttl)
	}
	if _, err := f.c.KvSet(c, &storespb.KvSetRequest{Alias: "rates", Key: "usd", Value: []byte("2"), Ttl: durationpb.New(time.Minute)}); err != nil {
		t.Fatal(err)
	}
	if ttl := f.mr.TTL("billing:rates:usd"); ttl != time.Minute {
		t.Errorf("explicit ttl = %s", ttl)
	}
	got, err := f.c.KvGet(c, &storespb.KvGetRequest{Alias: "rates", Key: "eur"})
	if err != nil || !got.GetFound() || string(got.GetValue()) != "1" {
		t.Fatalf("KvGet = %v, %v", got, err)
	}
	if got, _ := f.c.KvGet(c, &storespb.KvGetRequest{Alias: "rates", Key: "none"}); got.GetFound() {
		t.Error("a missing key was found")
	}
	if _, err := f.c.KvSet(c, &storespb.KvSetRequest{Alias: "flags", Key: "x", Value: []byte("1")}); reason(err) != storagegrpc.ReasonTTLRequired {
		t.Errorf("no ttl on an alias without default = %v", err)
	}
	if _, err := f.c.KvSet(c, &storespb.KvSetRequest{Alias: "flags", Key: "x", Value: []byte("1"), NoExpiry: true}); err != nil {
		t.Fatal(err)
	}
	if f.mr.TTL("billing:flags:x") != 0 {
		t.Error("no_expiry left a ttl")
	}
	if _, err := f.c.KvSet(c, &storespb.KvSetRequest{Alias: "flags", Key: "x", NoExpiry: true, Ttl: durationpb.New(time.Second)}); reason(err) != storagegrpc.ReasonBadRequest {
		t.Errorf("ttl with no_expiry = %v", err)
	}
	if _, err := f.c.KvSet(c, &storespb.KvSetRequest{Alias: "flags", Key: "x", Ttl: durationpb.New(-time.Second)}); reason(err) != storagegrpc.ReasonBadRequest {
		t.Errorf("a negative ttl = %v", err)
	}
	if _, err := f.c.KvDelete(c, &storespb.KvDeleteRequest{Alias: "flags", Key: "x"}); err != nil || f.mr.Exists("billing:flags:x") {
		t.Errorf("KvDelete: %v", err)
	}
	if _, err := f.c.KvSet(c, &storespb.KvSetRequest{Alias: "seen", Key: "x", NoExpiry: true}); reason(err) != storagegrpc.ReasonReadOnly {
		t.Errorf("KvSet on a reader alias = %v", err)
	}
	if _, err := f.c.KvGet(c, &storespb.KvGetRequest{Alias: "invoices", Key: "x"}); reason(err) != storagegrpc.ReasonWrongKind {
		t.Errorf("KvGet on an object alias = %v", err)
	}
	if _, err := f.c.KvGet(c, &storespb.KvGetRequest{Alias: "w17-dpop-replay", Key: "x"}); reason(err) != storagegrpc.ReasonUnknownAlias {
		t.Errorf("KvGet on a system alias = %v", err)
	}
	if _, err := f.c.KvGet(c, &storespb.KvGetRequest{Alias: "rates", Key: ""}); reason(err) != storagegrpc.ReasonBadRequest {
		t.Errorf("an empty key = %v", err)
	}
}

// A driver's own error (here the Redis address it could not reach) goes to
// the error sink; the caller gets STORE_ERROR naming the alias only.
func TestStoreErrorsDoNotLeakTheDriverText(t *testing.T) {
	f := newFixture(t)
	addr := f.mr.Addr()
	f.mr.Close()
	_, err := f.c.KvGet(ctx(t), &storespb.KvGetRequest{Alias: "rates", Key: "eur"})
	if reason(err) != storagegrpc.ReasonStoreError || status.Code(err) != codes.Internal {
		t.Fatalf("a failing store = %v", err)
	}
	if strings.Contains(err.Error(), addr) || strings.Contains(err.Error(), "dial") {
		t.Errorf("the status carries the driver's text: %v", err)
	}
}

// A resolve failure that is not an escape is not OUTSIDE_ALIAS: a handle
// below a stored object names nothing (NOT_FOUND), an unreadable directory
// is the store failing (STORE_ERROR, INTERNAL, its text to the sink).
func TestResolveErrorsAreNotOutside(t *testing.T) {
	f := newFixture(t)
	if err := os.MkdirAll(filepath.Join(f.root, "avatars", "locked", "in"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(f.root, "avatars", "a.png"), []byte("png"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := f.read(t, "avatars", "avatars/a.png/x"); reason(err) != storagegrpc.ReasonNotFound || status.Code(err) != codes.NotFound {
		t.Errorf("Open below an object = %v; want NOT_FOUND", err)
	}
	if _, err := f.c.Stat(ctx(t), &storespb.StatRequest{Alias: "avatars", Handle: "avatars/a.png/x"}); reason(err) != storagegrpc.ReasonNotFound {
		t.Errorf("Stat below an object = %v; want NOT_FOUND", err)
	}
	if os.Geteuid() == 0 {
		t.Log("running as root: a mode-000 directory is readable, the EACCES case is skipped")
		return
	}
	locked := filepath.Join(f.root, "avatars", "locked")
	if err := os.Chmod(locked, 0); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(locked, 0o755) })
	if _, err := f.read(t, "avatars", "avatars/locked/in/x"); reason(err) != storagegrpc.ReasonStoreError || status.Code(err) != codes.Internal {
		t.Errorf("Open below an unreadable directory = %v; want STORE_ERROR", err)
	}
}

// A Put by name is capped too (WithMaxPutBytes, DefaultMaxPutBytes when
// unset): a body past the cap is TOO_LARGE, nothing is stored and no
// staging file is left behind.
func TestPutByNameIsCapped(t *testing.T) {
	f := newFixture(t, storagegrpc.WithMaxPutBytes(4))
	hdr := &storespb.PutHeader{Alias: "invoices", Target: &storespb.PutHeader_Name{Name: "big.bin"}}
	_, err := f.put(t, hdr, []byte("12345"), true)
	if reason(err) != storagegrpc.ReasonTooLarge || status.Code(err) != codes.InvalidArgument {
		t.Fatalf("a name Put past the cap = %v; want TOO_LARGE", err)
	}
	st, _ := status.FromError(err)
	for _, d := range st.Details() {
		if info, ok := d.(*errdetails.ErrorInfo); ok && info.Metadata["limit_bytes"] != "4" {
			t.Errorf("limit_bytes = %q; want 4", info.Metadata["limit_bytes"])
		}
	}
	var left []string
	_ = filepath.WalkDir(f.root, func(p string, d os.DirEntry, err error) error {
		if err == nil && !d.IsDir() {
			left = append(left, p)
		}
		return nil
	})
	if len(left) != 0 {
		t.Errorf("a refused Put left files: %v", left)
	}
	if h, err := f.put(t, hdr, []byte("1234"), true); err != nil || h != "billing/invoices/big.bin" {
		t.Errorf("a name Put at the cap = %q, %v", h, err)
	}
}
