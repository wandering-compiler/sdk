package restgw_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/encoding/protowire"

	"github.com/wandering-compiler/sdk/go/lib/reqmeta"
	"github.com/wandering-compiler/sdk/go/lib/restgw"
)

// Every concurrent hit of one credential gets the very same principal from
// the cache — no copy — and nothing any of them does with it can change what
// the others read: the readers below take its bytes (a copy) and write into
// them, decode it, stamp it, all at once. Run under -race this also proves
// the shared value is only ever read.
func TestCachedAuthFunc_SharedPrincipalConcurrentReaders(t *testing.T) {
	raw := protowire.AppendString(protowire.AppendTag(nil, 2, protowire.BytesType), "user-1")
	want := string(raw)
	var calls atomic.Int32
	inner := restgw.AuthFunc(func(context.Context, *http.Request) (reqmeta.Principal, error) {
		calls.Add(1)
		return reqmeta.PrincipalFromBytes(raw), nil
	})
	cached := restgw.CachedAuthFunc(inner, time.Hour)
	newReq := func() *http.Request {
		r := httptest.NewRequest(http.MethodGet, "/", nil)
		r.Header.Set("Authorization", "Bearer shared")
		return r
	}
	if _, err := cached(context.Background(), newReq()); err != nil {
		t.Fatal(err)
	}
	const readers = 16
	var wg sync.WaitGroup
	for range readers {
		wg.Go(func() {
			for range 200 {
				p, err := cached(context.Background(), newReq())
				if err != nil {
					t.Error(err)
					return
				}
				b := p.Bytes()
				for i := range b {
					b[i] ^= 0xff // the caller's own copy
				}
				if p.Raw() != want || p.UserID() != "user-1" {
					t.Errorf("principal changed under a reader: %q %q", p.Raw(), p.UserID())
					return
				}
				md := metadata.MD{}
				restgw.StampUserMetadata(md, p)
				if len(md.Get("x-w17-user")) != 1 {
					t.Error("no x-w17-user stamped")
					return
				}
			}
		})
	}
	wg.Wait()
	if n := calls.Load(); n != 1 {
		t.Fatalf("inner auth ran %d times, want 1 (every later call a hit)", n)
	}
}
