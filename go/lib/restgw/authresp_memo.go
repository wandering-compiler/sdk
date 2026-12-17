package restgw

import (
	"encoding/base64"
	"reflect"
	"sync"
	"sync/atomic"

	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"

	"github.com/wandering-compiler/sdk/go/lib/reqmeta"
)

// The auth cache answers the same principal (one marshaled AuthResp, byte
// for byte) to every request of a credential until the entry expires. Each
// handler used to decode it again (protobuf decodes a map field
// reflectively, entry by entry) and base64-encode it again for x-w17-user.
// Both are functions of the bytes alone, so they are kept per distinct
// encoding: a memo keyed by the bytes themselves can never answer one
// principal's value to another. The key is the principal's own immutable
// string ([reqmeta.Principal.Raw]), so a lookup copies nothing.
//
// The memos are bounded (memoMaxEntries, each encoding at most
// memoMaxBytes) and start over when full.
const (
	memoMaxEntries = 4096
	memoMaxBytes   = 4096
)

// bytesMemo maps an encoding to a value made from it.
type bytesMemo[V any] struct {
	mu sync.RWMutex
	m  map[string]V
}

func (b *bytesMemo[V]) get(data string) (V, bool) {
	b.mu.RLock()
	v, ok := b.m[data]
	b.mu.RUnlock()
	return v, ok
}

func (b *bytesMemo[V]) put(data string, v V) {
	if len(data) > memoMaxBytes {
		return
	}
	b.mu.Lock()
	if b.m == nil || len(b.m) >= memoMaxEntries {
		b.m = make(map[string]V)
	}
	b.m[data] = v
	b.mu.Unlock()
}

// userB64 memoizes the x-w17-user value of an encoding.
var userB64 bytesMemo[string]

// userMetadataValue is the x-w17-user value of p: the standard base64 of
// its bytes.
func userMetadataValue(p reqmeta.Principal) string {
	raw := p.Raw()
	if v, ok := userB64.get(raw); ok {
		return v
	}
	v := base64.StdEncoding.EncodeToString([]byte(raw))
	userB64.put(raw, v)
	return v
}

// StampUserMetadata sets x-w17-user on md, as [SetUserMetadata] sets it on
// a context's outgoing metadata: for a handler that builds the call's
// outgoing metadata once and attaches it with one NewOutgoingContext.
// The zero principal leaves md as it is.
func StampUserMetadata(md metadata.MD, p reqmeta.Principal) {
	if !p.OK() {
		return
	}
	md.Set(userMetadataKey, userMetadataValue(p))
}

// authRespDecodes counts the decodes DecodeAuthResp made (the tests' count
// of decodes per request).
var authRespDecodes atomic.Uint64

// authRespMemos holds one memo per AuthResp type (*bytesMemo[T]).
var authRespMemos sync.Map // reflect.Type → any

// DecodeAuthResp decodes the principal's marshaled AuthResp as
// proto.Unmarshal into newT() does, once per distinct encoding: the decoded
// message is shared by every request that presents the same bytes, so it is
// READ-ONLY — read it through its getters, never set a field on it or hand
// it to code that does. The zero principal decodes as empty bytes do (an
// empty message).
func DecodeAuthResp[T proto.Message](p reqmeta.Principal, newT func() T) (T, error) {
	memo := authRespMemo[T]()
	raw := p.Raw()
	if v, ok := memo.get(raw); ok {
		return v, nil
	}
	v := newT()
	authRespDecodes.Add(1)
	if err := proto.Unmarshal([]byte(raw), v); err != nil {
		var zero T
		return zero, err
	}
	memo.put(raw, v)
	return v, nil
}

func authRespMemo[T proto.Message]() *bytesMemo[T] {
	t := reflect.TypeFor[T]()
	if m, ok := authRespMemos.Load(t); ok {
		return m.(*bytesMemo[T])
	}
	m, _ := authRespMemos.LoadOrStore(t, &bytesMemo[T]{})
	return m.(*bytesMemo[T])
}
