package restgw

import (
	"encoding/base64"
	"reflect"
	"sync"
	"sync/atomic"

	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"

	"github.com/wandering-compiler/sdk/go/internal/callmeta"
)

// The auth cache answers the same marshaled AuthResp, byte for byte, to
// every request of a principal until the entry expires. Each handler used to
// decode it again (protobuf decodes a map field reflectively, entry by
// entry) and base64-encode it again for x-w17-user. Both are functions of
// the bytes alone, so they are kept per distinct encoding: a memo keyed by
// the bytes themselves can never answer one principal's value to another.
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

func (b *bytesMemo[V]) get(data []byte) (V, bool) {
	b.mu.RLock()
	v, ok := b.m[string(data)]
	b.mu.RUnlock()
	return v, ok
}

func (b *bytesMemo[V]) put(data []byte, v V) {
	if len(data) > memoMaxBytes {
		return
	}
	b.mu.Lock()
	if b.m == nil || len(b.m) >= memoMaxEntries {
		b.m = make(map[string]V)
	}
	b.m[string(data)] = v
	b.mu.Unlock()
}

// userB64 memoizes the x-w17-user value of an encoding.
var userB64 bytesMemo[string]

// userPrincipals memoizes the parsed principal of an auth response (the
// typed, immutable value the call's metadata carries), so a request whose
// auth answer was seen before parses nothing.
var userPrincipals bytesMemo[callmeta.Principal]

// userPrincipal is userData's parsed principal, memoized.
func userPrincipal(userData []byte) callmeta.Principal {
	if p, ok := userPrincipals.get(userData); ok {
		return p
	}
	p := callmeta.PrincipalFromBytes(userData)
	userPrincipals.put(userData, p)
	return p
}

// userMetadataValue is the x-w17-user value of userData: its standard
// base64.
func userMetadataValue(userData []byte) string {
	if v, ok := userB64.get(userData); ok {
		return v
	}
	v := base64.StdEncoding.EncodeToString(userData)
	userB64.put(userData, v)
	return v
}

// StampUserMetadata sets x-w17-user on md, as [SetUserMetadata] sets it on
// a context's outgoing metadata: for a handler that builds the call's
// outgoing metadata once and attaches it with one NewOutgoingContext.
// nil / empty userData leaves md as it is.
func StampUserMetadata(md metadata.MD, userData []byte) {
	if len(userData) == 0 {
		return
	}
	md.Set(userMetadataKey, userMetadataValue(userData))
}

// authRespDecodes counts the decodes DecodeAuthResp made (the tests' count
// of decodes per request).
var authRespDecodes atomic.Uint64

// authRespMemos holds one memo per AuthResp type (*bytesMemo[T]).
var authRespMemos sync.Map // reflect.Type → any

// DecodeAuthResp decodes a marshaled AuthResp as proto.Unmarshal into
// newT() does, once per distinct encoding: the decoded message is shared by
// every request that presents the same bytes, so it is READ-ONLY — read it
// through its getters, never set a field on it or hand it to code that does.
func DecodeAuthResp[T proto.Message](userData []byte, newT func() T) (T, error) {
	memo := authRespMemo[T]()
	if v, ok := memo.get(userData); ok {
		return v, nil
	}
	v := newT()
	authRespDecodes.Add(1)
	if err := proto.Unmarshal(userData, v); err != nil {
		var zero T
		return zero, err
	}
	memo.put(userData, v)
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
