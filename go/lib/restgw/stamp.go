package restgw

import (
	"context"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/wandering-compiler/sdk/go/internal/callmeta"
	"github.com/wandering-compiler/sdk/go/lib/principal"
	"github.com/wandering-compiler/sdk/go/lib/reqmd"
	"github.com/wandering-compiler/sdk/go/lib/reqmeta"
)

// appendOutgoing is ctx with pairs (key, value, …) appended to its
// outgoing metadata, as metadata.AppendToOutgoingContext appended them:
// the gateway's own writers (a declared propagation, a rename, a default),
// for a request that does not keep its metadata in its state (lib/reqmd).
// The keys are the gateway's declarations, checked against the reserved
// namespaces when the gateway was built; values are the request's.
func appendOutgoing(ctx context.Context, pairs ...string) context.Context {
	// One backing array for the values of keys the outgoing side does not
	// hold yet, each list capped at its one value; the builder on the stack.
	b := callmeta.Outgoing(ctx).EditValue()
	vals := make([]string, len(pairs)/2)
	for i := 0; i+1 < len(pairs); i += 2 {
		k := strings.ToLower(pairs[i])
		if cur := b.Lookup(k); len(cur) > 0 {
			b.AppendWire(k, pairs[i+1])
			continue
		}
		j := i / 2
		vals[j] = pairs[i+1]
		b.SetWireOwned(k, vals[j:j+1:j+1])
	}
	return callmeta.WithOutgoing(ctx, b.Meta())
}

// MDStamp sets the gateway's own keys on the outgoing metadata of one
// backend call, carving every single-value slice out of one backing array
// sized for the call instead of making one slice per key as
// metadata.MD.Set does (a lib/reqmd builder). The metadata is the same:
// each key's values, in the same order, as Set (and AppendToOutgoingContext,
// for the scopes and labels) left them.
//
// Every carved slice is capped at its one element, so an append to it
// copies and never writes into its neighbour's. Keys are written as given:
// the gateway's constants are lower-case; scope and label names are
// lower-cased once, when their key is first made.
type MDStamp struct {
	reqmd.Builder
}

// NewOutgoingStamp is the stamp of one backend call made with ctx, built
// once: the request's metadata (its state's pairs, the context's outgoing
// metadata, the call-scoped keys — lib/reqmd.NewBuilder) with room for n
// values of the call's own, in one map and one backing array sized
// exactly. [MDStamp.Attach] puts it on the call's context.
func NewOutgoingStamp(ctx context.Context, n int) MDStamp {
	return MDStamp{reqmd.NewBuilder(ctx, n)}
}

// User sets x-w17-user to p's encoding, as [StampUserMetadata] does, and
// the call's principal to p itself (already parsed: nothing is decoded or
// copied); the zero principal leaves the metadata as it is.
func (s *MDStamp) User(p reqmeta.Principal) {
	if !p.OK() {
		return
	}
	s.SetPrincipal(userMetadataValue(p), p)
}

// Entry sets x-w17-entry (principal.EntryKey) to the entry of a call to the
// public method this route serves, by its gRPC full method
// ("/pkg.Service/Method"): the security contract's entry restriction reads
// it in every tier the call reaches. A client's copy never gets here — the
// edge strips every x-w17-* key — so the value is the route's own.
func (s *MDStamp) Entry(fullMethod string) {
	s.Set(principal.EntryKey, principal.EntryOfMethod(fullMethod))
}

// Device sets x-w17-device to id, or removes it for "", as
// principal.SetDeviceID does.
func (s *MDStamp) Device(id string) {
	if id == "" {
		s.Delete(principal.DeviceMetadataKey)
		return
	}
	s.Set(principal.DeviceMetadataKey, id)
}

// Bind appends v under key for a declared metadata binding (a REST
// endpoint's metadata_bindings): a client's value, routed into the key the
// declaration names. A key no client value may take is never written,
// whatever the declaration says: the gateway's own ([principal.
// IsEdgeReservedKey]), a credential ([principal.IsCredentialHeader]) or
// the transport's ([reqmeta.Transport]). The generator refuses such a
// declaration (security report 01a280aa-0c17); this is the runtime half,
// for generated code that did not come from it.
func (s *MDStamp) Bind(key, v string) {
	if principal.IsEdgeReservedKey(key) || principal.IsCredentialHeader(key) || reqmeta.Transport(key) {
		return
	}
	s.Append(key, v)
}

// Scopes appends each non-empty value of scopes under its [ScopeKey]. An
// empty value names no scope — every reader reads it as absent and the
// storage guard refuses it as missing — so it is not sent (report
// 01a280aa-0c94, item 3; labels have always skipped one).
func (s *MDStamp) Scopes(scopes map[string]string) {
	for name, v := range scopes {
		if v == "" {
			continue
		}
		s.Append(scopeMDKeys.get(name), v)
	}
}

// Labels appends each non-empty value of labels under its
// principal.LabelKey (an empty value names no organization, A-19).
func (s *MDStamp) Labels(labels map[string]string) {
	for name, v := range labels {
		if v == "" {
			continue
		}
		s.Append(labelMDKeys.get(name), v)
	}
}

// keyCache keeps the metadata key of each name made once: the names are
// the fixed set a project declares (its scopes, its labels), so the map
// stops growing after the first requests. Reads take no lock: the map is
// replaced, never written, and a name past keyCacheMax is made on every
// call instead of cached.
type keyCache struct {
	m    atomic.Pointer[map[string]string]
	mu   sync.Mutex
	make func(string) string
}

const keyCacheMax = 256

func (c *keyCache) get(name string) string {
	if m := c.m.Load(); m != nil {
		if k, ok := (*m)[name]; ok {
			return k
		}
	}
	k := c.make(name)
	c.mu.Lock()
	defer c.mu.Unlock()
	old := c.m.Load()
	n := 0
	if old != nil {
		n = len(*old)
	}
	if n >= keyCacheMax {
		return k
	}
	next := make(map[string]string, n+1)
	if old != nil {
		for name, k := range *old {
			next[name] = k
		}
	}
	next[name] = k
	c.m.Store(&next)
	return k
}

var (
	scopeKeys   = keyCache{make: func(name string) string { return scopeKeyPrefix + name }}
	scopeMDKeys = keyCache{make: func(name string) string { return strings.ToLower(scopeKeyPrefix + name) }}
	labelMDKeys = keyCache{make: func(name string) string { return strings.ToLower(principal.LabelKeyPrefix + name) }}
)
