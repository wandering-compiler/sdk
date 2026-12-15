package restgw

import (
	"strings"
	"sync"
	"sync/atomic"

	"google.golang.org/grpc/metadata"

	"github.com/wandering-compiler/sdk/go/lib/principal"
)

// MDStamp sets the gateway's own keys on the outgoing metadata of one
// backend call, carving every single-value slice out of one backing array
// sized for the call (NewMDStamp) instead of making one slice per key as
// metadata.MD.Set does. The metadata is the same: each key's values, in the
// same order, as Set (and AppendToOutgoingContext, for the scopes and
// labels) left them.
//
// Every carved slice is capped at its one element, so an append to it
// copies and never writes into its neighbour's. Keys are written as given:
// the gateway's constants are lower-case; scope and label names are
// lower-cased once, when their key is first made.
type MDStamp struct {
	MD   metadata.MD
	vals []string
}

// NewMDStamp is a stamp onto md (made when nil) with room for n values in
// one backing array; more are carved from a further one.
func NewMDStamp(md metadata.MD, n int) MDStamp {
	if md == nil {
		md = metadata.MD{}
	}
	return MDStamp{MD: md, vals: make([]string, 0, max(n, 1))}
}

func (s *MDStamp) one(v string) []string {
	if len(s.vals) == cap(s.vals) {
		s.vals = make([]string, 0, max(cap(s.vals), 4))
	}
	i := len(s.vals)
	s.vals = append(s.vals, v)
	return s.vals[i : i+1 : i+1]
}

// Set makes v key's only value, as md.Set(key, v) does.
func (s *MDStamp) Set(key, v string) {
	if s.MD == nil {
		s.MD = metadata.MD{}
	}
	s.MD[key] = s.one(v)
}

// Delete removes key, as md.Delete does.
func (s *MDStamp) Delete(key string) {
	delete(s.MD, key)
}

// Append adds v after key's values, as AppendToOutgoingContext over the
// metadata does. A key with values gets a new list; the old one is never
// written into.
func (s *MDStamp) Append(key, v string) {
	if s.MD == nil {
		s.MD = metadata.MD{}
	}
	cur := s.MD[key]
	if len(cur) == 0 {
		s.MD[key] = s.one(v)
		return
	}
	s.MD[key] = append(cur[:len(cur):len(cur)], v)
}

// User sets x-w17-user to userData's encoding, as [StampUserMetadata] does;
// nil / empty userData leaves the metadata as it is.
func (s *MDStamp) User(userData []byte) {
	if len(userData) == 0 {
		return
	}
	s.Set(userMetadataKey, userMetadataValue(userData))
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

// Scopes appends each of scopes under its [ScopeKey], as
// metadata.AppendToOutgoingContext(ctx, ScopeKey(name), value) did per
// entry (an empty value included).
func (s *MDStamp) Scopes(scopes map[string]string) {
	for name, v := range scopes {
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
