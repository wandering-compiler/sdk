package dpop

import (
	"context"
	"crypto/sha256"
	"errors"
	"sync"
	"time"
)

// JTIRecord is what a [JTIStore] keeps per accepted proof.
type JTIRecord struct {
	// Thumbprint is the key that signed the proof, for per-key limits.
	Thumbprint string
	// ProofSum is the SHA-256 of the whole proof. A presentation with the
	// same jti and the same sum is the same proof presented again. A store
	// that persists it as text writes it as lowercase hex at its own
	// boundary.
	ProofSum [sha256.Size]byte
	// FirstSeen is when the proof was first accepted.
	FirstSeen time.Time
}

// JTIKey is the key a [JTIStore] records a proof under: the thumbprint of the
// key that signed it and its jti. A jti is unique per key, not globally, so
// both are the key.
type JTIKey struct {
	Thumb, JTI string
}

// AppendBytes appends the key's canonical bytes to b: Thumb, one NUL byte,
// JTI. It is the string form the keys had before they were typed, so a store
// that hashes or persists a key keeps the names it already stored. The
// verifier's Thumb is a fixed-length thumbprint, so the form is
// unambiguous for its keys.
func (k JTIKey) AppendBytes(b []byte) []byte {
	b = append(b, k.Thumb...)
	b = append(b, 0)
	return append(b, k.JTI...)
}

// Sum is the SHA-256 of the key's canonical bytes ([JTIKey.AppendBytes]),
// hashed from a stack buffer when the key fits it: a store that names an
// entry after the hash of its key, as the stores of package dpopstore do.
func (k JTIKey) Sum() [sha256.Size]byte {
	var buf [jtiKeyStack]byte
	return sha256.Sum256(k.AppendBytes(buf[:0]))
}

// jtiKeyStack fits the verifier's keys: a 43-byte thumbprint, the NUL and a
// jti of at most MaxJTIBytes. A longer key (a caller's own) grows onto the
// heap.
const jtiKeyStack = thumbprintLen + 1 + MaxJTIBytes

// JTIStore remembers the jti of every accepted proof for as long as the proof
// could still be accepted. The verifier calls it only for a proof that passed
// every other check.
//
// Record must be atomic: if key is absent (or its entry has expired at
// rec.FirstSeen), it stores rec for ttl and returns (rec, true); otherwise it
// returns the stored record and false. The verifier decides what a repeat
// means.
//
// The strings of key and rec may share memory with the request they came
// from: a store that keeps them beyond the call keeps a copy, or (as every
// store here does) a hash of the key ([JTIKey.Sum]) instead.
//
// The in-memory [MemoryJTIStore] is per process and therefore correct only
// with a single replica. With several replicas a proof accepted by one could
// be replayed against another; they need a shared implementation (Redis, a
// database) behind this interface.
type JTIStore interface {
	Record(ctx context.Context, key JTIKey, rec JTIRecord, ttl time.Duration) (JTIRecord, bool, error)
}

// ErrJTIStoreFull is returned by [MemoryJTIStore.Record] when the store, or
// the share of it one key may hold, is at its limit and no entry has
// expired. The verifier fails closed: the request is refused, never accepted
// unrecorded — unless the caller opted into [MintFullAcceptUnrecorded] and
// the proof is unbound.
var ErrJTIStoreFull = errors.New("dpop: jti store full")

// Default limits of a [MemoryJTIStore].
const (
	// DefaultMaxJTIs bounds the entries of the whole store.
	DefaultMaxJTIs = 200_000
	// DefaultMaxJTIsPerKey bounds the entries one key thumbprint may hold,
	// so a single bound key cannot take the store from everyone else. An
	// entry holds its place for the jti ttl the verifier passes (the nonce
	// lifetime, two buckets), so one key may present this many proofs per
	// lifetime: ~41 a second with a 2-minute bucket (10 000 / 240 s), ~16.7
	// with the 5-minute [DefaultNonceBucket].
	DefaultMaxJTIsPerKey = 10_000
)

type jtiEntry struct {
	rec     JTIRecord
	expires time.Time
}

// expiry is one heap item: entries leave the store in expiry order, so
// freeing room never scans the store. K is the entry's key: the hash of the
// jti key in a [MemoryJTIStore], the proof's hash in the verifier's reuse
// cache.
type expiry[K comparable] struct {
	key     K
	expires time.Time
}

// expiryHeap is a min-heap by expires over its slice, typed: container/heap
// boxes every pushed and popped item into an interface, an allocation each.
// push and pop move the items exactly as heap.Push and heap.Pop do (the
// same sift-up and sift-down), so the order, ties included, is theirs.
type expiryHeap[K comparable] []expiry[K]

// push adds x (heap.Push).
func (h *expiryHeap[K]) push(x expiry[K]) {
	*h = append(*h, x)
	s := *h
	j := len(s) - 1
	for {
		i := (j - 1) / 2 // parent
		if i == j || !s[j].expires.Before(s[i].expires) {
			break
		}
		s[i], s[j] = s[j], s[i]
		j = i
	}
}

// pop removes and returns the earliest item (heap.Pop); h must not be
// empty.
func (h *expiryHeap[K]) pop() expiry[K] {
	s := *h
	n := len(s) - 1
	s[0], s[n] = s[n], s[0]
	i := 0
	for {
		j1 := 2*i + 1
		if j1 >= n || j1 < 0 { // j1 < 0 after int overflow
			break
		}
		j := j1 // left child
		if j2 := j1 + 1; j2 < n && s[j2].expires.Before(s[j1].expires) {
			j = j2 // right child
		}
		if !s[j].expires.Before(s[i].expires) {
			break
		}
		s[i], s[j] = s[j], s[i]
		i = j
	}
	x := s[n]
	var zero expiry[K]
	s[n] = zero // the key no longer referenced from the spare capacity
	*h = s[:n]
	return x
}

// MemoryJTIStore is an in-process [JTIStore]: for tests, and for nothing
// that serves traffic. It is correct for a single process only — a proof it
// accepted is unknown to every other replica, which would accept it again —
// and a deployment cannot promise it stays one replica. A gateway generated
// by codegen 0.3 never uses it: its replay stores are on Redis
// (dpopstore.CompactRedisJTIStore) and it refuses to start without one. It remains
// the [Config] default and the store of the single-replica dev stacks of
// code generated before 0.3, which this package does not change.
//
// Expired entries are dropped in expiry order (a min-heap), at a cost of
// O(log n) each, as later Records pass their expiry time.
type MemoryJTIStore struct {
	mu sync.Mutex
	// m is keyed by the jti key's hash ([JTIKey.Sum]): fixed-size, and it
	// keeps none of the request's memory alive.
	m      map[[sha256.Size]byte]jtiEntry
	byKey  map[string]int // thumbprint → live entries
	exp    expiryHeap[[sha256.Size]byte]
	max    int
	maxKey int
}

// MemoryJTIOption configures [NewMemoryJTIStore].
type MemoryJTIOption func(*MemoryJTIStore)

// WithMaxJTIsPerKey bounds the entries one key thumbprint may hold; n <= 0
// keeps [DefaultMaxJTIsPerKey].
func WithMaxJTIsPerKey(n int) MemoryJTIOption {
	return func(s *MemoryJTIStore) {
		if n > 0 {
			s.maxKey = n
		}
	}
}

// NewMemoryJTIStore returns an empty store holding at most maxEntries jtis;
// maxEntries <= 0 means [DefaultMaxJTIs].
func NewMemoryJTIStore(maxEntries int, opts ...MemoryJTIOption) *MemoryJTIStore {
	if maxEntries <= 0 {
		maxEntries = DefaultMaxJTIs
	}
	s := &MemoryJTIStore{
		m:      make(map[[sha256.Size]byte]jtiEntry),
		byKey:  make(map[string]int),
		max:    maxEntries,
		maxKey: DefaultMaxJTIsPerKey,
	}
	for _, o := range opts {
		o(s)
	}
	return s
}

// Record implements [JTIStore]. The time it judges expiry by is
// rec.FirstSeen, the verifier's clock.
func (s *MemoryJTIStore) Record(_ context.Context, jk JTIKey, rec JTIRecord, ttl time.Duration) (JTIRecord, bool, error) {
	key := jk.Sum()
	now := rec.FirstSeen
	s.mu.Lock()
	defer s.mu.Unlock()
	s.expire(now)
	if e, ok := s.m[key]; ok {
		return e.rec, false, nil
	}
	if len(s.m) >= s.max || s.byKey[rec.Thumbprint] >= s.maxKey {
		return JTIRecord{}, false, ErrJTIStoreFull
	}
	e := jtiEntry{rec: rec, expires: now.Add(ttl)}
	s.m[key] = e
	s.byKey[rec.Thumbprint]++
	s.exp.push(expiry[[sha256.Size]byte]{key: key, expires: e.expires})
	return rec, true, nil
}

// expire drops every entry whose expiry is not after now.
func (s *MemoryJTIStore) expire(now time.Time) {
	for len(s.exp) > 0 && !now.Before(s.exp[0].expires) {
		x := s.exp.pop()
		e, ok := s.m[x.key]
		if !ok || !e.expires.Equal(x.expires) {
			continue
		}
		delete(s.m, x.key)
		tp := e.rec.Thumbprint
		if s.byKey[tp]--; s.byKey[tp] <= 0 {
			delete(s.byKey, tp)
		}
	}
}

// Len reports the number of stored entries, expired ones included until the
// next Record passes their expiry.
func (s *MemoryJTIStore) Len() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.m)
}
