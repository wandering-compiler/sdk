package dpop

import (
	"crypto/ecdsa"
	"crypto/ed25519"
	"sync"
	"sync/atomic"
)

// deviceKey is a proof's key as the verifier uses it: the jwk of a proof
// header turned into the key the signature is checked with, and its RFC 7638
// thumbprint. It is built once from a jwk that passed every check of the
// jwk (strictly decoded, no private member, [jwkKey]'s whole validation,
// the point on the curve or the Ed25519 key not low-order) and is
// immutable afterwards: shared by every request that presents the same jwk
// text, read and never written.
type deviceKey struct {
	kind keyKind           // keyP256 or keyEd25519, nothing else
	ec   *ecdsa.PublicKey  // kind keyP256
	ed   ed25519.PublicKey // kind keyEd25519
	// thumb is the RFC 7638 thumbprint of the key: the proof's thumbprint
	// and, for every header that names the key in its member "jwk" only,
	// the header's own thumbprint ([headerThumbprint] agrees with it for
	// every jwk a deviceKey is built from).
	thumb string
}

// newDeviceKey is the deviceKey of a key [jwkKey] built; nil for a key of a
// kind no alg here fits.
func newDeviceKey(k parsedKey) *deviceKey {
	switch k.kind {
	case keyP256:
		return &deviceKey{kind: keyP256, ec: k.ec, thumb: p256Thumbprint(k.ecPoint)}
	case keyEd25519:
		return &deviceKey{kind: keyEd25519, ed: k.ed, thumb: ed25519Thumbprint(k.ed)}
	}
	return nil
}

// Limits of the device key cache.
const (
	// deviceKeyCacheEntries bounds the cache: a fixed number of keys,
	// evicted, never grown.
	deviceKeyCacheEntries = 4096
	// deviceKeyMaxJWK is the longest jwk text the cache keeps. A device's
	// jwk is ~130 bytes (P-256) or ~90 (Ed25519) plus whatever optional
	// members its client adds; a longer one is checked in full on every
	// request, never cached, so the cache's memory stays bounded by
	// entries x this.
	deviceKeyMaxJWK = 512
)

// deviceKeys is the process's cache of device keys: the exact text of a
// proof header's jwk → its deviceKey. Each proof carries its key again, so
// a device's requests present the same text over and over; a hit skips the
// jwk's decode, its validation, the key's construction (the point's parse)
// and the thumbprint. Only keys that passed every check of the jwk, and
// whose proof's signature then verified, are inserted; a lookup by any
// other text — the same key written in another member order, spacing or
// escaping included — misses and is checked in full. Nothing about a
// request is cached: the signature, the claims and every other check run on
// every proof.
var deviceKeys = newKeyCache(deviceKeyCacheEntries)

// keyCache is a bounded map of jwk text to *deviceKey with CLOCK
// (second-chance) eviction, an approximation of least-recently-used: a hit
// marks its entry, and an insert into a full cache evicts the first
// unmarked entry the hand meets, unmarking the marked ones it passes. A new
// entry starts unmarked, so a stream of keys seen once evicts its own kind
// before the keys being used. Lookups take the read lock only.
type keyCache struct {
	mu    sync.RWMutex
	index map[string]int // jwk text → slot
	slots []keySlot      // len == cap, fixed
	n     int            // slots in use
	hand  int
}

type keySlot struct {
	text string
	key  *deviceKey
	used atomic.Bool // hit since the hand last passed
}

func newKeyCache(entries int) *keyCache {
	return &keyCache{index: make(map[string]int, entries), slots: make([]keySlot, entries)}
}

// get is the key cached for exactly the jwk text, nil when none is. The
// lookup does not copy text.
func (c *keyCache) get(text []byte) *deviceKey {
	c.mu.RLock()
	defer c.mu.RUnlock()
	i, ok := c.index[string(text)]
	if !ok {
		return nil
	}
	s := &c.slots[i]
	if !s.used.Load() {
		s.used.Store(true)
	}
	return s.key
}

// put caches k for the jwk text it was built from, copying text. A text
// already cached keeps its entry (built from the same text, it is the same
// key); a text longer than deviceKeyMaxJWK is not cached.
func (c *keyCache) put(text []byte, k *deviceKey) {
	if k == nil || len(text) > deviceKeyMaxJWK || len(c.slots) == 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.index[string(text)]; ok {
		return
	}
	i := c.n
	if c.n < len(c.slots) {
		c.n++
	} else {
		// Every pass over a marked slot unmarks it, and no reader marks one
		// while the write lock is held: this ends within one round.
		for c.slots[c.hand].used.Load() {
			c.slots[c.hand].used.Store(false)
			c.hand = (c.hand + 1) % len(c.slots)
		}
		i = c.hand
		c.hand = (c.hand + 1) % len(c.slots)
		delete(c.index, c.slots[i].text)
	}
	s := &c.slots[i]
	s.text, s.key = string(text), k
	s.used.Store(false)
	c.index[s.text] = i
}

// len is the number of cached keys.
func (c *keyCache) len() int {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return len(c.index)
}
