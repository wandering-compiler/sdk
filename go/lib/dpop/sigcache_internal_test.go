package dpop

import (
	"strconv"
	"testing"
	"time"
)

// The signature cache makes room by expiry order: a full cache drops what
// expired, keeps what is live, refuses a new entry while it is full of live
// ones, and a full cache of LIVE entries costs no scan per proof — it was
// scanned whole under the verifier's mutex on every verified proof, which
// held a gateway at one core's worth of map iteration (the batched-writes
// gateway load test).
func TestSignatureCache_ExpiryOrder(t *testing.T) {
	v := &Verifier{reuse: 10 * time.Second, cacheMax: 3, cache: map[proofSum]time.Time{}}
	t0 := time.Unix(1_000, 0)
	v.remember(sk("a"), t0)
	v.remember(sk("b"), t0.Add(time.Second))
	v.remember(sk("c"), t0.Add(2*time.Second))
	v.remember(sk("d"), t0.Add(3*time.Second)) // full of live entries: not cached
	if v.cached(sk("d"), t0.Add(3*time.Second)) {
		t.Fatal("a full cache of live entries took another")
	}
	// a has expired: room for e, and a is gone.
	v.remember(sk("e"), t0.Add(10*time.Second))
	if v.cached(sk("a"), t0.Add(10*time.Second)) || !v.cached(sk("e"), t0.Add(10*time.Second)) || !v.cached(sk("b"), t0.Add(10*time.Second)) {
		t.Fatalf("cache after expiry: %v", v.cache)
	}
	// An entry dropped by cached() leaves a stale heap item; it must not
	// evict a later entry under the same hash.
	if v.cached(sk("b"), t0.Add(11*time.Second)) {
		t.Fatal("b outlived its window")
	}
	v.remember(sk("b"), t0.Add(11*time.Second))
	v.remember(sk("x"), t0.Add(12*time.Second))
	if !v.cached(sk("b"), t0.Add(12*time.Second)) {
		t.Fatal("the re-cached b was evicted by its old heap item")
	}
}

func TestSignatureCache_FullOfLiveEntriesIsNotScanned(t *testing.T) {
	const n = 200_000
	v := &Verifier{reuse: time.Hour, cacheMax: n, cache: make(map[proofSum]time.Time, n)}
	now := time.Unix(1_000, 0)
	for i := range n {
		v.remember(sk(strconv.Itoa(i)), now)
	}
	start := time.Now()
	for i := range 2_000 {
		v.remember(sk("more-"+strconv.Itoa(i)), now.Add(time.Second))
	}
	// A scan per call is 2 000 × 200 000 map steps — seconds; the heap
	// makes it microseconds. The bound is two orders of magnitude loose.
	if d := time.Since(start); d > 500*time.Millisecond {
		t.Fatalf("2 000 proofs against a full cache took %v: the cache is scanned per proof", d)
	}
}

// sk is a test cache key: the sum of the proof named name.
func sk(name string) *proofSum {
	p := sumProof(name)
	return &p
}
