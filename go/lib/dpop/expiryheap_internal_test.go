package dpop

import (
	"container/heap"
	"math/rand/v2"
	"slices"
	"testing"
	"time"
)

// refHeap is the container/heap form the typed expiryHeap replaced: the
// reference both this test and the reuse cache's reference
// (prevSigCache) keep.
type refHeap[K comparable] []expiry[K]

func (h refHeap[K]) Len() int           { return len(h) }
func (h refHeap[K]) Less(i, j int) bool { return h[i].expires.Before(h[j].expires) }
func (h refHeap[K]) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *refHeap[K]) Push(x any)        { *h = append(*h, x.(expiry[K])) }
func (h *refHeap[K]) Pop() any {
	old := *h
	x := old[len(old)-1]
	*h = old[:len(old)-1]
	return x
}

// The typed heap moves every item exactly as container/heap does: after
// each of a long random run of pushes and pops (with many equal expiries,
// so ties are exercised) both slices are the same, item for item, and
// every pop returns the same item.
func TestExpiryHeap_SameAsContainerHeap(t *testing.T) {
	base := time.Unix(1_800_000_000, 0)
	for seed := range uint64(20) {
		r := rand.New(rand.NewPCG(seed, seed*7+1))
		var typed expiryHeap[int]
		var ref refHeap[int]
		for op := range 20_000 {
			if len(typed) == 0 || r.IntN(5) < 3 {
				x := expiry[int]{key: op, expires: base.Add(time.Duration(r.IntN(64)) * time.Millisecond)}
				typed.push(x)
				heap.Push(&ref, x)
			} else {
				got, want := typed.pop(), heap.Pop(&ref).(expiry[int])
				if got != want {
					t.Fatalf("seed %d op %d: pop = %+v, container/heap %+v", seed, op, got, want)
				}
			}
			if !slices.Equal(typed, expiryHeap[int](ref)) {
				t.Fatalf("seed %d op %d: the heaps differ", seed, op)
			}
		}
	}
}
