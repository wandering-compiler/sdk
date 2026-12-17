package eventbus

import (
	"strings"
	"sync"
	"sync/atomic"

	"github.com/wandering-compiler/sdk/go/internal/callmeta"
	"github.com/wandering-compiler/sdk/go/lib/principal"
)

// The envelope filter's verdict per metadata key ([MetadataEntry]),
// computed once per key instead of once per entry of every event: the
// verdict is a function of the key alone — [ReservedMetadataKey] and
// [principal.IsGatewayOwnedKey] read nothing else, and both are fixed for
// the life of the process — so a key's cached verdict is the verdict.
//
// The system values' keys (callmeta's) are decided at init; any other key
// (a scope, a label, a custom or relayed key) on its first sight, and kept
// while the table holds fewer than maxVerdicts keys. Past that a key is
// decided every time, as before: keys can come from a client, and the
// table must not grow with what a client sends. Deny by default is
// unchanged — a key the table does not hold is computed by the very
// predicates, never assumed carried.

// entryVerdict is what the envelope filter does with a key's values.
type entryVerdict uint8

const (
	// verdictDrop: never carried (a transport-internal key, a credential).
	verdictDrop entryVerdict = iota + 1
	// verdictFirst: a gateway-owned key, its first value.
	verdictFirst
	// verdictLast: any other key, its last non-blank value.
	verdictLast
	// verdictFirstTrimmed: a gateway-owned key its reader trims
	// (x-w17-host, x-w17-audience): its first value trimmed, none when
	// blank — the event keeps what principal.Host / principal.Audience
	// read (report 01a280aa-0c94, item 6).
	verdictFirstTrimmed
)

// maxVerdicts bounds the table.
const maxVerdicts = 1024

// verdicts is the table: replaced whole on an addition (copy on write), so
// a lookup is one map read with no lock and no allocation.
var (
	verdicts   atomic.Pointer[map[string]entryVerdict]
	verdictsMu sync.Mutex
)

func init() {
	m := map[string]entryVerdict{}
	for _, k := range callmeta.WireNames() {
		m[k] = computeVerdict(k)
	}
	verdicts.Store(&m)
}

// computeVerdict is the filter's rule for one key, uncached.
func computeVerdict(k string) entryVerdict {
	switch {
	case ReservedMetadataKey(k):
		return verdictDrop
	case k == principal.HostKey || k == principal.AudienceKey:
		return verdictFirstTrimmed
	case principal.IsGatewayOwnedKey(k):
		return verdictFirst
	}
	return verdictLast
}

// metadataVerdict is k's verdict: from the table, else computed (and kept
// while the table has room).
func metadataVerdict(k string) entryVerdict {
	if v, ok := (*verdicts.Load())[k]; ok {
		return v
	}
	v := computeVerdict(k)
	verdictsMu.Lock()
	defer verdictsMu.Unlock()
	cur := *verdicts.Load()
	if _, ok := cur[k]; ok || len(cur) >= maxVerdicts {
		return v
	}
	next := make(map[string]entryVerdict, len(cur)+1)
	for key, val := range cur {
		next[key] = val
	}
	// A key of its own: k may be a view into a request's buffer.
	next[strings.Clone(k)] = v
	verdicts.Store(&next)
	return v
}
