package loadstat

import (
	"context"
	"fmt"
	"net/url"
	"sort"
	"strings"
	"sync"
	"time"
)

// Opener opens a store from its DSN, whose samples live ttl.
type Opener func(ctx context.Context, dsn *url.URL, ttl time.Duration) (Store, error)

var schemes = struct {
	sync.RWMutex
	m map[string]Opener
}{m: map[string]Opener{
	"nats": openNATS,
	"tls":  openNATS,
}}

func openNATS(ctx context.Context, dsn *url.URL, ttl time.Duration) (Store, error) {
	return OpenNATS(ctx, dsn.String(), ttl)
}

// RegisterScheme makes Open (and so W17_LOAD_DSN) accept a DSN of scheme.
// The cloud stores register theirs (package loadstat/cloud links all three);
// NATS is always there.
func RegisterScheme(scheme string, o Opener) {
	schemes.Lock()
	schemes.m[strings.ToLower(scheme)] = o
	schemes.Unlock()
}

// Open opens the store dsn names: nats:// (or tls://) a JetStream bucket,
// another scheme the store that registered it.
func Open(ctx context.Context, dsn string, ttl time.Duration) (Store, error) {
	if ttl <= 0 {
		ttl = DefaultTTL
	}
	u, err := url.Parse(strings.TrimSpace(dsn))
	if err != nil || u.Scheme == "" {
		return nil, fmt.Errorf("loadstat: %s is not a store DSN (scheme://…)", EnvDSN)
	}
	schemes.RLock()
	o := schemes.m[strings.ToLower(u.Scheme)]
	known := make([]string, 0, len(schemes.m))
	for k := range schemes.m {
		known = append(known, k)
	}
	schemes.RUnlock()
	if o == nil {
		sort.Strings(known)
		return nil, fmt.Errorf("loadstat: %s scheme %q is not linked into this binary (known: %s)", EnvDSN, u.Scheme, strings.Join(known, ", "))
	}
	return o(ctx, u, ttl)
}
