package redis

import (
	"context"
	"encoding/gob"
	"errors"
	"fmt"
	"io"

	"github.com/redis/rueidis"

	"github.com/wandering-compiler/sdk/go/tooling/migrate"
)

// Snapshotter is the Redis dump/restore driver for the dev DB
// lifecycle. It uses Redis's own per-key serialization (`DUMP` /
// `RESTORE`) over the native rueidis client — no `redis-cli` dep —
// which round-trips every value type (string, hash, list, set, zset,
// stream, …) byte-for-byte along with its TTL. The dump is a gob
// stream of one record per key; Restore replays each via
// `RESTORE … REPLACE` so it overwrites whatever the target holds.
//
// Scope = the single logical DB the DSN selects (the client is pinned
// to it; a `cluster=true` DSN is refused). Cluster-wide / multi-DB snapshots are out of scope
// (dev runs a single-node Redis per the example stacks).
type Snapshotter struct {
	app *Applier
}

var _ migrate.Snapshotter = (*Snapshotter)(nil)

// snapRecord is one key's serialized form. TTLMillis is 0 for a key
// with no expiry (the value `RESTORE` reads as "persist").
type snapRecord struct {
	Key       string
	TTLMillis int64
	Payload   []byte
}

// NewSnapshotter reuses the Applier's DSN parsing + lazy client
// construction, so the snapshot path shares exactly the connection
// semantics of the apply path.
func NewSnapshotter(dsn string) (*Snapshotter, error) {
	app, err := New(context.Background(), dsn)
	if err != nil {
		return nil, err
	}
	return &Snapshotter{app: app}, nil
}

// Dump SCANs the whole keyspace and writes a gob record per key
// (`DUMP` payload + remaining TTL). SCAN is used rather than KEYS so
// a large dev keyspace doesn't block the server.
func (s *Snapshotter) Dump(ctx context.Context, w io.Writer) error {
	client := s.app.client
	enc := gob.NewEncoder(w)
	var cursor uint64
	for {
		page, err := client.Do(ctx, client.B().Scan().Cursor(cursor).Match("*").Count(512).Build()).AsScanEntry()
		if err != nil {
			return fmt.Errorf("redis Dump: SCAN: %w", err)
		}
		for _, key := range page.Elements {
			payload, err := client.Do(ctx, client.B().Dump().Key(key).Build()).AsBytes()
			if err != nil {
				// Key vanished between SCAN and DUMP (TTL expiry); skip.
				if rueidis.IsRedisNil(err) {
					continue
				}
				return fmt.Errorf("redis Dump: DUMP %q: %w", key, err)
			}
			ttlMs, err := client.Do(ctx, client.B().Pttl().Key(key).Build()).AsInt64()
			if err != nil {
				return fmt.Errorf("redis Dump: PTTL %q: %w", key, err)
			}
			rec := snapRecord{Key: key, Payload: payload}
			// PTTL: -1 = no expiry, -2 = no key (raced). Map both to 0
			// (RESTORE's "persist" / skip).
			if ttlMs > 0 {
				rec.TTLMillis = ttlMs
			}
			if err := enc.Encode(rec); err != nil {
				return fmt.Errorf("redis Dump: encode %q: %w", key, err)
			}
		}
		if page.Cursor == 0 {
			break
		}
		cursor = page.Cursor
	}
	return nil
}

// Restore reads the gob stream and RESTOREs each key with REPLACE, so
// it overwrites an existing key of the same name. It does NOT flush
// keys absent from the snapshot — the reconcile restores into a freshly
// wiped/built store, so the live keyspace is empty at restore time.
func (s *Snapshotter) Restore(ctx context.Context, r io.Reader) error {
	client := s.app.client
	dec := gob.NewDecoder(r)
	for {
		var rec snapRecord
		if err := dec.Decode(&rec); err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return fmt.Errorf("redis Restore: decode: %w", err)
		}
		// RESTORE takes the TTL in milliseconds; 0 means no expiry.
		cmd := client.B().Restore().Key(rec.Key).Ttl(restoreTTL(rec.TTLMillis)).
			SerializedValue(rueidis.BinaryString(rec.Payload)).Replace().Build()
		if err := client.Do(ctx, cmd).Error(); err != nil {
			return fmt.Errorf("redis Restore: RESTORE %q: %w", rec.Key, err)
		}
	}
	return nil
}

// restoreTTL is the stored milliseconds as RESTORE's TTL argument:
// 0 (no expiry) for anything not positive.
func restoreTTL(millis int64) int64 {
	if millis <= 0 {
		return 0
	}
	return millis
}
