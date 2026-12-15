package storage

import (
	"context"
	"fmt"
	"time"

	"github.com/redis/rueidis"
)

// KVReader reads a KV alias. The caller's key k is the Redis key
// `<path>:<k>`.
type KVReader struct {
	alias, store string
	prefix       string // "<path>:"
	rdb          rueidis.Client
	defaultTTL   time.Duration
}

func (*KVReader) isHandle() {}

// Alias is the alias's key.
func (k *KVReader) Alias() string { return k.alias }

// Store is the store the alias is on.
func (k *KVReader) Store() string { return k.store }

// Key is the Redis key the caller's key is stored under.
func (k *KVReader) Key(key string) string { return k.prefix + key }

func (k *KVReader) checkKey(key string) error {
	if key == "" {
		return fmt.Errorf("storage: alias %s: an empty key", k.alias)
	}
	return nil
}

// Get reads key; found is false when it is not there (or expired).
func (k *KVReader) Get(ctx context.Context, key string) (value []byte, found bool, err error) {
	if err := k.checkKey(key); err != nil {
		return nil, false, err
	}
	b, err := k.rdb.Do(ctx, k.rdb.B().Get().Key(k.prefix+key).Build()).AsBytes()
	if rueidis.IsRedisNil(err) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, fmt.Errorf("storage: alias %s: get: %w", k.alias, err)
	}
	return b, true, nil
}

// KVWriter writes a KV alias: the reader's calls plus Set and Delete.
type KVWriter struct {
	KVReader
}

// Set writes key with an expiry, by the one TTL rule:
//
//   - ttl > 0 is the key's TTL;
//   - ttl == 0 is the alias's default_ttl — and, on an alias without one,
//     [ErrTTLRequired]: the caller states an expiry or [NoExpiry], so no
//     key outlives its purpose by accident;
//   - ttl == [NoExpiry]: the key keeps until it is deleted.
//
// Any other negative ttl is refused.
func (w *KVWriter) Set(ctx context.Context, key string, value []byte, ttl time.Duration) error {
	if err := w.checkKey(key); err != nil {
		return err
	}
	exp, err := w.expiry(ttl)
	if err != nil {
		return err
	}
	var cmd rueidis.Completed
	if exp > 0 {
		cmd = w.rdb.B().Set().Key(w.prefix + key).Value(rueidis.BinaryString(value)).PxMilliseconds(max(exp.Milliseconds(), 1)).Build()
	} else {
		cmd = w.rdb.B().Set().Key(w.prefix + key).Value(rueidis.BinaryString(value)).Build()
	}
	if err := w.rdb.Do(ctx, cmd).Error(); err != nil {
		return fmt.Errorf("storage: alias %s: set: %w", w.alias, err)
	}
	return nil
}

// expiry applies the TTL rule; 0 = no expiry for the Redis call.
func (w *KVWriter) expiry(ttl time.Duration) (time.Duration, error) {
	switch {
	case ttl > 0:
		return ttl, nil
	case ttl == NoExpiry:
		return 0, nil
	case ttl < 0:
		return 0, fmt.Errorf("storage: alias %s: ttl %s: a TTL is positive, 0 (the alias's default) or storage.NoExpiry", w.alias, ttl)
	case w.defaultTTL > 0:
		return w.defaultTTL, nil
	}
	return 0, fmt.Errorf("%w: alias %s has no default_ttl, so a write states its expiry (or storage.NoExpiry)", ErrTTLRequired, w.alias)
}

// Delete removes key; a missing one is not an error.
func (w *KVWriter) Delete(ctx context.Context, key string) error {
	if err := w.checkKey(key); err != nil {
		return err
	}
	if err := w.rdb.Do(ctx, w.rdb.B().Del().Key(w.prefix+key).Build()).Error(); err != nil {
		return fmt.Errorf("storage: alias %s: delete: %w", w.alias, err)
	}
	return nil
}
