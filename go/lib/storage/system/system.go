// Package system is the system access level of lib/storage: a system
// feature (DPoP replay, the SSR page cache, the GeoIP cache) receives its
// alias's store as a raw driver client scoped to the alias, because a
// key-prefixed Get/Set cannot carry what the feature runs (DPoP's Lua
// scripts over sorted sets with hash-tagged keys).
//
// A feature's generated wiring resolves its alias BY FEATURE, never by key:
//
//	sys, err := system.Open(reg, storage.FeatureDPoPReplay)
//	rdb, prefix, err := sys.Redis()   // prefix = "<alias path>:"
//
// Hand-written code must not import this package: codegen's hand-written
// code gate refuses the import. Go's `internal` cannot say it, because the
// generated wiring that must import it lives in the project's module, not
// the SDK's. The guarantee is against reaching a system feature's storage
// by accident or an ordinary import, not against hostile code in the same
// process.
package system

import (
	"errors"
	"fmt"

	"github.com/wandering-compiler/sdk/go/lib/kvfs"
	"github.com/wandering-compiler/sdk/go/lib/redis"
	"github.com/wandering-compiler/sdk/go/lib/storage"
	"github.com/wandering-compiler/sdk/go/lib/storage/internal/sysaccess"
)

// errNilStore answers a nil *Store: held in an interface (a feature's
// alias parameter) it is not == nil, so the feature's own nil check misses it.
var errNilStore = errors.New("storage/system: a nil Store (Open failed or was not called)")

// Store is a system feature's alias.
type Store struct {
	feature storage.Feature
	raw     sysaccess.Raw
}

// Open returns the alias reg holds for feature. An alias on a store left
// unset under W17_ENV=dev (storage.StoreSpec.DevOptional) answers an error
// wrapping storage.ErrNotConfigured: the feature's own dev fallback applies.
func Open(reg *storage.Registry, feature storage.Feature) (*Store, error) {
	if reg == nil {
		return nil, errors.New("storage/system: no registry")
	}
	raw, err := sysaccess.Resolve(reg, int(feature))
	if err != nil {
		return nil, err
	}
	return &Store{feature: feature, raw: raw}, nil
}

// Feature is the feature the alias serves.
func (s *Store) Feature() storage.Feature { return s.feature }

// Alias is the alias's key.
func (s *Store) Alias() string { return s.raw.Alias }

// StoreName is the store the alias is on.
func (s *Store) StoreName() string { return s.raw.Store }

// Redis returns the KV store's client and the alias's key prefix,
// `<path>:`: the feature appends its own keys to it.
func (s *Store) Redis() (*redis.Client, string, error) {
	if s == nil {
		return nil, "", errNilStore
	}
	if s.raw.Object {
		return nil, "", fmt.Errorf("storage/system: alias %s (%s) is on object store %s, not a KV store", s.raw.Alias, s.feature, s.raw.Store)
	}
	return s.raw.Redis, s.raw.Path + ":", nil
}

// Objects returns the object store's driver, confined to the alias's path,
// and the path: the feature's keys are `<path>/<…>`.
func (s *Store) Objects() (kvfs.Driver, string, error) {
	if s == nil {
		return nil, "", errNilStore
	}
	if !s.raw.Object {
		return nil, "", fmt.Errorf("storage/system: alias %s (%s) is on KV store %s, not an object store", s.raw.Alias, s.feature, s.raw.Store)
	}
	return s.raw.Objects, s.raw.Path, nil
}
