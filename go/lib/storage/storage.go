// Package storage opens a project's named stores and hands a tier the
// aliases it may use, as typed handles.
//
// A STORE is a named storage the project declares once (`(w17.project)
// .stores`): an object store (a directory, an S3 bucket, an Azure Blob
// container) or a key-value store (a Redis). Where it is comes from ONE
// variable per store, the same in every process that opens it:
//
//	W17_STORE_<NAME>_DSN   <NAME> = the store name upper-cased, every other character _
//
// Its scheme picks the driver — `file://` or an absolute path, `s3://`,
// `azblob://` for an object store (lib/kvfs/store), `redis://` / `rediss://`
// for a KV store (lib/redisdsn) — and must fit the store's declared kind.
//
// An ALIAS is a namespace on a store: a path and one writer. Generated
// wiring builds one [Registry] per tier it hosts, from the aliases that tier
// uses, and hands the tier its handles by constructor injection. There is no
// process-global registry and no lookup by name from anywhere else: in a
// composed server the business tier's registry holds a reader for a
// gateway-written alias, never the gateway's writer.
//
//   - An object alias gives an [ObjectReader] or an [ObjectWriter]: keys are
//     store-root keys (`<path>/<…>`, what kvfs.BuildKey makes and what rows
//     hold), and a handle accepts only keys under its alias's path.
//   - A KV alias gives a [KVReader] or a [KVWriter]: the caller's key `k` is
//     read and written as `<path>:<k>`, with the TTL rule of [KVWriter.Set].
//
// Reader and writer are distinct concrete types, so a type assertion cannot
// turn a reader into a writer. A system feature's alias (DPoP replay, the
// SSR page cache, the GeoIP cache) is not reachable from this package's API
// at all: its wiring opens it by feature through lib/storage/system.
package storage

import (
	"errors"
	"fmt"
	"math"
	"strings"
	"time"
)

// Kind is what a store holds.
type Kind int

const (
	// KindObject is an object store: kvfs drivers.
	KindObject Kind = 1
	// KindKV is a key-value store: Redis.
	KindKV Kind = 2
)

func (k Kind) String() string {
	switch k {
	case KindObject:
		return "OBJECT"
	case KindKV:
		return "KV"
	}
	return fmt.Sprintf("Kind(%d)", int(k))
}

// Eviction is what the Redis behind a KV store must do when it is full.
type Eviction int

const (
	// EvictionNone: the server must never evict. A server with a maxmemory
	// and any policy but noeviction refuses the boot.
	EvictionNone Eviction = 0
	// EvictionAllowed: the store is a cache. A noeviction server is logged.
	EvictionAllowed Eviction = 1
)

func (e Eviction) String() string {
	if e == EvictionAllowed {
		return "ALLOWED"
	}
	return "NONE"
}

// Feature is a system feature an alias can serve.
type Feature int

const (
	// FeatureDPoPReplay is the DPoP replay store: a KV alias on an
	// EvictionNone store.
	FeatureDPoPReplay Feature = 1
	// FeatureSSRPageCache is the SSR page cache: an object or KV alias.
	FeatureSSRPageCache Feature = 2
	// FeatureGeoIP is the GeoIP database cache: an object alias.
	FeatureGeoIP Feature = 3
)

func (f Feature) String() string {
	switch f {
	case FeatureDPoPReplay:
		return "DPOP_REPLAY"
	case FeatureSSRPageCache:
		return "SSR_PAGE_CACHE"
	case FeatureGeoIP:
		return "GEOIP"
	}
	return fmt.Sprintf("Feature(%d)", int(f))
}

// Access is what a tier may do on an alias.
type Access int

const (
	// AccessRead: the tier reads the alias; another tier writes it.
	AccessRead Access = 1
	// AccessWrite: the tier is the alias's writer.
	AccessWrite Access = 2
)

func (a Access) String() string {
	switch a {
	case AccessRead:
		return "reader"
	case AccessWrite:
		return "writer"
	}
	return fmt.Sprintf("Access(%d)", int(a))
}

// NoExpiry is the ttl that says a KV key keeps until it is deleted
// ([KVWriter.Set]). It is the smallest Duration, so no ttl computed by
// subtraction (a deadline already one nanosecond past) means it by
// accident: that one is refused as negative.
const NoExpiry time.Duration = math.MinInt64

var (
	// ErrNotConfigured: a store the process needs has no variable. Its
	// message names the variable to set.
	ErrNotConfigured = errors.New("not configured")
	// ErrUnknownAlias: an alias this tier's registry does not hold (or not
	// with the access asked for).
	ErrUnknownAlias = errors.New("unknown store alias")
	// ErrOutsideAlias: a key that is not under the handle's alias path, that
	// has an empty, `.` or `..` segment, a backslash or a control byte, or
	// that a local store resolves (through a symbolic link) outside the
	// alias's directory.
	ErrOutsideAlias = errors.New("key outside the alias")
	// ErrTTLRequired: a KV write without an expiry on an alias without a
	// default_ttl.
	ErrTTLRequired = errors.New("ttl required")
	// ErrWrongKind: an object call on a KV alias, or the reverse.
	ErrWrongKind = errors.New("wrong store kind")
)

// EnvPrefix starts every store variable.
const EnvPrefix = "W17_STORE_"

// EnvName is the variable that names where store is:
// `W17_STORE_<NAME>_DSN`, <NAME> upper-cased with every character other
// than A-Z and 0-9 turned into `_` (so two names cannot silently map to one
// variable without the codegen check seeing it).
func EnvName(store string) string {
	return EnvPrefix + envIdent(store) + "_DSN"
}

func envIdent(name string) string {
	var b strings.Builder
	for _, r := range strings.ToUpper(name) {
		switch {
		case r >= 'A' && r <= 'Z', r >= '0' && r <= '9':
			b.WriteRune(r)
		default:
			b.WriteByte('_')
		}
	}
	return b.String()
}

// ObjectPath normalises an object alias's path: `/`-separated, a leading or
// trailing `/` ignored, at least one segment, no empty, `.` or `..` segment,
// no NUL, backslash or other control byte — "/images/product" and
// "images/product" are one path.
func ObjectPath(p string) (string, error) {
	p = strings.Trim(strings.TrimSpace(p), "/")
	if p == "" {
		return "", errors.New("an object path needs at least one segment: nothing writes a store's root")
	}
	for _, seg := range strings.Split(p, "/") {
		if err := checkSegment(seg); err != nil {
			return "", fmt.Errorf("object path %q: %w", p, err)
		}
	}
	return p, nil
}

func checkSegment(seg string) error {
	switch seg {
	case "":
		return errors.New("an empty segment")
	case ".", "..":
		return fmt.Errorf("a %q segment", seg)
	}
	for i := 0; i < len(seg); i++ {
		switch b := seg[i]; {
		case b == 0:
			return errors.New("a NUL byte")
		case b == '\\':
			// A separator to some backends (MinIO, an Azure front end that
			// canonicalises it to `/`): `a\..\..\x` would be a dot-segment
			// walk the `/` split never saw.
			return errors.New("a backslash")
		case b < 0x20 || b == 0x7f:
			return fmt.Errorf("the control byte %#02x", b)
		}
	}
	return nil
}

// KVPath checks a KV alias's path: `:`-separated segments of [a-z0-9_-]+.
// No brace can appear, so a path never becomes a cluster hash tag.
func KVPath(p string) error {
	if p == "" {
		return errors.New("a KV path needs at least one segment")
	}
	for _, seg := range strings.Split(p, ":") {
		if seg == "" {
			return fmt.Errorf("KV path %q: an empty segment", p)
		}
		for _, r := range seg {
			if (r < 'a' || r > 'z') && (r < '0' || r > '9') && r != '_' && r != '-' {
				return fmt.Errorf("KV path %q: %q is not one of a-z 0-9 _ -", p, r)
			}
		}
	}
	return nil
}
