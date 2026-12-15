package redis

import (
	"errors"
	"fmt"

	"github.com/redis/rueidis"

	"github.com/wandering-compiler/sdk/go/internal/redisclient"
	"github.com/wandering-compiler/sdk/go/lib/dsnredact"
)

// Config is the parsed + validated redis DSN, expressed as the
// rueidis `ClientOption` the client is opened with. Tests can
// inspect Options directly without re-deriving from a string.
type Config struct {
	// DSN is the input shape (`redis://[user:pass@]host[:port]
	// [/db]` or `rediss://…` for TLS).
	DSN string

	// Options is the rueidis client options shape (InitAddress,
	// Username, Password, SelectDB, TLSConfig). Built from DSN via
	// `redisclient.Parse`, which validates the options the same way
	// every Redis client of the SDK does.
	Options rueidis.ClientOption
}

// errCluster refuses a DSN that names a cluster: the apply tool SCANs,
// locks and snapshots ONE server, so on a cluster it would see and lock
// only the shard the DSN's host is.
var errCluster = errors.New("redis: " + redisclient.ClusterParam + "=true is not supported: the migration tool scans, locks and snapshots one server, not a cluster")

// ParseDSN turns a redis URL DSN into Config.
func ParseDSN(dsn string) (Config, error) {
	if dsn == "" {
		return Config{}, fmt.Errorf("redis: dsn is empty")
	}
	opts, cluster, err := redisclient.Parse(dsn)
	if err != nil {
		return Config{}, fmt.Errorf("redis: %w", dsnredact.Err(err))
	}
	if cluster {
		return Config{}, errCluster
	}
	return Config{DSN: dsn, Options: opts}, nil
}

// Validate enforces invariants on a parsed Config. redisclient.Parse
// already validates scheme + host + options; this layer just guards
// the empty corner.
func Validate(cfg Config) error {
	if cfg.DSN == "" || len(cfg.Options.InitAddress) == 0 {
		return fmt.Errorf("redis: empty DSN")
	}
	return nil
}
