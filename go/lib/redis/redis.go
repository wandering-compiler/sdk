// Package redis is the w17 Redis client: the type generated code and the
// SDK's public API use for a Redis connection.
//
// It is w17's own facade over the Redis driver. Nothing generated, and no
// exported SDK signature, names a driver type: upgrading the driver, or
// replacing it, is a change inside the SDK, never a regeneration.
//
// [Open] reads a DSN: `redis://` or `rediss://` (TLS),
// `[user:password@]host[:port]`, an optional database path `/N`, and
// options — the ones the go-redis DSN accepted, plus `cluster=true` for a
// cluster-mode server. An option the client does not know is refused,
// naming it.
package redis

import (
	"github.com/wandering-compiler/sdk/go/internal/redisclient"
)

// Client is a Redis client: one server, or a cluster. Safe for concurrent
// use; concurrent commands are pipelined onto a few shared connections.
type Client = redisclient.Client

// Tx is a MULTI … EXEC transaction [Client.Multi] started.
type Tx = redisclient.Tx

// Values is [Client.MGet]'s answer.
type Values = redisclient.Values

// Hashes is [Client.HGetAllMulti]'s answer.
type Hashes = redisclient.Hashes

// ClusterParam is the DSN option that names a cluster-mode server.
const ClusterParam = redisclient.ClusterParam

var (
	// ErrNil is the error of a read whose key (or hash field) does not
	// exist.
	ErrNil = redisclient.ErrNil
	// ErrClusterServer marks a MOVED reply to a client whose DSN does not
	// say cluster=true: the server runs in cluster mode.
	ErrClusterServer = redisclient.ErrClusterServer
)

// Open returns the client dsn names: a cluster client with `cluster=true`,
// else a single-server client. A single-server client is returned even when
// the server cannot be reached yet (the first command reports it); a
// cluster client needs the cluster's slots, so Open fails when no seed
// address answers.
func Open(dsn string) (*Client, error) { return redisclient.Open(dsn) }

// IsCluster reports whether dsn names a cluster-mode server.
func IsCluster(dsn string) (bool, error) { return redisclient.IsCluster(dsn) }

// IsNil reports whether err is [ErrNil].
func IsNil(err error) bool { return redisclient.IsNil(err) }
