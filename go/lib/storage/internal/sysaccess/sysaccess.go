// Package sysaccess is the one door from a storage registry to a system
// feature's raw store. lib/storage sets [Resolve]; lib/storage/system calls
// it. Being internal to lib/storage, nothing else can import it, so the
// app-facing API of lib/storage stays without a way to the raw clients.
package sysaccess

import (
	"github.com/wandering-compiler/sdk/go/lib/kvfs"
	"github.com/wandering-compiler/sdk/go/lib/redis"
)

// Raw is a system alias as its feature receives it.
type Raw struct {
	Alias string
	Store string
	// Env is the store's variable, for messages.
	Env string
	// Object is true on an object store.
	Object bool
	// Path is the alias's path: an object path, or a KV key prefix
	// without its trailing ':'.
	Path string
	// Redis is the KV store's client (nil on an object store).
	Redis *redis.Client
	// Objects is the object store's driver, confined to Path (nil on a KV
	// store).
	Objects kvfs.Driver
}

// Resolve returns the system alias of feature in reg (a *storage.Registry).
// Set by lib/storage at init.
var Resolve func(reg any, feature int) (Raw, error)
