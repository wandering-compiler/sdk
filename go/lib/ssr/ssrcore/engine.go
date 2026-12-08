package ssrcore

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
)

// Bundle is the app's server bundle: one classic script that, once run,
// leaves `globalThis.__ssr.render(url)` returning a promise of
// {html, head, status, location}. Built by `@w17/ssr`'s Vite plugin.
type Bundle struct {
	// Name is the bundle's file name, for messages and stack traces.
	Name string
	// Source is the script.
	Source []byte
}

// ID is the first 12 hex digits of the bundle's SHA-256: the page cache's
// key segment, so a new deploy misses the previous bundle's pages.
func (b Bundle) ID() string {
	sum := sha256.Sum256(b.Source)
	return hex.EncodeToString(sum[:])[:12]
}

// PlaceholderMarker is in the server bundle codegen embeds before the
// frontend's Node build has written the real one: a binary carrying it
// renders nothing (bots get the shell) and says so at boot.
const PlaceholderMarker = "w17-ssr-placeholder"

// Engine is a JavaScript engine: it compiles a bundle once per process and
// spawns runtimes that run it.
type Engine interface {
	// Compile prepares the bundle. Called once, before any Spawn.
	Compile(ctx context.Context, b Bundle) error
	// Spawn returns a fresh runtime with the bundle loaded. The bundle's top
	// level runs here, bounded by the engine's own limits.
	Spawn(ctx context.Context) (Runtime, error)
}

// Runtime is one JavaScript runtime with the bundle loaded. It renders one
// URL at a time and is reused between renders (pool); a runtime whose render
// failed is discarded, never reused.
type Runtime interface {
	// Render calls the bundle's render(url) and drives it to its end. The
	// render's API calls go to host. It MUST stop at ctx's deadline
	// (returning an error wrapping ErrTimeout), and MUST leave nothing
	// running when it returns: no timer, no pending host call.
	Render(ctx context.Context, url string, host Host) (Result, error)
	// Close frees the runtime.
	Close() error
}

// Host is what a render reaches the API through (lib/ssr's Bridge).
type Host interface {
	Fetch(ctx context.Context, req HostRequest) (HostResponse, error)
}

// HostRequest is one API call a render makes.
type HostRequest struct {
	Method string
	// URL is a path with its query (`/api/v1/widgets?page=1`), or an
	// absolute URL on the frontend's own host.
	URL    string
	Header map[string]string
	Body   []byte
}

// HostResponse is the API's answer, as the render receives it.
type HostResponse struct {
	Status int
	// Header holds the first value of each header, names in lower case.
	Header map[string]string
	Body   []byte
}

// Result is what render(url) answered.
type Result struct {
	HTML string `json:"html"`
	Head string `json:"head"`
	// Status is the page's HTTP status; 0 means 200.
	Status int `json:"status"`
	// Location is the redirect target of a 301, 302, 303, 307 or 308.
	Location string `json:"location"`
}

// EngineConfigurer is an [Engine] that takes lib/ssr's Config.Heap and
// Config.Locale: lib/ssr's New hands them over before the bundle compiles,
// so the config's values win over the engine's own options.
type EngineConfigurer interface {
	Configure(heap int64, locale string)
}

// PoolShape is the pool's size as lib/ssr's Config (and the environment)
// sets it.
type PoolShape struct {
	// Min runtimes are kept warm; Max render at once.
	Min, Max int
	// Processes is the most worker processes the runtimes are divided
	// among, Threads each one's GOMAXPROCS (an engine without processes
	// ignores both).
	Processes, Threads int
}

// PoolSizer is an [Engine] that is told the pool's shape before the bundle
// compiles: lib/ssr/procengine divides Max among its worker processes.
type PoolSizer interface {
	SizePool(PoolShape)
}

// Retirer is a [Runtime] that can tell, between renders, that it must not
// be used again (its worker process is being recycled or has failed): the
// pool closes it instead of handing it out.
type Retirer interface {
	Retired() bool
}

// Logger is a [Host] that takes the bundle's console output of its render
// (level 0 info, 1 warn, 2 error).
type Logger interface {
	Log(level int, msg string)
}

type logKey struct{}

// WithLogger returns ctx carrying l: an engine's Spawn sends the console
// output of the bundle's top level there.
func WithLogger(ctx context.Context, l Logger) context.Context {
	return context.WithValue(ctx, logKey{}, l)
}

// LoggerFrom is the Logger ctx carries, or nil.
func LoggerFrom(ctx context.Context) Logger {
	l, _ := ctx.Value(logKey{}).(Logger)
	return l
}

// Heap caps (lib/ssr's Config.Heap).
const (
	// DefaultHeap is a runtime's JavaScript heap cap when none is set.
	DefaultHeap = 128 << 20
	// MinHeap is the smallest heap cap accepted: below it a bundle does not
	// load.
	MinHeap = 16 << 20
)
