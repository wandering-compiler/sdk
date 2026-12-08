package ssr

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

// Host is what a render reaches the API through ([Bridge]).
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
