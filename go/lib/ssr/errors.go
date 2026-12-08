package ssr

import (
	"fmt"
	"time"

	"github.com/wandering-compiler/sdk/go/lib/ssr/ssrcore"
)

// Errors an [Engine] returns from [Runtime.Render], so the handler can tell
// the failures apart without knowing the engine (ssrcore's).
var (
	// ErrTimeout: the render ran past its context's deadline and was
	// interrupted. The runtime is discarded.
	ErrTimeout = ssrcore.ErrTimeout
	// ErrOutOfMemory: the runtime went over its heap cap. The runtime is
	// discarded.
	ErrOutOfMemory = ssrcore.ErrOutOfMemory
	// ErrBundleNotLoaded: the server bundle is not compiled yet (just after a
	// start), or its compilation failed.
	ErrBundleNotLoaded = ssrcore.ErrBundleNotLoaded
	// ErrIsolation: the engine's render worker refused to run unconfined.
	ErrIsolation = ssrcore.ErrIsolation
)

// IsolationError is reported when the render workers refuse to run because
// a mandatory confinement layer failed (lib/ssr/procengine): the bundle is
// fine, the deployment is not — bots get the shell until it is fixed.
type IsolationError struct {
	Frontend string
	Err      error
}

func (e *IsolationError) Error() string {
	return fmt.Sprintf("ssr: frontend %s: the render workers refuse to run unconfined — bots get the shell until the deployment lets them confine themselves: %v", e.Frontend, e.Err)
}

func (e *IsolationError) Unwrap() error { return e.Err }

// RenderTimeoutError is reported (every occurrence, never sampled) when a render
// is interrupted at render.timeout: the developer raises the timeout or makes
// the page lighter. A page that keeps timing out drops out of a search index.
type RenderTimeoutError struct {
	Route string
	Took  time.Duration
	Limit time.Duration
}

func (e *RenderTimeoutError) Error() string {
	return fmt.Sprintf("ssr: render of %s took %s, over render.timeout %s: the bot got 503", e.Route, e.Took.Round(time.Millisecond), e.Limit)
}

func (e *RenderTimeoutError) Unwrap() error { return ErrTimeout }

// PoolBusyError is reported when a render waited for a runtime until its deadline
// and every runtime (pool.max) stayed busy.
type PoolBusyError struct {
	Route  string
	Waited time.Duration
}

func (e *PoolBusyError) Error() string {
	return fmt.Sprintf("ssr: no runtime free for %s after %s (pool.max reached): the bot got 503", e.Route, e.Waited.Round(time.Millisecond))
}

// ColdStartError is reported when no runtime was idle and starting one (a
// worker process with lib/ssr/procengine: the program, its confinement, the
// bundle's compile and top level) took longer than pool.spawn: the bot got
// 503 with Retry-After. Raise pool.spawn, or keep runtimes warm (pool.min).
type ColdStartError struct {
	Route string
	Limit time.Duration
	Err   error
}

func (e *ColdStartError) Error() string {
	return fmt.Sprintf("ssr: a cold start for %s ran past pool.spawn %s: %v: the bot got 503", e.Route, e.Limit, e.Err)
}

func (e *ColdStartError) Unwrap() error { return e.Err }

// RenderFailedError is reported when a render failed for another reason than its
// deadline: the bundle threw, went over its heap cap, or the API answered
// 429 or 5xx, or the render asked the bridge for what it refuses.
type RenderFailedError struct {
	Route string
	Err   error
}

func (e *RenderFailedError) Error() string {
	return fmt.Sprintf("ssr: render of %s failed: %v: the bot got 503", e.Route, e.Err)
}

func (e *RenderFailedError) Unwrap() error { return e.Err }

// APIError is an API answer that makes a render worthless: 429 or 5xx (the
// page would show an error state a crawler then indexes).
type APIError struct {
	Method, Path string
	Status       int
}

func (e *APIError) Error() string {
	return fmt.Sprintf("the API answered %d to %s %s", e.Status, e.Method, e.Path)
}

// BridgeRefusedError is a call the bridge does not make: outside the API, a
// method other than GET or HEAD, a stream, a body over the limit, more calls
// than a render may make, or a call after the render ended.
type BridgeRefusedError struct {
	Method, URL string
	Reason      string
}

func (e *BridgeRefusedError) Error() string {
	return fmt.Sprintf("the render asked for %s %s, which the bridge refuses: %s", e.Method, e.URL, e.Reason)
}
