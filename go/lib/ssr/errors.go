package ssr

import (
	"errors"
	"fmt"
	"time"
)

// Errors an [Engine] returns from [Runtime.Render], so the handler can tell
// the failures apart without knowing the engine.
var (
	// ErrTimeout: the render ran past its context's deadline and was
	// interrupted. The runtime is discarded.
	ErrTimeout = errors.New("ssr: render interrupted at its deadline")
	// ErrOutOfMemory: the runtime went over its heap cap. The runtime is
	// discarded.
	ErrOutOfMemory = errors.New("ssr: render went over its heap cap")
	// ErrBundleNotLoaded: the server bundle is not compiled yet (just after a
	// start), or its compilation failed.
	ErrBundleNotLoaded = errors.New("ssr: the server bundle is not loaded")
)

// JSError is an exception the bundle threw, or a result it returned that is
// not the contract's ({html, head, status, location}).
type JSError struct {
	Message string
}

func (e *JSError) Error() string { return "ssr: the bundle failed: " + e.Message }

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
