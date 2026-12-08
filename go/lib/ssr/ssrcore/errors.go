package ssrcore

import "errors"

// Errors an [Engine] returns from [Runtime.Render], so lib/ssr can tell the
// failures apart without knowing the engine.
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
	// ErrIsolation: the engine's worker refused to run because it could not
	// confine itself (lib/ssr/procengine). Not the bundle's fault: the
	// deployment's.
	ErrIsolation = errors.New("ssr: the render worker could not confine itself")
)

// JSError is an exception the bundle threw, or a result it returned that is
// not the contract's ({html, head, status, location}).
type JSError struct {
	Message string
}

func (e *JSError) Error() string { return "ssr: the bundle failed: " + e.Message }
