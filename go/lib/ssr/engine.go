package ssr

import "github.com/wandering-compiler/sdk/go/lib/ssr/ssrcore"

// The engine contract lives in lib/ssr/ssrcore, a leaf package the render
// worker program links instead of this one; these are its names here.
type (
	// Bundle is the app's server bundle (ssrcore.Bundle).
	Bundle = ssrcore.Bundle
	// Engine is a JavaScript engine (ssrcore.Engine).
	Engine = ssrcore.Engine
	// Runtime is one runtime with the bundle loaded (ssrcore.Runtime).
	Runtime = ssrcore.Runtime
	// Host is what a render reaches the API through ([Bridge]).
	Host = ssrcore.Host
	// HostRequest is one API call a render makes.
	HostRequest = ssrcore.HostRequest
	// HostResponse is the API's answer, as the render receives it.
	HostResponse = ssrcore.HostResponse
	// Result is what render(url) answered.
	Result = ssrcore.Result
	// JSError is an exception the bundle threw, or a result that is not the
	// contract's.
	JSError = ssrcore.JSError
	// EngineConfigurer is an [Engine] that takes [Config.Heap] and
	// [Config.Locale]: [New] hands them over before the bundle compiles, so
	// the config's values win over the engine's own options (lib/ssr/moejs
	// and lib/ssr/procengine are).
	EngineConfigurer = ssrcore.EngineConfigurer
	// PoolSizer is an [Engine] that [New] tells pool.min and pool.max
	// (lib/ssr/procengine divides pool.max among its worker processes).
	PoolSizer = ssrcore.PoolSizer
	// PoolShape is the pool's size an engine is told ([PoolSizer]).
	PoolShape = ssrcore.PoolShape
	// Retirer is a [Runtime] that may say it must not be used again; the
	// pool closes it instead.
	Retirer = ssrcore.Retirer
)

// PlaceholderMarker is in the server bundle codegen embeds before the
// frontend's Node build has written the real one: a binary carrying it
// renders nothing (bots get the shell) and says so at boot.
const PlaceholderMarker = ssrcore.PlaceholderMarker
