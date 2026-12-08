// Package ssr renders a static frontend's pages for crawlers and link-preview
// bots inside the gateway that serves the frontend, with an embedded
// JavaScript engine: no Node at run time, no proxy, no network hop.
//
// People keep getting the single-page app. A request whose User-Agent is a
// known bot ([Classify]) on an included route ([Routes]) gets the page the
// app's server bundle renders for that URL:
//
//	bot request → frontendserve (frontend host, page path, GET/HEAD)
//	  → Handler.ServePage:
//	    1. kill switch or a person's User-Agent      → the shell, untouched
//	    2. the canonical path (decoded, dots resolved; an encoded / refused → the shell)
//	       an excluded route                         → the shell + noindex
//	       a route not included                      → the shell
//	    3. the bundle did not load (compile, spawn)  → the shell (reported every BrokenReportEvery)
//	       the bundle is not compiled yet            → 503, Retry-After: 10
//	    4. the page cache (an object store alias)    → hit: serve it
//	    5. one render per URL in flight              → join it
//	       the per-address miss limit                → 503 (only for the render's starter)
//	       a runtime from the pool, until the deadline → else 503 (PoolBusyError)
//	       none idle: a cold start within pool.spawn  → else 503 (ColdStartError)
//	       render within render.timeout              → else 503 (RenderTimeoutError)
//	       API 401/403                               → the shell + noindex, not cached
//	       API 429/5xx, a JS error, out of memory, a panic → 503, not cached
//	    6. store the page, serve it (a 5xx/429 the render chose: served, not stored)
//
// The package is engine-neutral: [Engine] and [Runtime] are what a JavaScript
// engine provides (lib/ssr/ssrcore holds them, so the engine's side links
// nothing of this package). A gateway uses lib/ssr/procengine: it runs no
// JavaScript itself; the pool's runtimes live in a few worker processes
// (default 2, several runtimes each) of a small program the gateway carries
// embedded (lib/ssr/cmd/w17-ssr-worker: the engine, the sandbox and the
// protocol, no application code), started from memory. A worker confines
// itself — on Linux seccomp, no_new_privs, Landlock, resource limits, a
// thread bound, and an unprivileged user without capabilities — before it
// reads the bundle, and talks to the gateway over its stdin and stdout. A
// hole in the JavaScript engine therefore reaches a process with no
// secret, no file, no network and no other process to signal; what it can
// do is what its messages can — anonymous reads of the public API within
// the bridge's caps, and a wrong page for bots until the TTL or an
// invalidation, for any render of the same worker process (renders are
// anonymous and public, so never someone's data). lib/ssr/moejs is the
// engine the worker runs (the one package that imports
// github.com/MoeForge/moejs); in process it serves tests and benchmarks. A
// binary that does not turn SSR on links no JavaScript engine, and neither
// lib/ssr nor lib/ssr/procengine imports one.
//
// A gateway image checks its server bundle when it is built
// (lib/ssr/cmd/w17-ssrcheck): every route rendered on moejs in a worker, as
// above, through [Bridge] and [RenderOnce], must be the page Node rendered
// with the same API answers.
//
// # Runtime knobs
//
// [Config.ApplyEnv] reads, after the gateway's env prefix, the kill switch
// `<P>_SSR`, the miss limit `<P>_SSR_MISS_PER_MINUTE` and `_MISS_BURST`,
// and the pool's shape: `<P>_SSR_POOL_MIN` (warm runtimes, default 0: no
// worker process while no bot asks), `<P>_SSR_POOL_MAX` (renders at once,
// default 4), `<P>_SSR_PROCESSES` (worker processes, default 2),
// `<P>_SSR_POOL_IDLE` (default 5m) and `<P>_SSR_WORKER_THREADS` (a worker's
// GOMAXPROCS, default 2). The environment wins over the baked config, which
// wins over the defaults; a value out of bounds refuses the boot, naming
// the variable. [New] logs the effective pool once.
//
// # The render is anonymous
//
// A render's API calls go through [Bridge] to the gateway's own HTTP handler,
// in memory, through the same middleware a browser's request passes. They
// carry no Authorization, DPoP, Cookie or W17-Client, from a fixed address
// ([BridgeAddr]); nothing from the bot's request reaches the render but its
// path and query. A cached page therefore never holds anyone's data.
//
// # The page cache
//
// Pages live only in a store (no in-memory tier): the system alias of
// feature SSR_PAGE_CACHE, an OBJECT alias resolved through lib/storage/system
// ([OpenStore]). Keys are
//
//	<alias path>/<frontend>/<bundle12>/p/<sha[0:2]>/<sha>    a page
//	<alias path>/<frontend>/inv/<group>/<Message>            an invalidation stamp
//
// where bundle12 is the first 12 hex digits of the server bundle's SHA-256
// (a deploy misses the previous bundle's pages) and sha the SHA-256 of the
// canonical URL ([Canonical]). A page is fresh while it is younger than the
// TTL and newer than the stamp of every entity type its render read
// ([Stamps]); a `w17.invalidate` event moves that type's stamp.
//
// Without an alias the cache is a new directory under the system's
// temporary directory (os.MkdirTemp), with a warning at boot: fine for one
// replica and a laptop; a restart starts an empty one, and nothing evicts
// its pages.
package ssr
