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
//	       render within render.timeout              → else 503 (RenderTimeoutError)
//	       API 401/403                               → the shell + noindex, not cached
//	       API 429/5xx, a JS error, out of memory, a panic → 503, not cached
//	    6. store the page, serve it (a 5xx/429 the render chose: served, not stored)
//
// The package is engine-neutral: [Engine] and [Runtime] are what a JavaScript
// engine provides. A gateway uses lib/ssr/procengine: it runs no JavaScript
// itself, every runtime of the pool is a worker process (lib/ssr/worker, the
// gateway's own binary started again with a hidden argument) that confines
// itself — on Linux seccomp, no_new_privs, Landlock and resource limits —
// before it reads the bundle, and talks to the gateway over its stdin and
// stdout. A hole in the JavaScript engine therefore reaches a process with no
// secret, no file, no network and no other process to signal; what it can do
// is what its messages can — anonymous reads of the public API within the
// bridge's caps, and a wrong page for bots until the TTL or an invalidation.
// lib/ssr/moejs is the engine the worker runs (the one package that imports
// github.com/MoeForge/moejs); in process it serves tests and benchmarks. A
// binary that does not turn SSR on links no JavaScript engine, and neither
// lib/ssr nor lib/ssr/procengine imports one.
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
