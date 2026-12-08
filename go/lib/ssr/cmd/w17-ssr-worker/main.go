// Command w17-ssr-worker is the render worker of a gateway that renders
// pages for bots (lib/ssr): lib/ssr/worker's Main, and nothing else — the
// engine (lib/ssr/moejs), the sandbox and the protocol; no application code,
// no storage client. A gateway embeds it, built for its own OS and
// architecture, and starts it from memory (lib/ssr/procengine's package
// comment has the build line). It is not run by hand.
package main

import "github.com/wandering-compiler/sdk/go/lib/ssr/worker"

func main() { worker.Main() }
