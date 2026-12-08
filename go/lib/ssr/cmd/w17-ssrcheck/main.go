// Command w17-ssrcheck is the build check of a frontend's server rendering:
// it renders the frontend's routes on the engine a gateway renders them with
// (moejs, in a confined worker process started as a gateway starts it, its
// API calls through lib/ssr's Bridge), against recorded API answers, and
// compares every page with Node's render of the same server bundle with the
// same answers. A page that differs, a render that fails on either side, and
// an API call Node did not make fail the check; a route whose p95 render time
// is over the budget warns, or fails with -enforce.
//
// A gateway image runs it in its Go stage, after its Node stage built the
// server bundle and rendered it under Node (writing the answers it gave and
// the pages it got):
//
//	w17-ssrcheck -bundle server.js -routes routes.txt \
//	    -answers answers.json -reference node.json \
//	    -worker w17-ssr-worker [-budget 500ms [-enforce]]
//
// The route list holds one glob of the frontend's `routes.include` a line;
// a line starting with `!` is a glob of `routes.exclude`, `#` a comment. A
// glob's `*` segment is rendered as -sample (default "1"); a `**` segment as
// nothing and as -sample, so `/**` renders `/` and `/1` (the output names
// the sample). A route an exclude glob matches is not rendered. Each route
// is rendered at `https://<-host><route>`, as the gateway renders a bot's
// request.
//
// The answers file (JSON):
//
//	{"answers": [{"method": "GET", "url": "/api/v1/widgets/1", "status": 200,
//	              "headers": {"content-type": "application/json"}, "body": "{…}"}]}
//
// The reference file (JSON), Node's render of every route:
//
//	{"engine": "node v22.x", "pages": [{"url": "https://localhost/", "html": "…",
//	  "head": "…", "status": 200, "location": "", "error": ""}]}
//
// Without -worker the command starts itself as the worker (it links
// lib/ssr/worker); a gateway image passes the worker program it embeds, so
// the check runs the very program the gateway will.
//
// Exit status: 0 the check passed (warnings allowed), 1 it failed, 2 a
// usage or input error.
package main

import (
	"context"
	"os"

	"github.com/wandering-compiler/sdk/go/lib/ssr/worker"
)

func main() {
	if len(os.Args) > 1 && os.Args[1] == worker.Arg {
		worker.Main()
		return
	}
	os.Exit(run(context.Background(), os.Args[1:], os.Stdout, os.Stderr))
}
