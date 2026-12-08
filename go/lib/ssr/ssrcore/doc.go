// Package ssrcore is the contract between lib/ssr and a JavaScript engine:
// the bundle, the engine and runtime interfaces, what a render asks of its
// host, and the errors a render ends with. lib/ssr re-exports every name.
//
// It is a leaf: it imports nothing of the SDK, so the render worker program
// (lib/ssr/worker, lib/ssr/moejs and the sandbox, and nothing else of the
// SDK) does not link lib/ssr itself — and with it the page cache's storage
// clients (S3, Azure, Redis, NATS, gRPC). The worker runs no application
// code and no SDK code it does not need.
package ssrcore
