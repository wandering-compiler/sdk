# wandering-compiler SDK

The **public, consumer-importable** surface of wandering-compiler — the runtime
bits a generated service or a hand-written business binary needs, with **no
dependency on the compiler internals**.

Everything the compiler *generates* runs against this SDK; the compiler itself
never leaks into it. That split is deliberate and load-bearing: a generated
project depends on this SDK and nothing else from the toolchain.

## Philosophy — dev-help, not a framework

Nothing in the SDK owns your control flow. A business layer is fully
implementable with plain `database/sql` and plain gRPC; you import an SDK package
only when it saves you boilerplate. Import à la carte, never wholesale.

## Languages

The SDK is organised **one directory per language**, each self-contained with its
own package manager and versioning:

| Language | Module / path | README |
|---|---|---|
| **Go** | `go/` (`github.com/wandering-compiler/sdk/go`) | [`go/README.md`](go/README.md) |
| **TypeScript** | `ts/admin-runtime/` (`@w17/admin-runtime`), `ts/dpop/` (`@w17/dpop`) | [`ts/admin-runtime/README.md`](ts/admin-runtime/README.md), [`ts/dpop/README.md`](ts/dpop/README.md) |
| **Python** | `py/` (`w17_business`, the business-tier SDK) | [`py/README.md`](py/README.md) |
| **TypeScript business** | `ts/business/` (`@w17/business`, the business-tier SDK) | [`ts/business/README.md`](ts/business/README.md) |
| **Rust business** | `rs/w17-business/` (`w17-business` and its build helper `w17-business-build`, the business-tier SDK) | [`rs/w17-business/README.md`](rs/w17-business/README.md) |

The TypeScript side holds three packages:

- `@w17/admin-runtime`, the React (Mantine) runtime behind a generated admin SPA.
  The scaffold the compiler emits imports `bootstrap` from it and hands it the
  embedded admin spec; list, detail, create, inline and overview pages are all
  rendered from that spec. When the spec says the admin binds sessions to a
  device (`auth.dpop`), it signs every request with DPoP; it carries its own copy
  of `@w17/dpop`'s browser sources in `src/dpop/` (`make sync-admin-dpop`, checked
  by `make check-admin-dpop`), because the platform ships the admin runtime alone.
- `@w17/dpop`, the DPoP (RFC 9449) client: a WebCrypto device key kept in
  IndexedDB, its RFC 7638 thumbprint, proofs, a `fetch` wrapper that follows
  server nonces and types `DEVICE_REVOKED` / `SESSION_EXPIRED` refusals, and the
  stream-ticket helper. It has no runtime dependencies. Its proofs are verified by
  the Go verifier from committed fixtures (`go/lib/dpop/testdata/ts_proofs.json`
  for ES256, `ts_proofs_eddsa.json` for EdDSA, regenerated with `npm run fixture`
  inside `ts/dpop/`).

- `@w17/business`, the business-tier SDK: it serves a domain's business tier
  written in TypeScript from the descriptor set and manifest codegen writes,
  with sdk/go's semantics, as `py/` does for Python. It ships as a tarball
  built from this directory (no registry), and carries its own copy of the
  conformance suite (`ts/business/tests/conformance/`, `make conformance-ts`).

The Rust business SDK (`rs/w17-business/`) serves a domain's business tier
written in Rust: the author's crate compiles the same descriptor set with
`w17-business-build` in its `build.rs` and implements the tonic traits; the
runtime applies the same middleware. Authors depend on it by git tag
(`rs/vX`); it carries its own copy of the conformance suite
(`rs/w17-business/tests/conformance/`, `make conformance-rs`), and
`make test-rs-business` runs rustfmt, clippy, the tests and cargo audit.

Every business SDK reaches the project's egress clients and the domain's upload
file stores through the **business companion**, the Go half of a non-Go
business tier: `go/service/companion` (`go/service/bizcompanion` for code generated before 0.3) serves the same `go/lib/egress` and
`go/lib/kvfs` code a Go tier runs in-process, over gRPC (the clients' own
services, and `w17.common.files.W17Files` from `proto/common/files/`), so the
DSNs, retries, errors, handles and on-disk layout are Go's.

Each package's tests run with `npm test` (vitest) inside its directory;
`make test-ts-business` runs the business SDK's typecheck, lint and tests in
Docker.

The generated front-end clients are emitted per project, not shipped here. A
further language gets its own top-level directory and README when it lands.

## Building and checking

- `make pb` regenerates `go/pb` from the protos in `proto/` (protoc pinned in
  `tools/protoc`, run in Docker); `make check-pb` fails when the committed code
  differs.
- `make sync-admin-dpop` copies `ts/dpop/src` into `ts/admin-runtime/src/dpop`;
  `make check-admin-dpop` (CI) fails when that copy has drifted.

`scripts/check-leaks.sh` (CI, every push) refuses an internal reference: a
private host, a ticket, a project's name. Its patterns are a CI secret, so a
fork's pull request fails it and a maintainer checks it. Maintainers with the
platform's checkout beside this one enable the same check before a push, which
also shows the text: `git config core.hooksPath .githooks`.

## What lives here vs. not

- **Here (public):** anything a consumer compiles against — a business handler, a
  plugin, a generated CLI-command body, a generated e2e test, the proto
  annotation vocabulary.
- **Not here:** library code only the code generator itself uses at build time —
  it is never shipped in this SDK, so importing it never drags in compiler
  internals.

See the per-language README for the concrete package map.

## Versions

The SDK is released with the rest of w17 on one version line, tagged per
language (`go/v0.1.0`, `py/v0.1.0`, `rs/v0.1.0`, `ts/v0.1.0`). Everything on one
minor line works together: an SDK `0.1.x` with a w17ctl and plugins `0.1.y`. A
fix is a patch release; a new feature or an incompatible change goes out as
release candidates of the next minor (`0.2.0-rc.N`).

`scripts/tag-release.sh <version> [commit]` tags a release in all four
languages and pushes the tags one at a time: GitHub starts no workflow for a
push of more than three tags, so pushing them together leaves the SDK images
unbuilt.

The Go module declares the Go release line it needs as its first release
(`go 1.27.0`, from `go.version`): any patch of the line builds it.
`scripts/go-bump.sh <line>` moves the repository to another line, and
`scripts/check-go-version.sh` (CI) holds every go.mod, image and setup-go
version to it.

## License

MIT, see [LICENSE](LICENSE).
