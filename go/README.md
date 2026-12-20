# wandering-compiler SDK — Go

`github.com/wandering-compiler/sdk/go`

The public, consumer-importable Go surface of wandering-compiler: what a
generated service or a hand-written business binary needs at **runtime**, with
zero dependency on the compiler internals. See the parent
[`../README.md`](../README.md) for the cross-language philosophy.

> **Dev-help, not a framework.** Everything here is opt-in. A business layer is
> fully implementable with plain `database/sql` + plain gRPC; import a package
> only when it removes boilerplate. Nothing here owns your control flow.

---

## Start here: `service/runtime.Serve`

One call stands up a wandering-compiler gRPC service binary — observability
(Sentry + OTel), the per-RPC span, your interceptor chain, the gRPC lifecycle
(listen / reflection / health / signal-driven graceful stop), and bounded
teardown. It is the single front door; every generated bundle `main.go`
bootstraps through it.

```go
err := runtime.Serve(ctx, runtime.Config{
    ServiceName:  "app",                          // required
    SentryDSN:    os.Getenv("W17_SENTRY_DSN"),    // empty = Sentry off
    OTelEndpoint: os.Getenv("W17_OTEL_ENDPOINT"), // empty = export off
    Addr:         ":50051",
    UnaryInterceptors: []grpc.UnaryServerInterceptor{ /* rollback, emit, … */ },
    RegisterServices: func(s *grpc.Server) error {
        pb.RegisterFooServer(s, fooHandler)
        return nil
    },
    Shutdowns: []func(context.Context) error{ /* close pools, drain bus, … */ },
})
```

`Serve` returns `nil` after a clean SIGINT/SIGTERM stop and an error only when
something failed. The listener follows the stack-wide internal TLS switch
(`W17_INTERNAL_TLS` + `W17_INTERNAL_TLS_CERT` / `_KEY`, see `lib/grpcserver`);
a misconfigured or unrecognised switch value fails the start instead of
listening in plaintext. Add interceptors through `UnaryInterceptors` (or
`grpc.ChainUnaryInterceptor` in `ServerOptions`) so they run inside the
recovery net; the singular `grpc.UnaryInterceptor` option is refused.

Server reflection lists every service and message schema and is not covered by
the handlers' authentication. `Reflection: true` is therefore refused at start
unless `ReflectionAuth` guards it (a check run on every reflection stream) or
`ReflectionUnauthenticated: true` states that anyone who reaches the port may
read it — meant for a local development listener only.

Shutdown is bounded as a whole: a second SIGINT/SIGTERM during the drain exits
at once, and the drain plus teardown must finish within
`W17_SHUTDOWN_DEADLINE_SECONDS` (default 20s, leaving room for the 5s telemetry
flush inside the common 30s orchestrator grace period; `0` removes the bound).
Under a shorter grace period (`docker stop` waits 10s) lower it accordingly.

Telemetry export (`OTelEndpoint`) follows the same TLS switch: with
`W17_INTERNAL_TLS` on or `terminated` the OTLP exporter dials TLS with the
mesh's CA and client pair; `W17_OTEL_TLS=off` is the explicit opt-out to
plaintext, `W17_OTEL_TLS=on` forces TLS with the mesh off.

---

## Package map — organised by audience

The tree is split by **who reaches for it**, so the usage modes don't bleed
together. Dependency direction is layered and acyclic: `service/*`, `lib/*`, and
`tooling/*` are independent of each other; all depend only on the `core/` + `pb/`
foundation.

One distinction up front: `service/` is how a binary is stood up and composed;
`lib/` is the runtime the **compiler emits calls into** — a generated bundle
links it, but you almost never hand-import it. Neither directory decides what
carries a compatibility promise: the allowlist below does.

```
sdk/go/
├── core/       ← foundation both tiers (and other languages, conceptually) share
│   ├── observx/     Sentry + OTel as code generated for w17 0.2 and older uses
│   │   │            them: obscore's names plus the OTel providers; importing it
│   │   │            installs the OTel instrumentation into the shared packages.
│   │   ├── obscore/ the OpenTelemetry-free core (0.3): Config, Sentry,
│   │   │            ReportError/Event/Refusal tagged with the call's trace.
│   │   └── requestlog/ the 0.2 request records' OTel log sink.
│   ├── tracectx/    a call's W3C trace context, carried on its context.
│   ├── grpcx/       gRPC client utilities: Pool + DialOpts (retry + keepalive
│   │                service-config, the paired defaults).
│   ├── healthz/     the liveness endpoint every HTTP listener answers, and the
│   │                path the `<binary> health` probe asks.
│   ├── lifecycle/   bounded shutdown: stop a server within the promised time.
│   └── grpcerr/     how hand-written code refuses a call: grpcerr.User (one
│                    sentence for the operator, one for the person) and the
│                    detail-code vocabulary. grpcerr/gen is the generated
│                    code's runtime — DB-error → gRPC-status mapping
│                    (ConstraintInfo: unique / FK / check → a typed,
│                    dialect-portable gRPC error), the panic nets — and has
│                    no LTS promise.
│
├── service/    ← Go service-host: standing up & composing a service binary.
│   │             Load-bearing for generated main.go + plugins.
│   ├── runtime/     batteries-included Serve (the front door above). The bare
│   │                gRPC lifecycle it composes lives in service/internal/server.
│   ├── bootstrap/   the Component supervisor for composed `-server` binaries.
│   │                RunGraceful drains the transport, THEN closes resources.
│   ├── bizcompanion/ package companion for code generated before codegen 0.3,
│   │                with OpenTelemetry (a 0.3 companion imports companion/).
│   ├── companion/   the business companion: egress clients + file storage
│   │                served over gRPC to a Python / TypeScript business tier.
│   │                Main is the split bundle's whole main; Load + Register
│   │                fold it into a composed binary.
│   ├── healthcheck/ the `health` subcommand a generated server binary mounts.
│   ├── inprocgrpc/  in-process ClientConn so one `-server` folds its tiers
│   │                (gateway → business → storage) without a network hop.
│   ├── tx/          distributed transactions — used together:
│   │   ├── txregistry/    in-memory tx_id → *sql.Tx registry + AdoptTx + DBOrTx (generated code's; no LTS)
│   │   ├── grpcrollback/  interceptor that auto-rollbacks the caller's tx on error (no LTS)
│   │   ├── distx/         distx.Run + the client a handler uses; the W17DistributedTransaction server half (NewServer, NewOutcomeServer, RemoteCommits) is generated code's (no LTS)
│   │   └── txscope/       which transaction a context belongs to + its commit hooks
│   └── secret/      redacting Secret[T] (String() → "***") + the env→age→plain
│                    Resolver (seamless dev, encrypted-at-rest prod); sopsenv/
│                    reads and writes sops-encrypted dotenv files.
│
├── lib/        ← runtime helpers the compiler EMITS calls into. A generated
│   │             bundle links these; a hand-written business layer almost never
│   │             imports them directly (that surface is service/ above). Named
│   │             by nature (libraries), not audience — their only consumer is
│   │             the compiler's emitted code. The main ones are listed here;
│   │             see lib/README.md for the rest.
│   ├── eventbus/    the event-bus runtime (NATS / Redis Streams adapters, DLQ).
│   ├── restgw/      the REST↔gRPC gateway runtime (JSON transcode, SSE/WS).
│   ├── i18n/        translation runtime (gettext catalogs → localized strings).
│   ├── acllock/     ACL enforcement (the permission Lock + allocator).
│   ├── kvfs/        KV storage runtime (+ memory / local_fs / s3 drivers);
│   │                kvfsgrpc/ serves the stores as w17.common.files.W17Files.
│   ├── storage/     named stores and aliases (W17_STORE_<NAME>_DSN): per-tier
│   │                registries of object / KV handles; system/ is the system
│   │                features' level, storagegrpc/ serves w17.common.stores.W17Stores.
│   ├── kvhash/      KV value hashing.
│   ├── dqlbind/     DQL parameter binding (query params → SQL).
│   ├── paging/      keyset / cursor pagination helpers.
│   ├── grpcclient/  gRPC client dial helpers for the generated stub clients.
│   ├── grpcserver/  gRPC server bootstrap helper used by generated mains.
│   ├── mcp/         MCP server runtime (w17's own; both MCP surfaces run on it).
│   ├── protojsonx/  the w17 JSON dialect (discriminated-union oneof reshape).
│   ├── randstr/     random-id helper (Token) for generated INSERT defaults.
│   ├── typere/      typed-regex validation used by generated validators.
│   └── urlguard/    the checks for a URL the server fetches (fetched_url) or
│                    redirects to (redirect_target, W17_REDIRECT_HOSTS).
│
├── tooling/    ← build/deploy tooling: what w17ctl + the generated e2erunner
│   │             drive. Not imported by a running service.
│   ├── migrate/     per-connection migration-apply orchestration (the w17migrate
│   │                binary): fetch → apply, the w17_migrations ledger, the two-
│   │                phase skirt for CREATE INDEX CONCURRENTLY, and the cross-
│   │                process run-lock (redis/s3) that stops double-apply.
│   ├── datamigrate/ the TRANSFORM_FIELD escape hatch: ADD/REMOVE/RENAME/TRANSFORM
│   │                field ops over JSON/proto via a per-object read-modify-write.
│   ├── fingerprint/ deterministic hash of a target DB's schema state — the drift
│   │                signal migrations and reconcile compare against.
│   ├── composefacts/ the proto markers a composed binary is checked against
│   │                (surfaces, audience registries), and Extract, which reduces
│   │                a file to them for a compose edit.
│   ├── certgen/     mints the local dev PKI (self-signed CA + CA-signed leaf) used
│   │                when the internal-mesh TLS switch (W17_INTERNAL_TLS) is on.
│   ├── e2e/         the harness the *generated* e2erunner test module compiles
│   │                against (matchers, interpolation, the gRPC/REST/MCP caller);
│   │                e2e/dpope2e signs its calls with device keys (DPoP) for a
│   │                surface that binds devices, and is the only e2e package
│   │                that imports lib/dpop.
│   ├── pathguard/   path-containment checks for untrusted relative paths (keeps a
│   │                staged file inside its project root).
│   └── plugindigest/ the canonical content digest of a plugin tree (what a lock
│                    pins beside the tag and commit).
│
├── proto/      ← the .proto sources of pb/ (`make pb` regenerates, `make check-pb`
│                 gates); see proto/README.md.
│
└── pb/         ← proto vocabulary + shared wire types (the foundation everything
    │             else is generated against).
    ├── w17/  (+ w17/{db,pg,mysql,sqlite})   the (w17.*) annotation descriptors
    │                                        plugin authors + codegen consume.
    ├── common/distx/                        W17DistributedTransaction messages
    └── consoleapi / w17compiler / w17registry / applyplan / applyfetch
                                             the console-facing service contracts
                                             (the w17ctl CLI talks to the console
                                             through these; a plugin author never
                                             needs them).
```

---

## What carries a compatibility promise

w17 is pre-1.0, so "promise" means: a minor release does not break it without
a breaking note, and 1.0 freezes it. Generated code is regenerated by each
engine against the SDK floor that engine names, so the packages ONLY generated
code calls are free to change shape between minors — that is what lets a
release make the generated runtime faster without breaking anyone.

**With a promise — what hand-written code (business handlers, plugins, a
hand-written client or tool) may import:**

| package | what for |
|---|---|
| `lib/principal` | the caller: `UserID`, `Envelope`, `Scope`, `Label`, `DeviceID`, `KindFrom`, `DataScope`, the request readers (`ProofThumbprint`, `Host`, `Audience`, `OrgFrom`, `MembershipKinds`, `CallerDomain`, `EnvelopeBytes`), `AuthHeaders`, `Without`, `ActAs`, `ForwardToOutgoing`. The metadata **key names** (`x-w17-*`, `w17-label-*`, the exported `*Key` constants) are a wire detail with no promise — read them through the functions. |
| `service/tx/distx` (client half) | `Run` and the transaction a handler joins; `service/tx/txscope` |
| `lib/acllock` | permission checks |
| `service/secret` | `Secret[T]`, the resolver, `OpenSealed` |
| `lib/sysevents/exporter` (the contract) | `Exporter`, `EndpointExporter`, `Declaration` and what it names, `Batch` / `Event` / `Header`, `NewBatch` / `NewEvent`, the request view (`RequestView`, `RequestRecord`, `RequestGroup`, `Subject`, `RecordID`); not `Set` / `BatchOf` / `Handler`, which the generated wiring calls |
| `lib/eventlog` (consumer types) | `ConsumedRecord` and the consumer interfaces a plugin implements; not the adapter functions that feed it from `sysevents`. Deprecated with the adapter: a plugin reads the system events as an exporter; planned to be removed before 1.0 |
| `lib/egress` | outbound REST clients |
| `lib/paging` | cursors a handler reads or writes |
| `core/grpcerr` | `grpcerr.User` and the `Code*` / `Msgid*` vocabulary (not `grpcerr/gen`) |
| `lib/i18n`, `lib/typere`, `lib/randstr` | translation, typed regexes, random ids |
| `lib/urlguard` | `Fetchable` / `RedirectTarget`: the same checks `(w17.field).fetched_url` / `redirect_target` generate, for a URL a handler takes from elsewhere |
| `lib/storage` | named stores and aliases |
| `core/grpcx`, `core/observx` (`ReportError` and kin), `core/tracectx` | dialling, error reporting, the trace of a call |
| `service/runtime`, `service/bootstrap` | standing up a binary by hand |
| `pb/w17/**`, `pb/common/**` | the annotation vocabulary and shared wire types |

**Without a promise — runtime support for generated code.** Each says so in its
package comment (or, for a single symbol, in its doc), like `core/grpcerr/gen`
always has: `service/tx/txregistry`, `service/tx/grpcrollback`, the server half
of `service/tx/distx` (`NewServer`, `NewOutcomeServer`, `RemoteCommits`),
`lib/dqlbind`, `lib/sysevents/**` (but the exporter contract, above), `lib/eventbus`, `lib/restgw` (with
`restgw/dpopgw`), `lib/metrics`, `lib/listsort`, `lib/batchwrite`,
`lib/materialize`, `lib/grpcclient`, `fileref.Querier`,
`dpopstore.NewSQLJTIStore`, and the `eventlog` adapter functions that register
consumers on `sysevents`. A package not in either list is runtime support too
until the table above names it.

## Boundary — what belongs here

Public means: code a consumer importing this module compiles against — a business
handler, a plugin, a generated CLI-command body, a generated e2e test, the proto
annotation vocab. Compiler-internal library code — the bits only the code
generator uses at build time — is **not** shipped here, so importing this module
never drags in compiler internals. Keeping that split honest is what lets this
SDK live in a public repo on its own.
