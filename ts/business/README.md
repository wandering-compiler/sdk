# w17 business SDK for TypeScript

`@w17/business` serves a domain's business tier written in TypeScript. Codegen
writes no TypeScript for it: it writes `descriptors.binpb` (the domain's
protos, compiled) and `w17-business.json` (the manifest: config keys, storage
services, events). The SDK builds the services from them at boot and applies
what sdk/go's generated wrappers do as middleware: header forwarding,
distributed transactions, events after commit, `w17.ErrorDetail` errors.

Node 24, ESM, on `@grpc/grpc-js` and protobuf-es v2 (`@bufbuild/protobuf`).
Your code is TypeScript run by Node's built-in type stripping: there is no
build step.

```
node node_modules/@w17/business/dist/main.js serve --manifest w17-business.json --project-root .
node node_modules/@w17/business/dist/main.js health --manifest w17-business.json   # container HEALTHCHECK
```

The package also installs the bin `w17-business` (same commands).

## Install

There is no package registry. The image fetches this repository at the tag
`ts/<sdk_version>` (or the commit of a pseudo-version), builds the package
from source, packs it and installs the tarball:

```
cd ts/business && npm ci && npm run build && npm pack
npm install --prefix /app --omit=dev ./w17-business-<version>.tgz
node /app/node_modules/@w17/business/dist/main.js serve ...
```

When a project is generated against a checkout (co-development), the image
gets this directory as the named build context `w17-sdk-ts`
(`<checkout>/sdk/ts/business`) instead of the tag.

## What you write

The manifest's `register` names your package's directory (`path`, relative to
the project root) and its entry module (`module`, `w17.ts`), which exports one
function. Your handler classes name their methods **exactly** as the RPCs:

```ts
// <register.path>/w17.ts
import { distx, onCommit, principal } from "@w17/business";
import type { AnyMessage, Clients, Config, Context, MessageType, Registry, ServiceClient, TxCoordinator } from "@w17/business";
import { sendMail } from "./mail.ts";

class CheckoutService {
  orders: ServiceClient;
  tx: TxCoordinator;
  registry: Registry;
  M: (name: string) => MessageType;

  constructor(cfg: Config, registry: Registry, clients: Clients) {
    this.orders = clients.service("shop.core.OrderMutation");
    this.tx = clients.distributedTransaction();
    this.registry = registry; // compose through registry.self(...)
    this.M = (name) => registry.pool.message(name);
  }

  async PlaceOrder(ctx: Context, req: AnyMessage): Promise<AnyMessage> {
    const uid = principal.userId(ctx);
    return distx.run(ctx, this.tx, distx.beginRequest({ connectionName: "shop-postgres" }), async (txCtx) => { // the connection, by its lock name
      const order = await this.orders.CreateOrder(txCtx, this.M("shop.core.CreateOrderReq")({ userId: uid }));
      await onCommit(txCtx, () => sendMail(order)); // never for a rollback
      return this.M("shop.core.PlaceOrderResp")({ orderId: order.id });
    });
  }
}

export function registerBusiness(cfg: Config, registry: Registry, clients: Clients): void {
  registry.register("shop.core.CheckoutService", new CheckoutService(cfg, registry, clients));
}
```

- **Erasable TypeScript only.** Node strips the types and runs what is left,
  so syntax that needs compiling is refused: no `enum`, no `namespace`, no
  constructor parameter properties (`constructor(readonly x)`). Write relative
  imports with their `.ts` extension (`./mail.ts`) and type-only imports with
  `import type`. In your `tsconfig.json` (for the editor and `tsc --noEmit`):
  `"erasableSyntaxOnly": true`, `"verbatimModuleSyntax": true`,
  `"allowImportingTsExtensions": true`, `"module": "NodeNext"`, `"noEmit": true`.
- **Your `package.json`**: `"type": "module"` (or Node warns and reparses
  every file). Leave `@w17/business` out of it: at run time
  `import ... from "@w17/business"` resolves to the copy the image installed
  in `/app/node_modules`, the same instance as the runner. For the editor's
  types, list it only as a `file:` link to a local checkout,
  `"devDependencies": { "@w17/business": "file:../path/to/sdk/ts/business" }`.
  **A registry version spec (`"@w17/business": "0.1.0"`, `"^0.1.0"`) breaks
  the image build — under `devDependencies` too:** there is no package in the
  npm registry, and npm resolves a dev dependency's metadata even when it
  installs with `--omit=dev` (without a lockfile it fails with E404).
- **Messages are protobuf-es v2 messages** built from the descriptor set:
  `registry.pool.message("pkg.Name")({ ... })` creates one; fields are the
  camelCase `localName` (`user_id` → `userId`), 64-bit integers are `bigint`,
  a oneof is `{ case, value }`, a map a plain object.
- **The context is explicit.** Every handler gets `ctx` first and passes it to
  every call. It carries the incoming metadata, the deadline and the open
  transaction. Helpers return a new context (`paging.forward`,
  `principal.actAs`, `distx.begin`); none changes the one it was given. There
  is no `AsyncLocalStorage`. `ctx.signal` is an `AbortSignal` for APIs that
  take one (`fetch`).
- **Compose through `registry.self(Service)`.** A direct call on your class
  skips the method's event, and nothing fails — the Go rule. As in Go it is a
  direct call: the callee gets your ctx unchanged (incoming metadata, the open
  transaction it joins, whatever you put on it). Pass a `paging.forward(ctx)`
  only to the storage call that returns the page, never to `self`; and
  `actAs` on a ctx passed to `self` is not seen by the callee's principal
  readers (it sets the outgoing side), as in Go.
- **Work after a commit outlives the request.** Events and `onCommit` hooks of
  a committed transaction run to their end even when the client hangs up; the
  drain waits for them.
- **A method reached inside another process's transaction** (its request
  carries that process's `w17-tx-id`, and it opened none here) waits for that
  transaction's commit before its event goes out, as inside one process: the
  tier asks the transaction's coordinator (`W17TransactionOutcome.Await`,
  beside `W17DistributedTransaction`) before the method answers, publishes
  once on the commit and drops the event on a rollback. A coordinator that
  does not serve the outcome service is reported and the event goes out at
  once; one that cannot be asked drops it, reported. The waits count as work
  after a commit for the drain.
- **Streams:** a server-streaming handler is an async generator
  (`async *Watch(ctx, req)`); a client-streaming one takes an async iterable
  of requests; bidi both. A caller that hangs up, or whose deadline passes,
  mid-stream makes that iterable throw a `StatusError` (`CANCELLED`,
  `DEADLINE_EXCEEDED`) as Go's `Recv` returns one; rethrown, it answers as it
  is, never as an internal error. A caller's own deadline that fires before
  the server's (which is later by the transit of the request) reaches the
  server as that caller's reset: `CANCELLED`, as a Go server reads it. A
  handler may stop reading early (`break` out of its `for await`, or answer a
  client stream after the first request):
  that only stops reading, as in Go, and the replies and the status are still
  sent; what the caller sends after that is dropped.
- **Calling a stream:** a client-streaming or bidi call takes your iterable of
  requests and stops pulling from it once the call ends — the server answered
  or failed first — and closes it (`return()`, so a generator's `finally`
  runs).
- The boot refuses a handler that lacks a method of its service (or whose
  method is not `async`, or not `async *` for a server-streaming one), a
  service the manifest does not list, and a plugin hook bound to a method with
  no handler.

## Egress clients and files: the business companion

A Go business tier calls the project's egress clients (`proto/clients/<name>/`)
and the domain's upload file stores in-process. A TypeScript tier reaches the
same Go code through the **business companion**, a Go process codegen generates
beside it (its own container, or folded into the domain's composed binary);
the manifest's `companion` section (format 2) says where it is
(`companion.address_env`, default `companion.default_address`) and what it
serves:

```ts
import { egress } from "@w17/business";

export class ExportService {
  constructor(cfg, registry, clients) {
    this.quotes = clients.egress("quotes");        // the client's own gRPC service
    this.exports = clients.store("shop-exports");  // a FileStore
    this.M = (n) => registry.pool.message(n);
  }

  async Export(ctx, req) {
    let quote;
    try {
      quote = await this.quotes.GetQuote(ctx, this.M("clients.quotes.GetQuoteRequest")({ id: req.id }));
    } catch (e) {
      const info = egress.errorInfo(e); // { domain: "quotes", reason: "UPSTREAM_HTTP_404", metadata: {…} }
      throw e;                          // unchanged, as a Go handler returning err
    }
    const handle = await this.exports.put(ctx, "shop.core.OrderExport.file", render(quote));
    …
  }
}
```

- **Egress** is `sdk/go/lib/egress` verbatim: the companion holds the
  `W17_CLIENT_<NAME>_DSN`, retries what is safe (429/502/503/504 and transport
  errors, idempotent methods only), caps a call at 30 s and answers a status
  whose code describes your situation (404 → `NOT_FOUND`, 409 → `ABORTED`,
  429/5xx → `UNAVAILABLE`, …) with a `google.rpc.ErrorInfo`. Egress hooks
  (`BeforeRequest` / `AfterResponse`) are Go functions: a client that needs one
  stays on a Go tier.
- **Files** are `sdk/go/lib/kvfs`: `put(ctx, field, body)` stores a new object
  of a `writer: BUSINESS` field (full proto name, or `Message.field` when
  unambiguous; `body` a `Uint8Array` or an (async) iterable of them, a Node
  `Readable` included, sent in 64 KiB chunks, capped by the field's
  `max_size_bytes`) and returns the handle — the
  column's value, byte for byte what Go's `kvfs.Put` returns; `open` streams an
  object, `read` returns it whole, `stat` gives `{ size: bigint, modTime: Date }`,
  `delete` removes one (only on a connection this tier writes; one the gateway
  writes is read-only). `files.isNotFound(err)` is Go's
  `errors.Is(err, kvfs.ErrNotFound)`. A `put` stores nothing unless its body
  is read to the end: a body that throws (its error comes back unchanged), a
  cancelled call or one past its deadline leaves no object behind. A body
  that stalls holds the call until its deadline, as in Go — give a `put` of a
  slow source one. A file is not part of a storage transaction, as in Go:
  delete what you stored when the unit of work fails.
- The companion has a connection of its own: one attempt per call (no retries —
  the egress runtime already retried, and a `put` stream cannot be replayed),
  the principal, trace context, labels and deadline relayed as on a storage
  call, and never `w17-tx-id`, `w17-conn-id` or `x-w17-paging-*`.

## Translations

A sentence for a person is a **msgid**: the English source text, with
`{placeholder}` holes for values. Write it as a constant, so the extractor
finds it:

```ts
import { Code, t, userError } from "@w17/business";

throw userError(Code.FAILED_PRECONDITION, "SUBSCRIPTION_INACTIVE", "This subscription is not active.");
throw userError(Code.FAILED_PRECONDITION, "PERIOD_LOCKED", "Period {period} is already locked.", { params: { period }, field: "period" });
const label = t(ctx, "Monthly plan");
```

`userError(code, detailCode, msgid, { params, field, dev })` is the one shape
of the four SDKs (Go `grpcerr.User`). `dev`, the operator's copy, defaults to
the msgid with its params filled in. `forUser` / `forUserWith` (and `Status`
for `Code`) still work in 0.3 and are deprecated; 0.4 removes them.

The `w17.ErrorDetail` carries `msgid` and `params`; its `message` is
translated when the error leaves your handler, for the caller's language — the
last `w17-language` value of the request (a tag such as `cs`, or an
Accept-Language list). `t` does the same for any string. A catalog that lacks
the sentence falls back to the default language's (`en`), then to the msgid;
`{name}` placeholders are then filled in one pass (a name with no value stays
as written). Never write a value into the msgid: each value would be a new
sentence no catalog holds.

The catalogs are gettext `.po` files, one per language, named by its tag
(`cs.po`, `pt_BR.po`, which serves `pt-BR`). At boot the runtime loads every
`*.po` under the directory `<env_prefix>_I18N_DIR` names (relative to the
project root); without it every sentence renders as its msgid. A catalog
problem is logged and the rest keeps serving. Fuzzy, untranslated, `msgctxt`
and plural entries are not served.

The sentences come from your code, read on your machine:

```
npx w17-business extract --root . src/ > i18n-extract.json
```

writes the `w17-i18n-extract/1` catalog (each sentence and its `path:line`
locations, relative to `--root`) that sdk/go's extractor writes for a Go
project. It reads the msgid of every `userError` (and the deprecated `forUser`,
`forUserWith`), `t` and `i18n.tArgs` (typed arguments, for the MF2 translations
mode) imported
from `@w17/business` (by name, renamed, through `import * as w` or the `i18n`
namespace) when it is
a string literal, a template literal without `${}`, a `+` of those, or a
top-level `const` in a `.ts` file of the same directory. A `userError`
(`forUser` / `forUserWith`) sentence that is not a constant is a `path:line:` warning on
stderr (the exit status stays 0), and so is a mismatch between what a
`userError` / `t` / `tArgs` call passes (an object literal) and the
`{placeholder}` names its sentence reads — a placeholder nothing passes, or a
value no placeholder reads — at the call's line, as Go's extractor warns (a
sentence written in MessageFormat 2 is not checked). Test files (`*.test.ts`, `*.spec.ts`) and
`.d.ts` files are skipped.

A web app's own copy, translated through its generated client, is read by a
second command:

```
npx w17-business extract-web --root . --clients web/api web > i18n-extract.json
```

`--clients` names the generated clients' directories (`DIR=NAME` for one whose
`package.json` is not on disk yet), the arguments the app
directories to read (`.ts`, `.tsx`, `.js`, `.jsx`, `.vue`, `.svelte`). It reads
the msgid of the client's `t`, of what its `useT()` and `translator()` return
(through variables, hooks, `useMemo`, `computed`, `$derived`, and parameters or
props typed `TranslateFn`) and of `msg`,
wherever the name was imported from the client: relatively, through the app's
tsconfig `paths` or a usual bundler alias, by the client's package name, or
through a module of the app that re-exports it. A file that uses one of them
and does not parse fails the command: a sentence missing from the catalog would
read as one the app dropped. Only `msg` warns about a
sentence that is not a constant; a placeholder mismatch warns as above. `w17ctl
codegen` runs both commands for you.

## API

| | |
|---|---|
| `Context`, `Metadata`, `background()` | the immutable request context; durations in milliseconds |
| `ctx.isDone()`, `ctx.err()` → `CtxError.CANCELED` / `CtxError.DEADLINE_EXCEEDED` or `undefined` | whether, and why, the context is done (`done()` is the deprecated name of `isDone()`) |
| `principal.userId / envelope / scope / label / deviceId / dataScope / principalKind / scheduled` | the verified caller, fail-closed (`NoPrincipalError`); `scheduled` is a scheduled run of a CLI command (no user, the run's range) |
| `principal.forwardToOutgoing(ctx)`, `principal.actAs(ctx, user, scopes)` | the relay (every storage call applies it) and acting as someone |
| `principal.setAuthRespTypes(schemas)` | the realms' AuthResp types the readers decode through without a `dst` (the runtime sets every message named `AuthResp`; ids that disagree are refused). `setAuthRespType` is deprecated |
| `paging.forward(ctx)` | the incoming page, onto the calls you pass it to only; the page position the call answers with (`x-w17-paging-next` / `-prev` / `-total`) comes back as your method's response headers, so the gateway builds the next and previous cursor without your code knowing the sort |
| `distx.run(ctx, client, req, fn)`, `distx.begin(ctx, client, req)` → `TxHandle.commit/rollback` | transactions; nested ones join |
| `distx.beginRequest({ connectionName, txTimeoutMs?, isolation? })` | the request `run` / `begin` take (the positional form is deprecated) |
| `distx.RollbackOnlyError`, `NestedMismatchError`, `HandleFinishedError`, `CommitOutcomeUnknownError` | Go's four transaction errors (the `distx.Err*` aliases are deprecated) |
| `onCommit(ctx, fn)` → `Outcome` | run after the root commit, never on rollback, at once outside a transaction |
| `userError(code, detailCode, msgid, { params?, field?, dev? })` | a status with a `w17.ErrorDetail` (`Code.FAILED_PRECONDITION`, …), its sentence translated for the caller (above); `forUser` / `forUserWith` are its deprecated 0.2 shapes |
| `organizationRequired(dev?)` | Go's `grpcerr.OrganizationRequired`: `FAILED_PRECONDITION`, `ORGANIZATION_REQUIRED` and its sentence |
| `t(ctx, msgid, params?)`, `i18n.register / registerCatalog / registerDir / setDefaultLanguage / reset` | a sentence in the caller's language (above); `registerDir(dir)` → `{ languages, problems }`, `register` logs the problems `registerCatalog` returns |
| `Config.str / int / bigint / bool / secret` | the manifest's keys; `Secret` prints `***` |
| `Clients.service(name)`, `Clients.distributedTransaction()` → `TxCoordinator` | storage clients (retry on UNAVAILABLE, keepalive, internal TLS); `transactionOutcome()` is the runtime's (`txOutcome()` is its deprecated name) |
| `Clients.egress(name)`, `Clients.store(connection)` → `FileStore.put / open / read / stat / delete` | the companion's egress clients and file stores (above) |
| `egress.errorInfo(err)` → `{ domain, reason, metadata }` or `undefined`, `egress.upstreamStatus(err)` → the upstream's HTTP status or `undefined`, `files.isNotFound(err)` | reading a companion error |
| `Registry.register / self / registerShutdown`, `Registry.pool.message(name)` | serving, composing, drain hooks, message types |
| `sysevents.traceFromContext(ctx)` → `{ traceId, spanId, parentSpanId, flags }`, `sysevents.typeId(method)`, `sysevents.parseTraceparent / traceparent` | the call's system-event trace context (below), and the stream's type ids |
| `sysevents.startOutbound(ctx, peer, { method, urlTemplate, serverAddress, attrs })` → `[ctx, Outbound]`, `Outbound.setAttempts / setHttpStatus / setAttrs / note / end(err)` | record an outbound call of your own as a `KIND_CLIENT` event (below) |

Only what this table and the namespaces (`distx`, `egress`, `files`, `i18n`,
`paging`, `principal`, `sysevents`, `observability.reportError / logger`) export is the
API; the runtime's own modules (event publishers, the transaction scope, the
status codec) are not reachable from `@w17/business`.

Errors a handler throws: a `StatusError` (`userError`'s, or one a storage call
threw) goes out as it is, details included; an SDK error (`DistxError`,
`NoPrincipalError`, `ConfigError`) answers `UNKNOWN` with its message;
anything else is reported and answers `INTERNAL` `"<method>: internal error"`.

Environment read by the runtime itself, as the Go runtime reads it:
`W17_INTERNAL_TLS` (`_CERT`, `_KEY`, `_CA`, `_CLIENT_CA`), `W17_SENTRY_DSN`,
`W17_OTEL_ENDPOINT`, `W17_OTEL_TLS`, `W17_ENV`, `W17_SERVICE_VERSION`,
`W17_SECRETS_MODE`, `W17_SECRETS_AGE_KEY(_FILE)` (the age path — `.secrets.age`,
`W17_SECRETS_MODE=age` — is deprecated since w17 0.3 and logs a warning once
at boot; w17 0.4 removes it: secret values come from the console, set with
`w17ctl secrets set` and handed to the process as env by `w17ctl secrets fetch`), and
`W17_BUSINESS_MANIFEST` / `W17_BUSINESS_PROJECT_ROOT` for the flags' defaults.

A tier generated at w17 0.3 or later (codegen's 0.3 manifest contract:
`format` 2 with `requires` / `env_legacy`, or without a companion) runs
without OpenTelemetry: the SDK imports none of its packages (they are loaded
with `import()` only when a pre-0.3 tier turns them on), the `OTEL_*` /
`W17_OTEL_*` variables below are ignored (said once at boot), and its traces
and metrics are the system events below, which the domain's telemetry
subscriber exports (OTLP, Prometheus). Sentry stays. A tier generated before
0.3 keeps OpenTelemetry exactly as follows (the packages stay dependencies of
`@w17/business`, so nothing about its install changes).

Telemetry goes where Go's `observx` sends it. `W17_OTEL_ENDPOINT` (or an
`OTEL_EXPORTER_OTLP_ENDPOINT` without a scheme) is the `host:port` of an
OTLP/gRPC collector, its TLS from `W17_OTEL_TLS` or the internal mesh. The
standard variables a cloud's OpenTelemetry agent injects work as they are: an
`OTEL_EXPORTER_OTLP_ENDPOINT` URL or a per-signal
`OTEL_EXPORTER_OTLP_{TRACES,METRICS}_ENDPOINT`, `OTEL_EXPORTER_OTLP_PROTOCOL`
(`http/protobuf`, the default, or `grpc`; anything else refuses the boot), and
`OTEL_EXPORTER_OTLP_HEADERS` and the certificate variables, which the
OpenTelemetry exporters read from `process.env` themselves. Traces and
metrics both go there; metrics are pushed (every
`OTEL_METRIC_EXPORT_INTERVAL` ms, default 60 s) because a cloud's backend has
no `/metrics` to scrape. `OTEL_TRACES_EXPORTER=none` / `OTEL_METRICS_EXPORTER=none`
switches one signal off; `OTEL_SERVICE_NAME` overrides the service name.

Where JavaScript differs from Go and Python: a running promise cannot be
cancelled. A cancelled context cancels the calls made with it and reads as
done, but your handler runs on until it returns. The drain waits for it — the
server's close cancels what is still running after the shutdown timeout, then
gives those handlers, and the work still owed after a commit, one more
timeout together (not one each) to finish (a rollback, a commit, its events)
before the storage channels and the buses close; when that passes, they are
abandoned (and reported), not interrupted. The whole drain — the server's
stop, those waits, the shutdown hooks and the bus close — draws from one
budget set when it starts: 30 s (Go's drain timeout), or the shutdown timeout
if that is longer; the telemetry flush (Sentry, at most 5 s) comes after it.
Give the container a termination grace longer than that.
`cfg.int(name)` is a `number` and refuses a value beyond 2^53;
`cfg.bigint(name)` reads any 64-bit value.

## System events

Every call the tier serves over the wire becomes ONE system event
(`w17.sysevents.SystemEvent`), exactly as sdk/go's recorder
(`go/lib/sysevents`) records a Go tier's: the method's type id (FNV-1a 64 of
`/pkg.Service/Method`), a unary call's request and response (the response only
on success), a stream's message counts instead (`KIND_STREAM`), the start
time and the handler's duration, the status code and message the caller
received, the W3C trace context and the incoming metadata filtered as an event
envelope's is (no credential, no transaction key), with origin `business`.
The events of one process go into one in-memory queue; a background writer
encodes them, batches them into `SystemEvents` and writes each batch to the
broker the manifest's `events` section names (the NATS DSN, a Service Bus
connection string in its place, else the Redis Streams DSN) over a connection
of its own: channel `w17-system`, topic `sysevents.<service>`, kept 24 h,
stamped with the domain. `<service>` is the manifest's
`system_events.service`, else the bundle name. Without a broker DSN, or with
`W17_SYSEVENTS=off`, nothing is recorded (the log says why, once).

The call's trace continues the caller's `traceparent` (a new trace when there
is none) with a span of its own; `sysevents.traceFromContext(ctx)` reads it,
and the handler's own calls carry it as their parent (`traceparent`; with
OpenTelemetry on — a tier generated before 0.3 — its span replaces it).

Besides the calls, the recorder writes the process's in-process metrics (the
SDK's registry; the recorder's own `w17.sysevents.enqueued` / `dropped` /
`batches` / `write_failures`, each with `service`) as one cumulative
`KIND_METRICS` snapshot every `W17_SYSEVENTS_METRICS_INTERVAL` and once more at
the drain — never sampled out by the overload rule — and each call through the
business companion (an egress client, a file store) as a `KIND_CLIENT` event:
a child span of the call that made it, its peer the egress client's or the
upload connection's name, its code, its upstream HTTP status when the error
carries one; the companion receives that span as its `traceparent`.
`sysevents.startOutbound` records any other outbound call the same way. Every
batch carries `W17_ENV` and `W17_SERVICE_VERSION`. Before 0.3, the registry is
also mirrored onto the OpenTelemetry meter provider while metrics are pushed.

A call is never answered differently because of telemetry, with one declared
exception. The knobs, as Go's `sysevents.ConfigFromEnv` reads them (a value
that does not parse is logged and left at its default):

| | default | |
|---|---|---|
| `W17_SYSEVENTS` | `on` | `off` records nothing |
| `W17_SYSEVENTS_OVERLOAD` | `drop` | `drop`: between the throttle and the hard maximum an event is kept with probability (max − depth) / (max − throttle), at a full queue dropped (counted on the next batch). `slow`: a call waits up to 50 ms for room, then answers `RESOURCE_EXHAUSTED` without running its handler |
| `W17_SYSEVENTS_HARD_MAX` | 65536 | the queue's capacity, in events |
| `W17_SYSEVENTS_START_THROTTLE` | half of it | where the overload rule starts |
| `W17_SYSEVENTS_BATCH_BYTES` | 262144 | a batch closes at this size |
| `W17_SYSEVENTS_BATCH_WAIT` | `1s` | … or this long after its first event (a Go duration) |
| `W17_SYSEVENTS_QUEUES` | 1 | the queue split by type id, each with its own writer |
| `W17_SYSEVENTS_METRICS_INTERVAL` | `15s` | how often the metrics snapshot is written (a Go duration; `off` writes none) |

A failed write is retried with backoff (100 ms doubling to 10 s); the queue
fills meanwhile and the overload rule applies. The drain writes what is
queued after the calls ended and before the event bus closes, within its
budget; what is left then is dropped. The counters `w17.sysevents.enqueued`,
`dropped`, `batches` and `write_failures` ride in the metrics snapshots (and,
before 0.3 with OpenTelemetry metrics on, are pushed through it as well).

## Load reporting

When `W17_LOAD_DSN` names a NATS server (`nats://`, `tls://`; the stack's
NATS on swarm, its token as the user part), the tier reports its container's
load every second, as every Go binary does (sdk/go's `lib/loadstat`): CPU
over the cgroup's quota, memory over its limit, the root filesystem's use,
put in the JetStream key-value bucket `w17_load` under
`<bundle>.<host name>`, where it lives 10 s. The Go binaries read it: an
adaptive limit whose target is this tier backs off while its busiest share
(CPU or memory) is over 0.9. Nothing to write — the runtime starts the
reporter at boot and stops it at the drain; unset or empty, nothing is
reported. A store that is not up yet is retried (1 s doubling to 30 s, logged
once); a failed report is logged once per streak. A cloud provider's metric
service (`cloudwatch://`, `gcm://`, `azmon://`, what the cloud targets set) is
reported to by the Go binaries only: the tier logs that its load is not
reported and runs on. The handlers get no view of the other services' load,
as a Go handler gets none. The JSON, the key and the pressure are the shared
vectors' (`testdata/loadstat`), byte for byte Go's.

## Tests

- `make test-ts-business` — typecheck (the SDK, and the conformance service
  under an author's `tsconfig`), lint, and the unit tests (vitest), in Docker.
- `make conformance-ts` — the Go harness in `tests/conformance/` (real storage
  with the transaction coordinator over SQLite, embedded NATS, sdk/go's
  subscriber, the business companion in front of a fake third-party API and
  temp-dir file stores) against the suite's fixed service implemented with
  this SDK, installed as the platform's image installs it.
- `make check-ts-descriptors` / `make check-conformance-ts-descriptors` — the
  committed descriptor sets are what `protoc` writes.
