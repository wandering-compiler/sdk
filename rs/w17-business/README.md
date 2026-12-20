# w17 business SDK for Rust

`w17-business` serves a domain's business tier written in Rust. Codegen
writes no Rust for it: it writes `descriptors.binpb` (the domain's protos,
compiled) and `w17-business.json` (the manifest: config keys, storage
services, events). Your crate's `build.rs` compiles the descriptor set with
`w17-business-build` (tonic-prost-build, no `protoc`), you implement the
tonic traits it generates, and this crate serves them with the middleware
sdk/go's generated wrappers apply: header forwarding, deadlines, distributed
transactions, events after commit, `w17.ErrorDetail` errors. A handler is
checked against its proto at compile time.

tokio + tonic 0.14 + prost 0.14. The crate is the binary:

```
/app/business serve --manifest /app/w17-business.json
/app/business health --manifest /app/w17-business.json   # container HEALTHCHECK
```

## Install

There is no package registry. Your crate depends on this repository at the
tag of the project's SDK version — both crates, which live in this directory
(`rs/w17-business` and `rs/w17-business/build`):

```toml
[package]
name = "shop-rs"          # the last segment of the bundle's register path
version = "0.1.0"
edition = "2024"
publish = false

[workspace]               # standalone: never captured by a project workspace

[dependencies]
w17-business = { git = "https://github.com/wandering-compiler/sdk", tag = "rs/v0.1.0" }
tonic = "0.14"
prost = "0.14"
tokio = { version = "1", features = ["macros"] }

[build-dependencies]
w17-business-build = { git = "https://github.com/wandering-compiler/sdk", tag = "rs/v0.1.0" }
```

`tonic` and `prost` are your own dependencies because the generated code names
them by path; keep the majors this SDK is built on (0.14 for both) — a
mismatch is a compile error on the first message that crosses into the SDK.
Commit `Cargo.lock`: the image builds `--locked`, and refuses a lock whose
`w17-business` is not the tag of the project's `sdk_version` (change the
`tag`, `cargo update -p w17-business -p w17-business-build`, commit).

When a project is generated against a checkout (co-development), or pins a
pseudo-version, the image substitutes this directory for the git source: it
turns the named build context `w17-sdk-rs` into a local git repository tagged
with the tag your `Cargo.lock` names, points the SDK's URL at it
(`url.insteadOf`), and builds without `--locked`. Cargo's `[patch]` cannot do
this — it still fetches the original source, and an unreleased tag is not
there yet.

## What you write

```
business/shop-rs/
  Cargo.toml
  Cargo.lock
  build.rs        w17_business_build::compile()
  src/main.rs     w17_business::main!(register_business);
```

`build.rs`:

```rust
fn main() -> Result<(), Box<dyn std::error::Error>> {
    w17_business_build::compile()
}
```

It finds the manifest — `$W17_BUSINESS_MANIFEST` (the image sets it), else by
walking up to the project's `w17/services/` and taking the
`*-business/w17-business.json` whose `language` is `rust` and whose
`register.path` is this crate — and compiles the descriptor set it names into
`OUT_DIR`. The SDK's own types (the vocabulary, `w17.common.distx`,
`w17.common.files`) and `.google.protobuf` map onto this crate's types, so a
message that crosses into the SDK is one type, not two. The mapping is type
by type: a plugin's package (`w17.contrib.auth`) is generated into your
crate like any other.

`src/main.rs`:

```rust
mod pb { w17_business::include_protos!(); }

use pb::shop::core::checkout_service_server::{CheckoutService, CheckoutServiceServer};
use pb::shop::core::order_mutation_client::OrderMutationClient;
use w17_business::{distx, on_commit, principal, BootError, Clients, Config, Registry, Request, Response, Status, StorageChannel};

w17_business::main!(register_business);

fn register_business(cfg: &Config, registry: &mut Registry, clients: &Clients) -> Result<(), BootError> {
    registry.register(CheckoutServiceServer::new(Checkout {
        orders: OrderMutationClient::new(clients.storage()),
        tx: clients.distributed_transaction()?,
    }))
}

struct Checkout { orders: OrderMutationClient<StorageChannel>, tx: distx::TxCoordinator }

#[tonic::async_trait]
impl CheckoutService for Checkout {
    async fn place_order(&self, req: Request<pb::shop::core::PlaceOrderReq>) -> Result<Response<pb::shop::core::PlaceOrderResp>, Status> {
        let ctx = w17_business::ctx(&req)?;
        let uid = principal::user_id(&ctx)?;
        let order = distx::run(&ctx, &self.tx, distx::begin_request("shop-postgres"), async |tx_ctx| {
            let order = self.orders.clone()
                .create_order(tx_ctx.request(pb::shop::core::CreateOrderReq { user_id: uid, ..Default::default() }))
                .await?.into_inner();
            let id = order.id.clone();
            on_commit(&tx_ctx, async move { send_mail(id).await }).await?;
            Ok::<_, Status>(order)
        }).await?;
        Ok(Response::new(pb::shop::core::PlaceOrderResp { order_id: order.id }))
    }
}
```

`main!` expands to `fn main()` that builds the runtime and hands
`register_business` to `w17_business::run` with the SHA-256 of the descriptor
set the crate was compiled from: a binary built against an older proto
refuses to serve a newer manifest ("rebuild the crate").

### The context, passed explicitly

`w17_business::ctx(&req)` is the request's context: the caller's metadata,
deadline and transaction. Every call you make is built with
`ctx.request(msg)`, which carries it: the SDK's channels relay the verified
principal from it, send its deadline and its transaction, and **refuse a
request without one** (`FAILED_PRECONDITION`). Helpers that change it return
a new one: `paging::forward(&ctx)`, `principal::act_as(&ctx, …)`,
`distx::begin`, `ctx.without_cancel()`, `ctx.with_timeout(d)`.

The middleware ends a call whose deadline passed (`DEADLINE_EXCEEDED`) and a
call whose caller went away by dropping your handler's future — Rust's
cancellation. A transaction a dropped future held is rolled back; work a
committed transaction owes (events, `on_commit`) runs to its end.

### Composing your own methods

Through `registry.self_channel()`, never by calling your struct:

```rust
let me = CheckoutServiceClient::new(registry.self_channel());
me.clone().place_order(ctx.request(req)).await?;
```

The callee runs with its middleware (its event is emitted) and gets your
context unchanged: inside your `distx::run` it joins your transaction and its
event waits for your commit. A direct call skips the emit, and nothing fails —
exactly the Go rule.

### Errors

Return a `Status`:

- `user_error(code, detail_code, msgid)` refuses with a sentence for a
  person, a builder converted with `.into()` (or `?`): `.param("period", p)` /
  `.params(&[…])` fill the msgid's `{period}` holes after translation,
  `.field("period")` names the request field, `.dev("…")` sets the operator's
  copy (default: the msgid with its params filled in). The status leaves as
  `Svc.Method: <dev>` with a `w17.ErrorDetail` whose message is the sentence
  in the caller's language (see Translations). The same shape as Go's
  `grpcerr.User`, Python's `user_error` and TypeScript's `userError`;
  `for_user`, `for_user_dev` and `for_user_with` are deprecated wrappers
  (removed in 0.4);
- `organization_required()` is the gate's `ORGANIZATION_REQUIRED` refusal, as
  in Go;
- a status a storage or companion call returned goes out unchanged;
- the SDK's errors (`distx::Error`, `principal::NoPrincipalError`, `ConfigError`)
  convert with `?` into `UNKNOWN` with their message, an `on_commit`
  failure (`HookError`) into `INTERNAL`;
- a panic answers `INTERNAL` `"<method>: internal error"` and is reported.

### Translations

A sentence is its English msgid. `user_error` carries it in the
`w17.ErrorDetail` (`msgid`, `params`), and the runtime translates the detail's
`message` into the caller's language (`w17-language`, a tag or an
Accept-Language list) as the status leaves the handler; the status message,
the operator's copy, stays as written. `t(&ctx, msgid, &[("name", v)])`
translates anything else. A language without the sentence falls back to the
default language (`en`), then to the msgid; `{name}` placeholders are filled
in one pass.

The catalogs are the project's gettext `.po` files: the runtime loads every
`*.po` under `<PREFIX>_I18N_DIR` at boot (`cs.po`, `pt_BR.po` serves
`pt-BR`). Without it every sentence renders as its msgid. Fuzzy, obsolete and
untranslated entries are not served. `i18n::register_dir(dir)` (returning
`RegisterDirResult { languages, problems }`), `register_catalog` (its
problems a `CatalogError`), `register`, `set_default_language`,
`default_language` and `reset` are the same calls as in the other SDKs.

In the MF2 translations mode (`(w17.project).translations:
TRANSLATIONS_MF2`) the translations are MessageFormat 2 messages: plurals,
selection, number / currency / date formatting. Each such `.po` has a
compiled `<lang>.mf2.json` beside it (w17ctl writes it), which `register_dir`
serves in its place (`i18n::register_compiled`); the `mf2` module formats it,
byte for byte as the Go and TypeScript runtimes do. `i18n::t_args(&ctx,
msgid, &[("count", Arg::from(3))])` takes typed arguments, formatted and
selected on as what they are.

The sentences reach the catalogs through the extractor, which runs on your
machine (`w17ctl` runs it; the `extract` feature of this crate builds it)
and prints a `w17-i18n-extract/1` catalog, the shape every w17 SDK's
extractor writes:

```
cargo install --locked --git https://github.com/wandering-compiler/sdk --tag rs/v0.1.0 \
  --features extract --bin w17-business-extract w17-business
w17-business-extract --root business/shop-rs > sentences.json
```

It reads the msgid of `user_error` (and the deprecated `for_user*`), `t` and
`i18n::t_args` imported from `w17_business` (or called through it), when it is
a literal, `concat!` of literals or a `const X: &str` of the same directory; a
`user_error` sentence it cannot read is a warning on stderr (`path:line`),
since no catalog can carry it. So is a mismatch between what a call passes
(`.param` / `.params` on `user_error`, the `&[("name", v)]` of `t` /
`t_args`) and the `{placeholder}` names its sentence reads, at the call's
line, as Go's extractor warns (a sentence written in MessageFormat 2 is not
checked). `tests/` is skipped.

### Events

There is nothing to call: the manifest says which methods emit, and the
middleware builds the envelope from the method's request and response
(decoded against the descriptor set) and publishes it to NATS or Redis
Streams after an `OK` answer — or after the root commit when the call ran
inside a transaction, never when it rolled back. That holds for a
transaction another process runs too: a method called with the caller's
`w17-tx-id` (and no transaction of its own process around it) asks the
coordinator's `W17TransactionOutcome` how that transaction ends, and
publishes on its commit. Streaming methods carry no emit, as in Go.

A channel on the NATS transport publishes to Azure Service Bus instead when
the NATS DSN is a Service Bus connection string (`Endpoint=sb://…`): the
channel's topic, the same message Go's `ServiceBusBus` sends (REST API,
Shared Access Signature; see `src/servicebus.rs`).

### Paging

`paging::forward(&ctx)` onto the one storage call that serves the page; the
position it answers with comes back on your method's response headers.

### Configuration

`cfg.str("greeting")?`, `cfg.int("limit")?` (`i64`), `cfg.bool("verbose")?`,
`cfg.secret("api_token")?` (a `Secret` that prints `***`; `.reveal()` reads
it). Secrets resolve through env, `.secrets.age`, `.secrets`
(`W17_SECRETS_MODE`). The age path (`.secrets.age`, `W17_SECRETS_MODE=age`) is
deprecated since w17 0.3 and logs a warning once at boot; w17 0.4 removes it —
secret values come from the console (`w17ctl secrets set`), handed to the
process as env by the deploy's `w17ctl secrets fetch`.

## Egress clients and files: the business companion

With a `companion` section in the manifest, `clients.egress("quotes")?` is
the channel of the project's egress client (`QuotesApiClient::new(…)`) and
`clients.store("app-exports")?` an upload connection's `FileStore`: both are
served by the domain's business companion, the Go process that runs
`sdk/go/lib/egress` and `sdk/go/lib/kvfs` for this tier. One attempt per call
(the companion retries what is safe), never the storage transaction or
paging headers.

```rust
let handle = store.put(&ctx, "app.example.NoteExport.file", bytes).await?;   // or files::Body::stream(s)
let data = store.read(&ctx, &handle).await?;
let info = store.stat(&ctx, &handle).await?;
store.delete(&ctx, &handle).await?;
```

A put streams 64 KiB chunks and commits only on its end marker: a body that
fails (`files::Error::Body`, your own error), a cancelled call or one past its
deadline stores nothing. `files::is_not_found(&status)` is Go's
`errors.Is(err, kvfs.ErrNotFound)`; `egress::error_info(&status)` reads the
`google.rpc.ErrorInfo` an egress failure carries, `egress::upstream_status`
the upstream's HTTP status in it. Egress hooks are Go
functions: a client that needs one stays on a Go tier.

### Store aliases

With a `companion.stores` section (`"stores"` in `requires`), the aliases the
tier may open are served by the companion over `w17.common.stores.W17Stores`:

```rust
let invoices = clients.object_alias("invoices")?;
let handle = invoices.put_field(&ctx, "app.billing.Invoice.pdf", bytes).await?; // by the field's placement
let report = invoices.put(&ctx, "2026/12/report.pdf", bytes).await?;             // by name, under the alias path
let data = invoices.read(&ctx, &handle).await?;                                  // or open / stat / delete

let rates = clients.kv_alias("rates")?;
rates.set(&ctx, "eur", "1.08", SetOptions::ttl(Duration::from_secs(60))).await?; // its own expiry
rates.set(&ctx, "usd", "1.17", SetOptions::default()).await?;                     // the alias's default_ttl
rates.set(&ctx, "chf", "0.94", SetOptions::no_expiry()).await?;                   // kept forever
let eur: Option<Vec<u8>> = rates.get(&ctx, "eur").await?;
rates.delete(&ctx, "eur").await?;
```

`SetOptions` (`w17_business::stores::SetOptions`) has two fields, `ttl` and
`no_expiry`; with neither the key gets the alias's `default_ttl`, and the
companion answers `TTL_REQUIRED` when the alias has none.

A write on an alias this tier only reads, a ttl together with `no_expiry`, a
zero ttl, an object name or handle with a backslash or a control character,
or an object alias opened as KV (and the reverse) is refused before anything
is sent. `stores::is_not_found(&status)` is the companion's `NOT_FOUND`.

## Moving to 0.3

0.3 is the one release where the Rust API breaks before 1.0:

- `BootError` has a private field: `BootError::new("…")`, `e.message()`;
  `ConfigError` likewise reads with `e.message()`;
- `on_commit` fails with a `HookError` (`Failed` / `Panicked`, converting into
  `INTERNAL` with `?`), `i18n::register_catalog` with a `CatalogError`,
  `observability::init` with an `InitError`; `i18n::register_dir` returns a
  `RegisterDirResult`;
- public enums (`distx::Error`, `CtxError`, `Outcome`, `files::Error`,
  `files::Body`, `HookError`) and the structs the SDK fills in (`ErrorInfo`,
  `FileInfo`, …) are `#[non_exhaustive]`: a `match` needs a `_` arm;
- the runtime's internals are no longer public (`txscope`, `events`,
  `servicebus`, `tlsconfig`, `manifest`, `i18n::t_in`,
  `errors::status_details`, the runtime's and the secrets resolver's helpers).

Deprecated, removed in 0.4: `for_user`, `for_user_dev`, `for_user_with`
(→ `user_error`), `distx::Coordinator` (→ `TxCoordinator`),
`principal::NoPrincipal` (→ `NoPrincipalError`),
`principal::set_auth_resp_type` (→ `set_auth_resp_types`).

## API

| | |
|---|---|
| `ctx(&req)`, `Ctx::{request, incoming, outgoing, with_outgoing, with_timeout, without_cancel, err, is_done, done}` | the context |
| `principal::{user_id, envelope, scope, label, device_id, data_scope, principal_kind, scheduled, act_as, forward_to_outgoing}` | the verified caller; `scheduled` is a scheduled run of a CLI command (no user, the run's range) |
| `paging::forward` | paging, by hand |
| `distx::{run, begin, begin_request, TxCoordinator, TxHandle, Error, Isolation, Outcome}`, `BeginRequest::{with_tx_timeout, with_isolation}`, `on_commit` | transactions |
| `Clients::{storage, distributed_transaction, egress, store, object_alias, kv_alias}` | the channels |
| `Registry::{register, self_channel, register_shutdown}` | serving |
| `user_error`, `UserError`, `organization_required`, `error_detail`, `egress::{error_info, upstream_status}` | errors |
| `t`, `i18n::{language, register, register_catalog, register_dir, set_default_language, default_language, reset}` | translations |
| `Config`, `Secret` | configuration |

Health (`grpc.health.v1`), reflection (`<PREFIX>_GRPC_REFLECTION=1`), internal
TLS (`W17_INTERNAL_TLS*`), Sentry (`W17_SENTRY_DSN`) and OpenTelemetry are the
runtime's, read from the same variables as the Go tier.

A tier generated at w17 0.3 or later (codegen's 0.3 manifest contract:
`format` 2 with `requires` / `env_legacy`, or without a companion —
`Manifest::contract_03`) runs without OpenTelemetry: no tracer or meter
provider, propagator or exporter is built or installed (the OpenTelemetry
crates stay dependencies — the API's no-op globals cost nothing — so a 0.2
tier's build does not change; no cargo feature is needed to pick a mode), the
`OTEL_*` / `W17_OTEL_*` variables below are ignored (said once at boot), and
its traces and metrics are the system events below, which the domain's
telemetry subscriber exports (OTLP, Prometheus). Sentry stays. A tier
generated before 0.3 keeps OpenTelemetry exactly as follows
(`observability::init`; `init_with(…, false)` is the 0.3 path).

OpenTelemetry exports traces and pushes metrics (every
`OTEL_METRIC_EXPORT_INTERVAL`, default 60 s — a cloud's backend has no
`/metrics` to scrape) to one of two destinations:

- `W17_OTEL_ENDPOINT` (or an `OTEL_EXPORTER_OTLP_ENDPOINT` with no scheme):
  `host:port` of an OTLP/gRPC collector, TLS from `W17_OTEL_TLS` or the
  internal mesh;
- the standard variables a cloud's agent or a collector sidecar injects: an
  `OTEL_EXPORTER_OTLP_ENDPOINT` that is a URL, or a per-signal
  `OTEL_EXPORTER_OTLP_{TRACES,METRICS}_ENDPOINT`, over
  `OTEL_EXPORTER_OTLP_PROTOCOL` (`http/protobuf`, the default, or `grpc`; any
  other value fails the boot), with `OTEL_EXPORTER_OTLP_HEADERS` (a backend's
  key), `OTEL_EXPORTER_OTLP_TIMEOUT` / `_COMPRESSION` and
  `OTEL_EXPORTER_OTLP_CERTIFICATE` / `_CLIENT_CERTIFICATE` / `_CLIENT_KEY`.

`OTEL_TRACES_EXPORTER=none` / `OTEL_METRICS_EXPORTER=none` switches one signal
off; `OTEL_SERVICE_NAME` overrides the service name. On SIGTERM the tier drains under ONE budget, `max(30 s,
shutdown_timeout_seconds)`: NOT_SERVING, the in-flight calls finish, the ones
still running are cancelled, the work committed transactions owe, the
shutdown hooks, the system events still queued and the bus close, each
bounded by what is left.

### System events

Every call the tier serves over the wire is one `w17.sysevents.SystemEvent`
(origin `business`), exactly as Go's recorder (`go/lib/sysevents`) writes it:
type id (FNV-1a 64 of `/pkg.Service/Method`), the request and response
frames of a unary call (the response only on `OK`), a stream's message counts
(`KIND_STREAM`, no bodies), the code and status message the caller read, the
timing, the trace context — the caller's `traceparent` as the parent, else a
new trace; a new span per call, which the handler's own calls carry as their
parent (`sysevents::trace_from_ctx`) — and the incoming metadata filtered as
an event envelope's (no credentials, no transaction keys). The middleware
only queues references (one queue per process); a background writer batches
the events into `SystemEvents` and writes them to the events section's broker
(NATS or Service Bus, else Redis Streams) on its own connection: channel
`w17-system`, topic `sysevents.<service>` (the manifest's optional
`system_events.service`, else the bundle), kept 24 h, stamped with the
domain. Without a broker DSN, or with `W17_SYSEVENTS=off`, nothing is
recorded (said once in the log). `W17_SYSEVENTS_OVERLOAD` (`drop`, the
default, or `slow`: `RESOURCE_EXHAUSTED` after 50 ms at a full queue, before
the handler runs), `_HARD_MAX` (65536), `_START_THROTTLE` (half of it),
`_BATCH_BYTES` (256 KiB), `_BATCH_WAIT` (a Go duration, `1s`) and `_QUEUES`
(1) are read as Go reads them; the drain writes what is queued.

Besides the calls, the recorder writes the process's in-process metrics
(`w17_business::metrics::default_registry()`: counters, histograms with Go's
`DURATION_BOUNDS`, gauges; the recorder's own `w17.sysevents.enqueued` /
`dropped` / `batches` / `write_failures`, each with `service`) as one
cumulative `KIND_METRICS` snapshot every `W17_SYSEVENTS_METRICS_INTERVAL`
(`15s`; `off` writes none) and once more at the drain — never sampled out by
the overload rule — and each call through the business companion (an egress
client, a file store) as a `KIND_CLIENT` event: a child span of the call that
made it, its peer the egress client's or the upload connection's name, its
code (read from the trailers; `CANCELLED` when the reader drops the stream
first), its upstream HTTP status when the error carries one; the companion
receives that span as its `traceparent`. `sysevents::start_outbound(&ctx,
peer, OutboundOptions { .. })` records any other outbound call the same way.
Every batch carries `W17_ENV` and `W17_SERVICE_VERSION`. Before 0.3, the
registry is also mirrored onto the OpenTelemetry meter provider while metrics
are pushed.

### Load reporting

When `W17_LOAD_DSN` names a NATS server (`nats://`, `tls://`; the stack's
NATS on swarm, its token as the user part), the tier reports its container's
load every second, as every Go binary does (sdk/go's `lib/loadstat`): CPU
over the cgroup's quota, memory over its limit, the root filesystem's use,
put in the JetStream key-value bucket `w17_load` under
`<bundle>.<host name>`, where it lives 10 s. The Go binaries read it: an
adaptive limit whose target is this tier backs off while its busiest share
(CPU or memory) is over 0.9. Nothing to write — the runtime starts the
reporter (`w17_business::loadstat`) at boot and stops it at the drain; unset
or empty, nothing is reported. A store that is not up yet is retried (1 s
doubling to 30 s, logged once); a failed report is logged once per streak. A
cloud provider's metric service (`cloudwatch://`, `gcm://`, `azmon://`, what
the cloud targets set) is reported to by the Go binaries only: the tier logs
that its load is not reported and runs on. The handlers get no view of the
other services' load, as a Go handler gets none. The JSON, the key and the
pressure are the shared vectors' (`testdata/loadstat`), byte for byte Go's.

## Tests

```
make test-rs-business     # rustfmt, clippy, cargo test, cargo audit
make conformance-rs       # the Go conformance harness against tests/conformance/service
make check-rs-descriptors # src/sdk_descriptors.binpb is what `make rs-descriptors` writes
```
