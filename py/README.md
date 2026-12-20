# w17 business SDK for Python

`w17_business` serves a domain's business tier written in Python. Codegen
writes no Python for it: it writes `descriptors.binpb` (the domain's protos,
compiled) and `w17-business.json` (the manifest: config keys, storage
services, events). The SDK builds the services from them at boot and applies
what sdk/go's generated wrappers do as middleware: header forwarding,
distributed transactions, events after commit, `w17.ErrorDetail` errors.

asyncio only, Python 3.13, on grpclib.

```
pip install "git+https://github.com/wandering-compiler/sdk@py/<version>#subdirectory=py"
python -m w17_business serve --manifest w17-business.json --project-root .
python -m w17_business health --manifest w17-business.json   # container HEALTHCHECK
```

## What you write

The manifest's `register.module` (`<package>.w17`) defines one function, and
your handler classes name their methods **exactly** as the RPCs:

```python
from w17_business import Code, distx, on_commit, paging, principal, user_error

class CheckoutService:
    def __init__(self, cfg, registry, clients):
        self.orders = clients.service("shop.core.OrderMutation")
        self.tx = clients.distributed_transaction()
        self.me = registry          # compose through registry.self(...)
        self.M = registry.pool.message

    async def PlaceOrder(self, ctx, req):
        uid = principal.user_id(ctx)
        async def work(tx_ctx):
            order = await self.orders.CreateOrder(tx_ctx, self.M("shop.core.CreateOrderReq")(user_id=uid))
            await on_commit(tx_ctx, lambda: send_mail(order))   # never for a rollback
            return self.M("shop.core.PlaceOrderResp")(order_id=order.id)
        return await distx.run(ctx, self.tx, distx.begin_request(connection_name="shop-postgres"), work)  # the connection, by its lock name

def register_business(cfg, registry, clients):
    registry.register("shop.core.CheckoutService", CheckoutService(cfg, registry, clients))
```

- **The context is explicit.** Every handler gets `ctx` first and passes it
  to every call. It carries the incoming metadata, the deadline and the open
  transaction. Helpers return a new context (`paging.forward`,
  `principal.act_as`, `distx.begin`); none changes the one it was given.
- **Compose through `registry.self(Service)`.** A direct call on your class
  skips the method's event, and nothing fails — the Go rule. As in Go it is a
  direct call: the callee gets your ctx unchanged (incoming metadata, the
  open transaction it joins, whatever you put on it). Pass a
  `paging.forward(ctx)` only to the storage call that returns the page, never
  to `self`; and `act_as` on a ctx passed to `self` is not seen by the
  callee's principal readers (it sets the outgoing side), as in Go.
- **Work after a commit outlives the request.** Events and `on_commit` hooks
  of a committed transaction run to their end even when the client hangs up;
  the drain waits for them.
- **Streams:** a server-streaming handler is an async generator; a
  client-streaming one takes an async iterator of requests.
- The boot refuses a handler that lacks a method of its service, a service
  the manifest does not list, and a plugin hook bound to a method with no
  handler.

## Egress clients and files: the business companion

A Go business tier calls the project's egress clients (`proto/clients/<name>/`)
and the domain's upload file stores in-process. A Python tier reaches the same
Go code through the **business companion**, a Go process codegen generates
beside it (its own container, or folded into the domain's composed binary);
the manifest's `companion` section (format 2) says where it is
(`companion.address_env`, default `companion.default_address`) and what it
serves:

```python
from grpclib.exceptions import GRPCError
from w17_business import egress

class ExportService:
    def __init__(self, cfg, registry, clients):
        self.quotes = clients.egress("quotes")          # the client's own gRPC service
        self.exports = clients.store("shop-exports")     # a FileStore
        self.M = registry.pool.message

    async def Export(self, ctx, req):
        try:
            quote = await self.quotes.GetQuote(ctx, self.M("clients.quotes.GetQuoteRequest")(id=req.id))
        except GRPCError as e:
            info = egress.error_info(e)  # ErrorInfo(domain="quotes", reason="UPSTREAM_HTTP_404", metadata={...})
            raise                        # unchanged, as a Go handler returning err
        handle = await self.exports.put(ctx, "shop.core.OrderExport.file", render(quote))
        ...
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
  unambiguous; `body` bytes-like or an (async) iterable of bytes, sent in 64 KiB
  chunks, capped by the field's `max_size_bytes`) and returns the handle — the
  column's value, byte for byte what Go's `kvfs.Put` returns; `open` streams an
  object, `read` returns it whole, `stat` gives `FileInfo(size, mod_time)`,
  `delete` removes one (only on a connection this tier writes; one the gateway
  writes is read-only). `files.is_not_found(err)` is Go's
  `errors.Is(err, kvfs.ErrNotFound)`. A `put` stores nothing unless its body
  is read to the end: a body that raises (its error comes back unchanged), a
  cancelled call or one past its deadline leaves no object behind. A body
  that stalls holds the call until its deadline, as in Go — give a `put` of a
  slow source one. A file is not part of a storage transaction, as in Go:
  delete what you stored when the unit of work fails.
- The companion has a connection of its own: one attempt per call (no retries —
  the egress runtime already retried, and a `put` stream cannot be replayed),
  the principal, trace context, labels and deadline relayed as on a storage
  call, and never `w17-tx-id`, `w17-conn-id` or `x-w17-paging-*`.

## Translated sentences

A refusal's sentence is a **msgid**: the English source text, with
`{placeholder}` tokens for values. It is translated into the caller's language
the way a Go handler's is:

```python
from w17_business import Code, t, user_error

raise user_error(Code.FAILED_PRECONDITION, "SUBSCRIPTION_INACTIVE",
                 "This subscription is not active.")
raise user_error(Code.FAILED_PRECONDITION, "PERIOD_LOCKED",
                 "Period {period} is already locked.", params={"period": plan.period},
                 field="period", dev=f"period {plan.period} locked by close {close_id}")
label = t(ctx, "Monthly plan")
```

`user_error(code, detail_code, msgid, *, params=None, field="", dev=None)` is
the one shape every w17 SDK has (Go `grpcerr.User`, TypeScript `userError`,
Rust `user_error`): `dev`, the operator's copy, defaults to the msgid with its
params filled in; the runtime prefixes it with the method being served.

- The language is the request's `w17-language` metadata (its last non-empty
  value), which the gateway fills from `Accept-Language`: an exact tag, else
  the list in q order, each tag matched exactly and then by its base language
  (`cs-CZ` → `cs`). A message the catalog lacks falls back to the default
  language's (`en`), then to the msgid itself.
- The `w17.ErrorDetail` carries `msgid` and `params` besides `message`; the
  runtime sets `message` to the translation when the error leaves the handler.
  The status message (`dev`, the operator's copy) is never translated.
- Catalogs are gettext `.po` files, one per language (`cs.po`; `pt_BR.po`
  serves `pt-BR`): the runtime loads every `*.po` under `<PREFIX>_I18N_DIR` at
  boot (`i18n.register_dir(path)` → `RegisterDirResult(languages, problems)`).
  Without it every sentence renders as its msgid. Fuzzy, obsolete and empty
  entries are not served; a catalog's problems are logged, not fatal.
- In the MF2 translations mode (`(w17.project).translations:
  TRANSLATIONS_MF2`) the catalogs' translations are MessageFormat 2 messages:
  plurals, selection, number / currency / date formatting. Each such `.po`
  has a compiled `<lang>.mf2.json` beside it (w17ctl writes it), which
  `register_dir` serves in its place (`i18n.register_compiled(lang, data)`);
  `w17_business.mf2` formats it, byte for byte as the Go and TypeScript
  runtimes do. `i18n.t_args(ctx, msgid, args)` takes typed arguments (`int`,
  `float`, `Decimal`, `datetime`, `mf2.Money`), formatted and selected on as
  what they are.
- `python -m w17_business extract --root . handlers/` prints the sentences the
  code raises as a `w17-i18n-extract/1` catalog (the shape every w17 SDK's
  extractor writes, locations relative to `--root`) and warns on stderr about
  each `user_error` (or deprecated `for_user` / `for_user_with`) whose sentence is not a constant: a string
  literal, a concatenation of them, or a module-level string constant of the
  same directory. It reads `i18n.t_args` as it reads `t`, and holds what a
  `user_error` / `t` / `t_args` call passes (a dict literal) to the
  `{placeholder}` names its sentence reads: each placeholder nothing passes,
  and each value no placeholder reads, is a warning at the call's line, as Go's
  extractor warns (a sentence written in MessageFormat 2 is not checked). It
  runs locally and reads the code with `ast` only.

## API

| | |
|---|---|
| `Context`, `Metadata`, `background()` | the immutable request context; `ctx.is_done()`, `ctx.err()` → `CtxError.CANCELED` / `DEADLINE_EXCEEDED` (equal to Go's spellings) or `None` |
| `principal.user_id / envelope / scope / label / device_id / data_scope / principal_kind / scheduled` | the verified caller, fail-closed (`NoPrincipalError`); `scheduled` is a scheduled run of a CLI command (no user, the run's range); without a `dst` the envelope is read through every realm's `AuthResp` (`principal.set_auth_resp_types`, set at boot) |
| `principal.forward_to_outgoing(ctx)`, `principal.act_as(ctx, user, scopes)` | the relay (every storage call applies it) and acting as someone |
| `paging.forward(ctx)` | the incoming page, onto the calls you pass it to only; the page position the call answers with (`x-w17-paging-next` / `-prev` / `-total`) comes back as your method's response headers, so the gateway builds the next and previous cursor without your code knowing the sort |
| `distx.run(ctx, client, req, fn)`, `distx.begin(ctx, client, req)` → `TxHandle.commit/rollback`; `distx.begin_request(connection_name=, tx_timeout_ms=, isolation=)` | transactions; nested ones join |
| `distx.RollbackOnlyError`, `NestedMismatchError`, `HandleFinishedError`, `CommitOutcomeUnknownError` | Go's four transaction errors |
| `on_commit(ctx, fn)` → `Outcome` | run after the root commit, never on rollback, at once outside a transaction |
| `user_error(code, detail_code, msgid, *, params, field, dev)`, `organization_required(dev=None)`, `Code` | a status with a `w17.ErrorDetail`, its sentence translated for the caller (above) |
| `t(ctx, msgid, params=None)` | a sentence in the caller's language |
| `Config.str / int / bool / secret` | the manifest's keys; `Secret` prints `***` |
| `Clients.service(name)`, `Clients.distributed_transaction()` | storage clients (retry on UNAVAILABLE, keepalive, internal TLS) |
| `Clients.egress(name)`, `Clients.store(connection)` → `FileStore.put / open / read / stat / delete` | the companion's egress clients and file stores (above) |
| `egress.error_info(err)` → `ErrorInfo(domain, reason, metadata)` or `None`, `egress.upstream_status(err)` → the upstream's HTTP status or `None`, `files.is_not_found(err)` | reading a companion error |
| `Registry.register / self / register_shutdown`, `Registry.pool.message(name)` | serving, composing, drain hooks, message classes |

Deprecated in 0.3, removed in 0.4 (each warns with `DeprecationWarning`
naming its replacement): `for_user` / `for_user_with` → `user_error`;
`Status` → `Code`; `Context.done()` → `is_done()`; `i18n.load_dir` →
`register_dir`; `principal.set_auth_resp_type` → `set_auth_resp_types`;
`principal.ErrNoPrincipal` → `NoPrincipalError`; positional
`distx.begin_request(...)` → keywords; the attribute form `clients.OrderQuery`
→ `clients.service("OrderQuery")`. Internal since 0.3 (no alias): the
`txscope` module (its `Outcome` is `distx.Outcome`), the event publishers,
`distx`'s timing constants, `i18n.parse_po`, `paging.relay_position`.

Environment read by the runtime itself, as the Go runtime reads it:
`W17_INTERNAL_TLS` (`_CERT`, `_KEY`, `_CA`, `_CLIENT_CA`), `W17_SENTRY_DSN`,
`W17_OTEL_ENDPOINT`, `W17_OTEL_TLS`, `W17_ENV`, `W17_SERVICE_VERSION`,
`W17_SECRETS_MODE`, `W17_SECRETS_AGE_KEY(_FILE)` (the age path — `.secrets.age`,
`W17_SECRETS_MODE=age` — is deprecated since w17 0.3 and logs a warning once
at boot; w17 0.4 removes it: secret values come from the console, set with
`w17ctl secrets set` and handed to the process as env by `w17ctl secrets fetch`).

A tier generated at w17 0.3 or later (codegen's 0.3 manifest contract:
`format` 2 with `requires` / `env_legacy`, or without a companion) runs
without OpenTelemetry: no OpenTelemetry module is even imported, the
`OTEL_*` / `W17_OTEL_*` variables below are ignored (said once at boot), and
its traces and metrics are the system events below, which the domain's
telemetry subscriber exports (OTLP, Prometheus). Sentry stays. A tier
generated before 0.3 keeps OpenTelemetry exactly as follows (the packages stay
dependencies of `w17-business`, so its install does not change).

Telemetry goes to one of two shapes of destination. w17's own is
`W17_OTEL_ENDPOINT` (or an `OTEL_EXPORTER_OTLP_ENDPOINT` without a scheme):
`host:port` of an OTLP/gRPC collector, TLS from `W17_OTEL_TLS` or the internal
mesh. The standard one is what a cloud's agent injects: an
`OTEL_EXPORTER_OTLP_ENDPOINT` URL or a per-signal
`OTEL_EXPORTER_OTLP_{TRACES,METRICS,LOGS}_ENDPOINT`, over
`OTEL_EXPORTER_OTLP_PROTOCOL` `http/protobuf` (the default) or `grpc` (any
other value refuses the boot); OpenTelemetry itself reads the endpoints,
`OTEL_EXPORTER_OTLP_HEADERS`, certificates and plaintext for `http://` from
the process environment. Either way traces and metrics are pushed — metrics
every `OTEL_METRIC_EXPORT_INTERVAL` ms (60 s) through the global meter
provider, since a cloud's backend has no `/metrics` to scrape.
`OTEL_TRACES_EXPORTER=none` / `OTEL_METRICS_EXPORTER=none` switch one signal
off; `OTEL_SERVICE_NAME` overrides the service name.

System events: every call the tier serves (unary or streaming) becomes one
`w17.sysevents.SystemEvent`, written in batches to the domain's broker —
channel `w17-system`, topic `sysevents.<service>` — exactly as sdk/go's
recorder writes them, for sdk/go's subscriber (telemetry, marketing, audit).
The broker is the one the manifest's `events` section names (its own
connection); the service is the manifest's `system_events.service`, else the
bundle. The call only queues references; the background writer serializes,
filters the metadata as an event envelope's and batches. Knobs, as Go's:
`W17_SYSEVENTS` (`off` turns it off), `W17_SYSEVENTS_OVERLOAD` (`drop`, the
default, or `slow`: wait up to 50 ms for room, then `RESOURCE_EXHAUSTED`),
`W17_SYSEVENTS_HARD_MAX` (65536), `W17_SYSEVENTS_START_THROTTLE` (half of it),
`W17_SYSEVENTS_BATCH_BYTES` (256 KiB), `W17_SYSEVENTS_BATCH_WAIT` (`1s`),
`W17_SYSEVENTS_QUEUES` (1). A call continues an incoming `traceparent` (or
starts a trace); `sysevents.trace_from_context(ctx)` is its trace, and its
storage calls carry its span as their parent. The drain writes what is queued
before the buses close.

Besides the calls, the recorder writes the process's in-process metrics
(`w17_business.metrics.DEFAULT`: counters, histograms and gauges; the
recorder's own `w17.sysevents.enqueued` / `dropped` / `batches` /
`write_failures`, each with `service`) as one cumulative `KIND_METRICS`
snapshot every `W17_SYSEVENTS_METRICS_INTERVAL` (`15s`; `off` turns it off)
and once more at the drain — never sampled out by the overload rule — and
each call through the business companion (an egress client, a file store) as
a `KIND_CLIENT` event: a child span of the call that made it, its peer the
egress client's or the upload connection's name, its code, its upstream HTTP
status when the error carries one; the companion receives that span as its
`traceparent`. `sysevents.start_outbound(ctx, peer, ...)` records any other
outbound call the same way. Every batch carries `W17_ENV` and
`W17_SERVICE_VERSION`. Before 0.3, the registry is also mirrored onto the
OpenTelemetry meter provider when metrics are pushed.

## Load reporting

When `W17_LOAD_DSN` names a NATS server (`nats://`, `tls://`; the stack's
NATS on swarm, its token as the user part), the tier reports its container's
load every second, as every Go binary does (sdk/go's `lib/loadstat`): CPU
over the cgroup's quota, memory over its limit, the root filesystem's use,
put in the JetStream key-value bucket `w17_load` under
`<bundle>.<host name>`, where it lives 10 s. The Go binaries read it: an
adaptive limit whose target is this tier backs off while its busiest share
(CPU or memory) is over 0.9. Nothing to write — the runtime starts the
reporter (`w17_business.loadstat`) at boot and stops it at the drain; unset
or empty, nothing is reported. A store that is not up yet is retried (1 s
doubling to 30 s, logged once); a failed report is logged once per streak. A
cloud provider's metric service (`cloudwatch://`, `gcm://`, `azmon://`, what
the cloud targets set) is reported to by the Go binaries only: the tier logs
that its load is not reported and runs on. The handlers get no view of the
other services' load, as a Go handler gets none. The JSON, the key and the
pressure are the shared vectors' (`testdata/loadstat`), byte for byte Go's.

## Tests

- `make test-py` — unit tests (pytest, in Docker).
- `make conformance-py` — the Go harness in `tests/conformance/` (real storage with
  the transaction coordinator over SQLite, embedded NATS, sdk/go's
  subscriber, the business companion in front of a fake third-party API and
  temp-dir file stores) against the suite's fixed service implemented with
  this SDK.
