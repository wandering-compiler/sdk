# Server startup and lifecycle

How a generated service process starts, serves and stops on the Go SDK: the
component supervisor, the gRPC server and its interceptor chain, bounded stops,
health, internal-mesh TLS, observability bootstrap and the in-process gRPC bridge.
Packages: `go/service/bootstrap`, `go/service/runtime`, `go/service/internal/server`,
`go/service/inprocgrpc`, `go/service/healthcheck`, `go/lib/grpcserver`,
`go/lib/grpcclient` (internal-mesh TLS and dial defaults only), `go/core/lifecycle`,
`go/core/healthz`, `go/core/observx`, `go/lib/redact`, `go/lib/privatesurface`,
`go/service/bizcompanion` (its process shape only).

## Process shape

```
main
 └─ bootstrap.Run / RunGraceful(parent ctx, observx.Config, [resources], components...)
     ├─ observx.MustInit            (once per process; error → Run returns it, nothing started)
     ├─ SIGINT / SIGTERM / SIGHUP → cancel shared ctx; a second one during the drain → exit status 1
     ├─ goroutine per Component  ── first to return cancels shared ctx
     │    └─ runtime.GRPCComponent → internal/server.Run
     │          listen → grpc.NewServer(opts) → RegisterServices → reflection (guarded, S10)? → health
     │          serve … ctx.Done → health NOT_SERVING → lifecycle.StopGRPC(bounded) → OnShutdown (cfg.Shutdowns, 30s) → nil
     ├─ wait for every component      ┐ bounded together by W17_SHUTDOWN_DEADLINE_SECONDS (20s)
     ├─ resources[i](ctx: deadline − margin) ┘ (RunGraceful only, in order; errors reported)
     └─ observx.Shutdown(5s)
```

gRPC server options built by `runtime.GRPCComponent`, in order:

1. `grpc.StatsHandler(otelgrpc.NewServerHandler())` — per-RPC server span, outside every interceptor.
2. `grpc.KeepaliveEnforcementPolicy{MinTime: 10s, PermitWithoutStream: true}`.
3. `grpc.KeepaliveParams{Time: 30s, Timeout: 10s}`.
4. `grpcserver.TLSServerOption` from the process environment, when the internal-TLS switch is on (S17).
5. `grpc.UnaryInterceptor(recovery)` and `grpc.StreamInterceptor(recoveryStream)` — grpc-go's singular
   interceptor slot, which it always runs ahead of every chained interceptor, so recovery is outermost.
   Recovery also gives each request its own error-tracker scope (S8, S20). On a tier it adopts the
   caller's metadata as trusted (the incoming Meta) and empties grpc-go's raw side; with
   `cfg.PublicEdge` it adopts nothing (S8.7).
6. `grpc.ChainUnaryInterceptor(cfg.UnaryInterceptors...)` — when the slice is non-empty.
7. `cfg.ServerOptions...` — appended last; a singular interceptor option here is refused at start.

## Features

| ID | Feature | Code |
|---|---|---|
| S1 | Component supervisor | `go/service/bootstrap/bootstrap.go` — `Run`, `Func`, `Component` |
| S2 | OS signal handling | `go/service/bootstrap/bootstrap.go` — `RunGraceful` |
| S3 | Component panic containment | `go/service/bootstrap/bootstrap.go` — `RunGraceful` |
| S4 | Ordered resource teardown | `go/service/bootstrap/bootstrap.go` — `RunGraceful` |
| S5 | gRPC service component | `go/service/runtime/runtime.go` — `GRPCComponent`, `Serve`, `Config` |
| S6 | Interceptor and server-option order | `go/service/runtime/runtime.go` — `GRPCComponent` |
| S7 | Keepalive pairing | `go/service/runtime/runtime.go` — `GRPCComponent`; `go/lib/grpcclient/grpcclient.go` — `Dial` |
| S8 | gRPC panic recovery interceptors | `go/service/runtime/recover.go` |
| S9 | gRPC server lifecycle | `go/service/internal/server/server.go` — `Run` |
| S10 | Server reflection | `go/service/internal/server/server.go` — `Run` |
| S11 | gRPC health service | `go/service/internal/server/server.go` — `DefaultHealthServer` |
| S12 | Bounded gRPC stop | `go/core/lifecycle/lifecycle.go` — `StopGRPC` |
| S13 | Bounded HTTP stop and drain signal | `go/core/lifecycle/lifecycle.go` — `BindHTTP`, `HTTPStopper`, `Draining`, `WithDrain` |
| S14 | Shutdown timeout from the environment | `go/core/lifecycle/lifecycle.go` — `ShutdownTimeoutFromEnv` |
| S15 | HTTP liveness endpoint | `go/core/healthz/healthz.go` |
| S16 | `health` subcommand | `go/service/healthcheck/healthcheck.go` — `Run`, `Dispatch`, `Options` |
| S17 | Internal-mesh TLS, server side | `go/lib/grpcserver/grpcserver.go` — `TLSServerOption` |
| S18 | Internal-mesh TLS, client side, and dial defaults | `go/lib/grpcclient/grpcclient.go` — `Dial`, `TLSDialOption`, `InternalTLSEnabled` |
| S19 | Observability bootstrap | `go/core/observx/observx.go` — `MustInit`, `Shutdown`, `Tracer` |
| S20 | Error, event and refusal reporting | `go/core/observx/observx.go` — `ReportError`, `ReportEvent`, `ReportRefusal`; `go/core/observx/requestdata.go` — `WithRequest` |
| S21 | In-process gRPC bridge | `go/service/inprocgrpc/inprocgrpc.go` — `New`, `Conn`, `Invoke`, `NewStream` |
| S22 | Redacted records | `go/lib/redact/redact.go` — `Register`, `Set.Append` |
| S23 | Private surfaces | `go/lib/privatesurface/privatesurface.go` — `ServerTLS`, `ClientTLS`, `SelfTLS`, `ProxyID`, `Caller`, `Admit`, `Forwarded`, `ToBackend`, `Dial` |
| S24 | Business companion process | `go/service/bizcompanion/main.go` — `Main`, `Component`, `ListenAddr`, `ServiceName` |

## S1. Component supervisor

**Code.** `go/service/bootstrap/bootstrap.go` — `Run`, `Func`, `Component`

**Purpose.** Runs N long-lived components (gRPC server, HTTP server, subscriber loop)
concurrently on one shared context. The first to return, for any reason, stops the rest.

**Configuration.**

| Setting | Default | Invalid or edge values |
|---|---|---|
| `parent context.Context` | — | cancelling it stops every component |
| `obs observx.Config` | see S19 | an init error is returned before any component starts |
| `comps ...Component` | — | zero components → returns `nil` at once |
| `W17_SHUTDOWN_DEADLINE_SECONDS` (environment, `bootstrap.EnvShutdownDeadline`) | 20s (`bootstrap.DefaultShutdownDeadline`) | read once at start; `0` or negative → no bound; not a whole number → logged, default applies |

**Shares.** Process-global observability state (S19). The shared context is the parent of
every component's context.

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| S1.1 | Every component MUST run on the same context, each in its own goroutine. | `TestRun_CtxCancel_StopsAllComponents` |
| S1.2 | Cancelling `parent` MUST make every component return; Run returns `nil` when every component returned `nil`. | `TestRun_CtxCancel_StopsAllComponents` |
| S1.3 | When one component returns an error, the shared context MUST be cancelled, siblings drain, and Run returns the first non-nil error. | `TestRun_ComponentError_DrainsSiblingAndReturnsErr` |
| S1.4 | A component that returns `nil` early MUST also cancel its siblings. | `TestRun_CleanEarlyReturnCancelsSiblings` |
| S1.5 | Run MUST NOT return while any component goroutine is still running, except when the shutdown deadline (S1.9) has passed. | covered implicitly by the tests above; `TestRun_ShutdownDeadlineZeroIsUnbounded` |
| S1.6 | Observability MUST be flushed, bounded at 5s, after components and resources finish, including when a component failed at boot. | `TestRun_ObservabilityReleasedAfterComponentsFinish`, `TestRun_ObservabilityFlushIsBoundedAtFiveSeconds` |
| S1.7 | With no components, Run MUST return `nil` at once. | `TestRun_NoComponents_ReturnsNil` |
| S1.8 | Error reporting MUST NOT deadlock: each component reports at most once into a buffer sized to the component count. | `TestRun_EveryComponentFailingAtOnceDoesNotDeadlock` |
| S1.9 | From the moment shutdown starts (the shared context is cancelled for any reason), the component drain and the resource teardown together MUST finish within the shutdown deadline; on overrun Run returns an error naming `W17_SHUTDOWN_DEADLINE_SECONDS` without waiting for the components, the error is reported through `observx.ReportError`, and the teardown context is cancelled. | `TestRun_ShutdownDeadlineBoundsAStuckComponent`, `TestRunGraceful_ShutdownDeadlineBoundsResourceTeardown` |
| S1.10 | On overrun, a component error reported before the deadline MUST be returned together with the deadline error. | `TestRun_ShutdownDeadlineKeepsTheComponentError` |
| S1.11 | A deadline of `0` MUST remove the bound; an unparseable value MUST be logged and the default applied. | `TestRun_ShutdownDeadlineZeroIsUnbounded`, `TestShutdownDeadline_UnparseableIsLoggedAndDefaulted` |
| S1.12 | The default deadline plus the 5s observability flush MUST end before a 30s orchestrator grace period. | `TestDefaultShutdownDeadline_FitsTheCommonGracePeriod` |
| S1.13 | `bootstrap.TeardownDeadline(ctx)` MUST give a component the instant its supervisor gives up on the shutdown (the moment the shared context was cancelled plus the deadline), so the component can bound its own teardown by it; outside a supervisor, or with the deadline switched off, it reports none. | `TestGRPCComponent_ShutdownHooksEndBeforeTheSupervisorsDeadline` |

**Deliberate limits.**
- "First exit stops all": a component with nothing to do must block on `<-ctx.Done()` rather than return.
- No restart policy.
- Every component must return once its context is cancelled; the supervisor waits for all of them until the shutdown deadline, and not after it.
- After a deadline overrun, the stuck components keep running until the process exits; the caller of Run is expected to exit.
- Each component's own drain bound (for a gRPC component, `runtime.Config.ShutdownTimeout`, default 10s) must be below the deadline, or the deadline cuts it short. Under a grace period shorter than 25s the deadline must be lowered.
- The gRPC component's bounds do not fit the default deadline on their own: a graceful stop of up to `ShutdownTimeout` (10s), a forced stop waited as long again, a 5s handler grace, then up to 30s for after-commit work and 30s for the `Shutdowns` hooks. What keeps the hooks inside the 20s deadline is S5.15: they run on a context that ends 1s before it. A drain that already used the whole deadline leaves the hooks a context that is done at once; a hook that ignores its context is still cut by the process exit.

## S2. OS signal handling

**Code.** `go/service/bootstrap/bootstrap.go` — `RunGraceful`

**Purpose.** One process-wide SIGINT/SIGTERM/SIGHUP handler that cancels the shared context.
Components do not install their own. A second signal during the drain ends the process at once.

**Configuration.** None. The handled signals are fixed: SIGINT, SIGTERM and SIGHUP. SIGQUIT
keeps Go's default behaviour (goroutine dump and exit).

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| S2.1 | The first SIGINT, SIGTERM or SIGHUP MUST cancel the shared context exactly once. | `TestRun_SecondSignalExitsImmediately` |
| S2.2 | After `RunGraceful` returns, the signal registration MUST be removed. | `TestRunGraceful_SignalRegistrationRemovedOnReturn` |
| S2.3 | A second SIGINT, SIGTERM or SIGHUP during the drain MUST exit the process at once with status 1, whether or not a shutdown deadline is set. | `TestRun_SecondSignalExitsImmediately` |

**Deliberate limits.**
- That components do not install their own signal handler is a convention; nothing enforces it.

## S3. Component panic containment

**Code.** `go/service/bootstrap/bootstrap.go` — `RunGraceful`

**Purpose.** A panic inside a component's `Run` goroutine becomes an error plus a sibling
drain instead of a process crash.

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| S3.1 | A panic in `Component.Run` MUST be recovered, reported through `observx.ReportError` with value and stack, returned as an error, and cancel the shared context. | `TestRun_ComponentPanic_RecoversDrainsSiblingAndReturnsErr` |
| S3.2 | The returned error MUST carry the panic value and stack trace. | `TestRun_ComponentPanic_RecoversDrainsSiblingAndReturnsErr` |

**Deliberate limits.**
- Panics on goroutines a component spawns itself are not recovered (Go cannot do that); they still crash the process.

## S4. Ordered resource teardown

**Code.** `go/service/bootstrap/bootstrap.go` — `RunGraceful`

**Purpose.** In a composed binary, closes shared resources (database pools, event bus) only
after every transport has drained, so in-flight requests keep their pools.

**Configuration.**

| Setting | Default | Invalid or edge values |
|---|---|---|
| `resources []func(context.Context) error` | none | run in slice order on one fresh context that ends `TeardownMargin` (a tenth of the shutdown deadline, at most 1 s) before the deadline (S1.9) — 30 s when the deadline is off; `nil` entries are skipped |

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| S4.1 | No resource closer MUST run before every component has returned. | `TestRunGraceful_ResourcesCloseAfterComponentsDrain` |
| S4.2 | Closers MUST run in caller-defined order. | `TestRunGraceful_ResourcesCloseAfterComponentsDrain` |
| S4.3 | `nil` closers MUST be skipped. | `TestRunGraceful_NilResourceSkipped` |
| S4.4 | Closers MUST run even when a component failed. | `TestRunGraceful_ClosersRunWhenAComponentFailed` |
| S4.5 | The whole phase MUST be bounded by the shutdown deadline (S1.9) — by 30 s when the deadline is off — and the deadline's passing cancels the closers' context; Run returns at the deadline even when a closer ignores its context. | `TestRunGraceful_ShutdownDeadlineBoundsResourceTeardown`, `TestRunGraceful_ResourceTeardownIsBoundedAtThirtySeconds` |
| S4.6 | A resource MUST NOT be closed while a request still uses it. | `TestGRPCComponent_AbandonedHandlerHoldsResources`, `TestRunGraceful_HeldResourcesAreNotClosed`, `TestGRPCComponent_ShutdownHooksWaitForHandlersAfterForcedStop` |
| S4.7 | A closer's error MUST be reported through `observx.ReportError`; later closers still run and Run's result stays the components' verdict. | `TestRunGraceful_ResourceCloserErrorIsReported` |
| S4.8 | The closers' context MUST end before the shutdown deadline, by `TeardownMargin`, so a closer that waits on it to give up can report what it cut off and return, and the closers after it still run; a deadline that passes mid-teardown MUST name the closer still running. | `TestRunGraceful_ACloserGetsTimeToGiveUpInsideTheDeadline`, `TestRunGraceful_ShutdownDeadlineBoundsResourceTeardown` |

**Deliberate limits.**
- After a forced gRPC stop (S12) the component waits a short grace (5s) for handlers to return. A handler still running then is abandoned: the component's hooks are skipped, it calls `bootstrap.HoldResources`, and the closers are skipped and reported. The process exits next, which releases them; what is lost is a clean close.

## S5. gRPC service component

**Code.** `go/service/runtime/runtime.go` — `GRPCComponent`, `Serve`, `Config`, `ObservxConfig`

**Purpose.** Packages the gRPC server lifecycle as a component: span handler, keepalive,
recovery, caller interceptors, listen/serve, bounded stop, then shutdown hooks.
`Serve` is `bootstrap.Run(ctx, cfg.ObservxConfig(), GRPCComponent(cfg))`.

**Configuration.**

| Field | Default | Invalid or edge values |
|---|---|---|
| `ServiceName` | required by observability init (unless `OTEL_SERVICE_NAME` is set) | empty → `Serve` returns `observx: ServiceName required` |
| `ServiceVersion`, `Environment` | empty is passed through | — |
| `SentryDSN` | empty = error tracker off | a bad DSN makes init fail |
| `OTelEndpoint` | empty → `OTEL_EXPORTER_OTLP_ENDPOINT`; still empty → no trace export | — |
| `OTelTLS` | empty → `W17_OTEL_TLS`; still empty → follows `W17_INTERNAL_TLS` (S19) | an unrecognised value makes init fail |
| `SampleRate` | `0` → 1.0 | outside 0..1 or NaN → init fails and `Serve` returns the error |
| `EnableMetrics` | false | — |
| `Addr` | required | empty → `server: address is required`; a bad address fails at listen and is returned |
| `Reflection` | false | true without `ReflectionAuth` or `ReflectionUnauthenticated` → start-up error naming both (S10) |
| `ReflectionAuth` | nil | runs on every reflection stream (S10) |
| `ReflectionUnauthenticated` | false | true → reflection served without authentication, logged at start |
| `ShutdownTimeout` | `0` → 10s | negative (`lifecycle.Unbounded`) → no bound |
| `UnaryInterceptors` | none | — |
| `ServerOptions` | none; appended last | a singular `grpc.UnaryInterceptor` / `grpc.StreamInterceptor` → start-up error (S6) |
| `RegisterServices` | required | nil → `server: RegisterServices is required`; its error closes the listener and is returned |
| `Shutdowns` | none | each runs after the server stops, on one shared 30s context that also ends 1s before the supervisor's shutdown deadline (S5.15); nil entries skipped; an error is reported and the later hooks still run |
| `W17_INTERNAL_TLS*` (environment) | off | read at start through `grpcserver.TLSServerOption` (S17); a misconfigured or unrecognised value → start-up error before listening |

**Shares.** Observability globals (through `Serve`); one new `server.DefaultHealthServer()` per component.

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| S5.1 | The component MUST serve until the context is cancelled, then stop within `ShutdownTimeout`. | `TestGRPCComponent_ServesAndDrains`, `TestGRPCComponent_StopsWithinShutdownTimeout` |
| S5.2 | `Shutdowns` MUST run after the server has stopped, in order, with nil entries skipped. | `TestGRPCComponent_ServesAndDrains`, `TestGRPCComponent_ShutdownHookErrorIsReported` |
| S5.3 | With no `Shutdowns`, nothing runs. | `TestGRPCComponent_NoShutdowns` |
| S5.4 | `ObservxConfig()` MUST copy every observability field, including `OTelTLS`. | `TestObservxConfig_Projection` |
| S5.5 | `Serve` MUST run one component under the supervisor and return on context cancel. | `TestServe_StandaloneLifecycle` |
| S5.6 | A clean, context-driven stop MUST return `nil` (the `Component` contract) from `GRPCComponent`, `Serve` and `bootstrap.Run` with a gRPC component. | `TestGRPCComponent_CleanStopReturnsNil` |
| S5.7 | A shutdown that has to force-stop (S12) MUST still run `Shutdowns` once the handlers have returned; when a handler is still running after the grace, the hooks MUST be skipped and reported rather than run under it (S4.6). | `TestGRPCComponent_ShutdownHooksWaitForHandlersAfterForcedStop`, `TestGRPCComponent_AbandonedHandlerHoldsResources` |
| S5.8 | The server MUST NOT start serving before `RegisterServices` succeeded. | `TestRun_DoesNotServeBeforeRegistrationReturns` |
| S5.9 | The listener MUST NOT leak on a registration error. | `TestRun_RegisterError` |
| S5.10 | A failing shutdown hook MUST be reported through `observx.ReportError`, and the later hooks still run. | `TestGRPCComponent_ShutdownHookErrorIsReported` |
| S5.11 | With the internal-TLS switch on, the listener MUST serve TLS and MUST NOT serve a plaintext client. | `TestGRPCComponent_ServesInternalTLS` |
| S5.12 | A misconfigured switch (on without certificate and key, or an unrecognised value) MUST fail the start with an error naming `W17_INTERNAL_TLS`. | `TestGRPCComponent_InternalTLSMisconfigurationFailsStart` |
| S5.13 | `ShutdownTimeout` `0` MUST mean 10s and a negative value MUST mean unbounded, so the opt-out from S14 stays unbounded. | `TestShutdownTimeout_EnvOptOutStaysUnbounded` |
| S5.14 | `Reflection`, `ReflectionAuth` and `ReflectionUnauthenticated` MUST reach the server, so an unguarded `Reflection: true` fails the component's start (S10.2). | `TestGRPCComponent_UnguardedReflectionIsRefused` |
| S5.15 | Under a supervisor, the wait for after-commit work and the `Shutdowns` hooks MUST run on a context that ends 1s before the supervisor's shutdown deadline (S1.13) as well as at their own 30s bound, so a hook that honours its context returns, and its error is reported, before the supervisor gives up and the process exits under it. | `TestGRPCComponent_ShutdownHooksEndBeforeTheSupervisorsDeadline` |

## S6. Interceptor and server-option order

**Code.** `go/service/runtime/runtime.go` — `GRPCComponent`

**Purpose.** Fixes the order in which per-RPC concerns run on the wire server (see the list
under "Process shape").

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| S6.1 | The OpenTelemetry stats handler MUST be installed, so every RPC, including one that fails in an interceptor, has a server span. | `TestServerOptions_EveryRPCHasAServerSpan` |
| S6.2 | Recovery MUST be outermost (grpc-go's singular interceptor slot), so it catches panics in every caller-supplied unary interceptor and in the handler, and the server keeps serving. | `TestGRPCComponent_RecoveryWrapsCallerInterceptors` |
| S6.3 | `cfg.UnaryInterceptors` MUST run in slice order, outermost first. | `TestServerOptions_UnaryInterceptorsRunInSliceOrder` |
| S6.4 | `cfg.ServerOptions` MUST be able to override keepalive and add credentials (they come later in the option list). | `TestServerOptions_CallerCredentialsOverrideInternalTLS`, `TestGRPCComponent_CallerKeepaliveOverridesTheDefault` |
| S6.5 | Every caller-supplied unary interceptor, in `cfg.UnaryInterceptors` or chained in through `ServerOptions`, MUST run inside recovery. | `TestGRPCComponent_RecoveryWrapsCallerInterceptors` |
| S6.6 | A singular `grpc.UnaryInterceptor` or `grpc.StreamInterceptor` in `ServerOptions` MUST be refused at start with an error pointing at the chained option, not by a process panic. | `TestGRPCComponent_SingularInterceptorOptionIsRefused`, `TestRun_ConflictingInterceptorOptionsAreAnError` |

**Deliberate limits.**
- `Config` has no stream-interceptor field (documented on `Config`); extra interceptors go in through `grpc.ChainUnaryInterceptor` / `grpc.ChainStreamInterceptor` in `ServerOptions`, since the singular slot belongs to recovery.
- A tier interceptor added here must also be passed to the in-process bridge (S21) to keep deployment parity (documented on `Config`).

## S7. Keepalive pairing

**Code.** `go/service/runtime/runtime.go` — `GRPCComponent`; `go/lib/grpcclient/grpcclient.go` — `Dial`

**Purpose.** Keeps idle service-to-service connections alive and reaps dead peers. Server and
client settings are paired so pings are never rejected as `too_many_pings`.

**Configuration.**

| Side | Values | Override |
|---|---|---|
| Server | `MinTime=10s`, `PermitWithoutStream=true`, `Time=30s`, `Timeout=10s` | `ServerOptions` |
| Client | `Time=30s`, `Timeout=10s`, `PermitWithoutStream=true` | `Dial` options |

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| S7.1 | The client ping interval (30s) MUST be at least the server `MinTime` (10s). | `TestDefaultClientKeepalive_PairsWithServerEnforcement`, `TestGRPCComponent_PermitsTheClientsKeepalivePingsOnAnIdleConnection`, `TestDefaultClientKeepalive_MatchesTheLibraryClient` |
| S7.2 | The server MUST ping idle clients every 30s and drop them after 10s without an ack. | `TestGRPCComponent_PingsAnIdleClientAndDropsItWithoutAnAck` |
| S7.3 | A keepalive enforcement policy or server parameters in `ServerOptions` MUST replace the defaults (they are appended after them): the default policy answers pings sooner than 10s with GOAWAY `too_many_pings`, a caller's looser policy keeps the connection. | `TestGRPCComponent_ACallersEnforcementPolicyReplacesTheDefault`, `TestGRPCComponent_CallerKeepaliveOverridesTheDefault` |

**Deliberate limits.**
- An override is not checked against the w17 clients' 30s ping (`grpc.ServerOption` values cannot be inspected): a policy with `MinTime` above 30s, or without `PermitWithoutStream`, makes the server GOAWAY every w17 client's idle connection.
- The live proof of S7.1 (`TestGRPCComponent_PermitsTheClientsKeepalivePingsOnAnIdleConnection`, a 33s ping cycle) is skipped under `go test -short`; the default run executes it.

## S8. gRPC panic recovery interceptors

**Code.** `go/service/runtime/recover.go`

**Purpose.** A process-wide net that turns a handler or interceptor panic into a generic
`Internal` status.

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| S8.1 | A unary panic MUST return `codes.Internal` with the message `"<method>: internal error"`. | `TestRecoveryUnaryInterceptor_RecoversPanic` |
| S8.2 | The panic value and stack MUST NOT reach the client. | `TestRecoveryUnaryInterceptor_RecoversPanic` |
| S8.3 | Value and stack MUST be reported through `observx.ReportError` with the method name. | `TestRecoveryInterceptors_ReportValueStackAndMethod` |
| S8.4 | A non-panicking call MUST pass through unchanged. | `TestRecoveryUnaryInterceptor_PassThrough` |
| S8.5 | A stream panic on the handler's goroutine MUST return `Internal`. | `TestRecoveryStreamInterceptor_RecoversPanic` |
| S8.6 | Every unary and stream request MUST run with its own error-tracker scope (`observx.WithRequestScope`), so breadcrumbs recorded while serving it are attached only to its own events (S20.7). | `TestRecoveryInterceptors_GiveEachRequestItsOwnScope` |
| S8.7 | With `Config.PublicEdge` the client's metadata MUST stay raw for the edge's own auth interceptor (`principal.GatewayAuthMD` returns its credential) and MUST NOT be adopted as trusted: a client's `x-w17-user` is no principal until the interceptor stamps one (`principal.WithGatewayMD`). | `TestPublicEdge_TheEdgesAuthReadsTheCredentialAndNoForgedPrincipal` |
| S8.8 | Without it (a tier, the default) the caller's metadata MUST be adopted as trusted and grpc-go's raw incoming side emptied. | `TestPublicEdge_ATierTakesItsCallersMetadataAsTrusted` |

**Deliberate limits.**
- Panics on goroutines the handler spawns are not caught (documented in the source).
- A server clients call directly with a tier's default takes their `x-w17-*` as verified: a hand-written
  public edge on `GRPCComponent` sets `PublicEdge`.

## S9. gRPC server lifecycle

**Code.** `go/service/internal/server/server.go` — `Run`

**Purpose.** Listen, build the server, register services, optionally add reflection and
health, serve, and stop on context cancel.

**Configuration.** `Addr` (required), `Reflection`, `ReflectionAuth`,
`ReflectionUnauthenticated` (S10), `HealthServer` (nil = no health service),
`ShutdownTimeout` (0 = unbounded at this layer; S5 maps 0 to 10s), `ServerOptions`,
`RegisterServices` (required), `OnShutdown`.

Order: validate (including the reflection guard) → `net.Listen("tcp", Addr)` →
`grpc.NewServer` → `RegisterServices` → reflection → health → `Serve` in a goroutine →
wait for context or a serve error.

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| S9.1 | A missing `Addr` or `RegisterServices` MUST be rejected before listening. | `TestRun_ValidationErrors` |
| S9.2 | A listen failure (port in use, bad address) MUST be returned, wrapped with the address. | `TestRun_ListenError` |
| S9.3 | A registration error MUST close the listener and be returned. | `TestRun_RegisterError` |
| S9.4 | On context cancel: bounded graceful stop, then `OnShutdown`, then return `nil`. | `TestRun_GracefulShutdown` |
| S9.5 | If `Serve` fails on its own, `OnShutdown` MUST still run and the serve error is returned, wrapped with the address. | `TestRun_ServeErrorStopsServerBeforeOnShutdown`, `TestRun_ServeErrorNamesTheAddress` |
| S9.6 | `OnShutdown` MUST run exactly once on every return path after a successful listen and registration. | `TestRun_OnShutdownRunsExactlyOnce` |
| S9.7 | After a serve error, the server MUST be stopped before `OnShutdown` tears down resources. | `TestRun_ServeErrorStopsServerBeforeOnShutdown` |
| S9.8 | The server MUST NOT serve any port other than `Addr`. | holds by construction; no test |
| S9.9 | An option set grpc-go rejects (two singular interceptors) MUST close the listener and be returned as an error. | `TestRun_ConflictingInterceptorOptionsAreAnError` |

**Deliberate limits.**
- TCP only. No `MaxConcurrentStreams`, `MaxConnectionAge` or `MaxConnectionIdle` defaults (a per-connection stream cap would also queue the many streams a gateway multiplexes over one connection; the unauthenticated health `Watch` has its own cap, S11.6); the receive size limit and handshake timeout are grpc-go defaults (4 MiB receive). All can be set through `ServerOptions`.

## S10. Server reflection

**Code.** `go/service/internal/server/server.go` — `Run`

**Purpose.** Registers the gRPC reflection service (v1 and v1alpha) when `Reflection` is
true. Reflection lists every service and message schema, so it is served only behind a
guard or after an explicit statement that it may be served to anyone.

**Configuration.**

| Field | Default | Invalid or edge values |
|---|---|---|
| `Reflection` | false | true needs one of the two fields below; with neither, `Run` returns an error naming both, before listening |
| `ReflectionAuth func(ctx) error` | nil | runs on every reflection stream; a plain error → `Unauthenticated` with a fixed message; a gRPC status error → passed through |
| `ReflectionUnauthenticated` | false | true → reflection served without authentication; logged at start. Ignored when `ReflectionAuth` is set |

The same three fields exist on `runtime.Config` (S5).

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| S10.1 | Reflection MUST be registered only when the flag is set. | `TestRun_ReflectionRegisteredOnlyWhenSet` |
| S10.2 | Reflection MUST NOT be reachable by untrusted callers without authentication: `Reflection: true` with neither `ReflectionAuth` nor `ReflectionUnauthenticated` MUST be refused at start, before listening. | `TestRun_UnguardedReflectionIsRefused`, `TestGRPCComponent_UnguardedReflectionIsRefused` |
| S10.3 | With `ReflectionAuth` set, the guard MUST run on every reflection stream of both v1 and v1alpha before any answer. | `TestRun_ReflectionAuthGuardsBothVersions` |
| S10.4 | A plain error from the guard MUST become `Unauthenticated` without its text reaching the caller; a gRPC status error MUST pass through unchanged. | `TestRun_ReflectionAuthGuardsBothVersions`, `TestRun_ReflectionAuthStatusPassesThrough` |
| S10.5 | `ReflectionUnauthenticated` MUST serve reflection and be logged at start. | `TestRun_ReflectionRegisteredOnlyWhenSet`, `TestRun_UnauthenticatedReflectionIsLogged` |

**Deliberate limits.**
- The SDK enforces that a guard or an explicit opt-in exists; it does not choose the guard. A generated or hand-written `main` that enables reflection must pass `ReflectionAuth` (or `ReflectionUnauthenticated`) itself.

## S11. gRPC health service

**Code.** `go/service/internal/server/server.go` — `DefaultHealthServer`, `Run`

**Purpose.** Registers `grpc.health.v1`, with the root service `""` set to SERVING at construction.
`Run` registers it through a wrapper whose `Watch` is capped and ends when shutdown begins.

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| S11.1 | The root service MUST answer SERVING once `Serve` starts. | `TestDefaultHealthServer`; end to end through the S16 tests |
| S11.2 | Health is liveness, not readiness: it MUST NOT consult a dependency. | holds by construction; no test |
| S11.3 | Health MUST report NOT_SERVING for every service once shutdown has begun, before the drain finishes. | `TestRun_HealthReportsNotServingOnceDrainStarts` |
| S11.4 | Health MUST be reachable without credentials. | `TestHealth_ReachableWithoutCredentialsPastCallerInterceptors`, `TestHealth_StaysInsideRecovery` |
| S11.5 | An open `Watch` MUST NOT hold the graceful stop: once shutdown has begun the watcher is sent NOT_SERVING (if its last update was SERVING) and the stream ends with `Unavailable`, so a watcher that does not hang up neither delays the drain nor forces the hard stop on the RPCs still finishing. | `TestRun_HealthReportsNotServingOnceDrainStarts` |
| S11.6 | Health is answered ahead of authentication, so one server MUST hold at most 1000 `Watch` streams at once; past that a `Watch` is refused with `ResourceExhausted` while `Check` keeps answering. | `TestRun_HealthWatchesAreCapped` |

## S12. Bounded gRPC stop

**Code.** `go/core/lifecycle/lifecycle.go` — `StopGRPC`

**Purpose.** Graceful stop that always finishes within the timeout, falling back to a hard `Stop`.

**Configuration.**

| Setting | Default | Invalid or edge values |
|---|---|---|
| `timeout` | — | `<= 0` waits without bound; `> 0` starts a graceful stop and calls `Stop()` when it passes, logging the forced stop to stderr; `Stop()` gets one more `timeout`, after which the call returns without it |

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| S12.1 | With nothing in flight, it MUST return promptly. | `TestStopGRPCReturnsImmediatelyWhenIdle` |
| S12.2 | With an RPC held open, it MUST return within roughly the timeout and abort that RPC; when the hard stop itself does not return (a handler ignoring its cancelled context), it MUST still return within twice the timeout. | `TestStopGRPCForcesHardStopOnHeldRPC`, `TestGracefulStop_TimeoutHardStop`, `TestStopGRPCBoundsAHardStopThatDoesNotReturn` |
| S12.3 | `0` and negative values MUST mean unbounded. | `TestStopGRPCZeroTimeoutIsUnbounded`, `TestStopGRPCNegativeTimeoutIsUnbounded`, `TestGracefulStop_ZeroBlocks` |
| S12.4 | The forced path MUST NOT fail the process. | holds by construction (no return value) |
| S12.5 | The graceful-stop and hard-stop goroutines MUST NOT outlive the handlers they wait for. | holds by construction; no test |

**Deliberate limits.**
- After a forced stop, handler goroutines are not waited for (`WaitForHandlers` is deliberately unset), and a hard stop past its bound is left to finish on its own. The component (S5) gives handlers a grace and skips the teardown under one that is still running (S4.6).

## S13. Bounded HTTP stop and drain signal

**Code.** `go/core/lifecycle/lifecycle.go` — `BindHTTP`, `HTTPStopper`, `Draining`, `WithDrain`

**Purpose.** Bounds an `http.Server` shutdown and tells long-lived handlers (SSE, WebSocket)
to end at the start of the drain.

**Configuration.**

| Setting | Default | Invalid or edge values |
|---|---|---|
| `BindHTTP(srv)` | — | must be called before serving; wraps any existing `BaseContext` and registers an on-shutdown hook. Called after serving started, earlier listeners lack the drain value (documented misuse, not detected) |
| `Stop(timeout)` / `StopWith(timeout, shutdown)` | — | `timeout <= 0` means unbounded |

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| S13.1 | The drain channel MUST close when `Shutdown` begins, before waiting on active requests. | `TestStopHTTPDrainAwareStreamEndsImmediately` |
| S13.2 | Idle shutdown MUST return immediately. | `TestStopHTTPIdleReturnsImmediately` |
| S13.3 | When the deadline passes, request contexts MUST be cancelled, the server force-closed, and `Stop` returns `nil`. | `TestStopHTTPForcesCloseAndReportsNoError`, `TestStopHTTPForcedPathCancelsRequestContexts` |
| S13.4 | `Draining(ctx)` MUST return nil when no drain was attached. | `TestDrainingAbsentIsNilChannel` |
| S13.5 | Per-listener base contexts MUST be cancelled on every stop path. | `TestStopHTTP_GracefulStopCancelsBaseContexts`, `TestStopHTTPForcedPathCancelsRequestContexts`, `TestPerRPCWebSocketStream_EndsWhenTheServerStops` |
| S13.6 | The drain channel MUST be closed at most once, even with repeated `Shutdown` calls or a force-close. | `TestStopHTTP_DrainClosedOnceAcrossRepeatedStops` |
| S13.7 | An existing `BaseContext` MUST be composed with, not replaced. | `TestBindHTTP_ComposesAnExistingBaseContext` |
| S13.8 | A server error other than the deadline MUST be returned and MUST NOT force-close. | `TestStopHTTP_NonDeadlineErrorIsReturnedWithoutForceClose` |

**Deliberate limits.**
- Unary handlers must not select on `Draining`; this is a convention only.

## S14. Shutdown timeout from the environment

**Code.** `go/core/lifecycle/lifecycle.go` — `ShutdownTimeoutFromEnv`

**Purpose.** Reads `<PREFIX>_SHUTDOWN_TIMEOUT_SECONDS`. In the SDK the MCP transport uses it
with the prefix `W17_MCP`.

**Configuration.**

| Value | Result |
|---|---|
| unset | 10s |
| unparseable | 10s, not reported |
| `<= 0` | `lifecycle.Unbounded` (negative), meaning unbounded |
| `N` | N seconds |

The opt-out is negative because `runtime.Config.ShutdownTimeout = 0` means 10s; the result can be
handed to that field unchanged.

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| S14.1 | Every row of the table above MUST hold. | `TestShutdownTimeoutFromEnv` |
| S14.2 | The opt-out MUST stay unbounded when handed to `runtime.Config.ShutdownTimeout`. | `TestShutdownTimeout_EnvOptOutStaysUnbounded` |

## S15. HTTP liveness endpoint

**Code.** `go/core/healthz/healthz.go`

**Purpose.** `GET /healthz` returns 200 with `{"status":"ok"}`. No authentication, no backend
calls. Mounted by the MCP listener and the REST gateway.

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| S15.1 | MUST respond 200 with a JSON content type on any method and request. | covered indirectly by `TestRun_AllListenersAnswer` |
| S15.2 | MUST NOT consult a dependency. | holds by construction; no test |
| S15.3 | MUST NOT require authentication. | holds by construction; no test |

## S16. `health` subcommand

**Code.** `go/service/healthcheck/healthcheck.go` — `Run`, `Dispatch`, `Options`

**Purpose.** A distroless image's HEALTHCHECK: checks every listener the binary opens, on
loopback, and exits non-zero naming the failed ones.

**Configuration.**

| Setting | Default | Invalid or edge values |
|---|---|---|
| `argv[0] == "health"` | — | runs the check |
| `--timeout` | 3s | `<= 0` → error |
| `Options.Probes` | — | `HTTP` (GET `/healthz` must be 200), `GRPC` (health Check `""` must be SERVING, dialled with the mesh posture), `PublicGRPC` (always plaintext), `PrivateGRPC` (a private listener, S23: mutual TLS on the private PKI whatever the mesh switch says, presenting this container's own private identity and accepting the listener only as that identity, `privatesurface.SelfTLS`). Empty → error |
| `Options.Final` | false | true: `--help` prints usage and any other bare word is an error instead of starting the server |
| `Options.Getenv` | `os.Getenv` | reads the internal-TLS variables |
| listen address | — | wildcard (`""`, `0.0.0.0`, `::`) → `127.0.0.1`; an explicit host is kept; port `0` or empty → error |

Under mutual TLS the gRPC check presents this node's leaf as its client certificate, so the
leaf needs the ClientAuth extended key usage. When `W17_INTERNAL_TLS_CLIENT_CA` is set and the
leaf lacks it, the check fails before dialing with an error that names the cause and the fix.

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| S16.1 | Every check MUST run concurrently under one overall timeout, so hung listeners do not use up the time of a healthy one. | `TestRun_TimeoutBoundsAHungListener`, `TestRun_HungListenersDoNotStarveAHealthyOne` |
| S16.2 | Exit MUST be OK only if every listener answered, and the failing ones are named. | `TestRun_AllListenersAnswer`, `TestRun_NamesOnlyTheFailingListener` |
| S16.3 | HTTP without `/healthz` MUST fail. | `TestRun_HTTPWithoutHealthzFails` |
| S16.4 | gRPC NOT_SERVING MUST fail. | `TestRun_GRPCNotServingFails` |
| S16.5 | No configured checks MUST be an error, not success. | `TestRun_NoProbesIsAnError` |
| S16.6 | Bad flags or extra arguments MUST give an error with usage. | `TestRun_FlagErrors` |
| S16.7 | Address forms MUST be mapped as listed. | `TestRun_ListenAddressForms` |
| S16.8 | Under internal TLS the gRPC check MUST verify the chain against the configured CA, naming the server by the leaf's first DNS SAN (else IP SAN), and MUST NOT skip verification. The `PrivateGRPC` check verifies by identity instead of host name: the chain against the private CA and the leaf's URI SAN equal to this container's own (S23.6), so a production identity with no DNS SAN is healthy and another identity of the same CA is not. | `TestRun_GRPCUnderInternalTLS`, `TestRun_PrivateGRPCAcceptsItsOwnURIIdentity`, `TestSelfTLS_AcceptsOnlyThisBundlesListener` |
| S16.9 | `PublicGRPC` MUST be plaintext even with the switch on. | `TestRun_GRPCUnderInternalTLS` |
| S16.10 | Under `terminated` the gRPC check MUST dial plaintext, as the listener does. | `TestRun_GRPCUnderTerminatedIsPlaintext` |
| S16.11 | Under mutual TLS the check MUST present this node's leaf as its client certificate. | `TestRun_GRPCUnderMutualTLS` |
| S16.12 | `Dispatch` with `Final=false` MUST pass every non-`health` word through; with `Final=true` it owns the command table. | `TestDispatch_OtherWordsFallThrough`, `TestDispatch_FinalOwnsTheCommandTable` |
| S16.13 | Redirects MUST NOT be followed, and the body read MUST be capped at 4 KiB. | `TestRun_HTTPRedirectIsNotFollowed`, `TestRun_HTTPBodyReadIsCapped` |
| S16.14 | MUST NOT consult a database. | holds by construction; no test |
| S16.15 | An unrecognised `W17_INTERNAL_TLS` value MUST fail the check with an error naming it, as the listener refuses it. | `TestRun_GRPCUnrecognisedTLSSwitchFails` |
| S16.16 | Under mutual TLS, a leaf whose extended key usage lacks ClientAuth MUST fail the check before dialing, with an error naming the missing usage and how to reissue the leaf. | `TestRun_GRPCUnderMutualTLS_ServerOnlyLeafIsDiagnosed` |

## S17. Internal-mesh TLS, server side

**Code.** `go/lib/grpcserver/grpcserver.go` — `TLSServerOption`

**Purpose.** Derives the listener's TLS credentials from the stack-wide switch. Returns
`(opt, true, nil)`, `(nil, false, nil)` or `(nil, false, err)`; the caller appends the option.
`runtime.GRPCComponent` (S5) applies it itself from the process environment.

**Configuration.**

| Variable | Effect |
|---|---|
| `W17_INTERNAL_TLS` | `on` / `true` / `1` / `yes` (case-insensitive, trimmed) → TLS. `terminated` → plaintext listener (TLS ends at the platform). Unset or `off` / `false` / `0` / `no` → no option. Any other value → error naming the variable, the value and every accepted spelling (`grpcclient.CheckInternalTLS`) |
| `W17_INTERNAL_TLS_CERT`, `W17_INTERNAL_TLS_KEY` | both required when on; a missing one or a bad pair → error |
| `W17_INTERNAL_TLS_CLIENT_CA` | set → `RequireAndVerifyClientCert` with that pool; unreadable or no PEM → error; ignored when the switch is off |

Minimum TLS version 1.2.

**Shares.** The switch spelling (`grpcclient.InternalTLSEnabled`) and the certificate
variables with S16 and S18.

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| S17.1 | Switch off → no option. | `TestSwitchOffNoTLS`, `TestExplicitOff` |
| S17.2 | Switch on without certificate and key → error. | `TestSwitchOnRequiresCertKey` |
| S17.3 | Switch on → server-authenticated TLS. | `TestServerAuthTLSEnabled` |
| S17.4 | A client CA set → mutual TLS: a listener built from the option MUST refuse, in a real handshake, a client without a certificate and one whose certificate another CA issued, and serve a leaf of the client CA. | `TestTLSServerOption_MutualTLSRefusesAClientWithoutAValidCertificate`, `TestMutualTLSWithClientCA` |
| S17.5 | A bad client CA → error. | `TestBadClientCAErrors` |
| S17.6 | `terminated` → plaintext listener. | `TestTLSServerOption_TerminatedListensPlain` |
| S17.7 | A listener MUST NOT serve plaintext when TLS was requested. | `TestGRPCComponent_ServesInternalTLS` |
| S17.8 | A switch value that is not a recognised spelling MUST be an error, not plaintext. | `TestTLSServerOption_UnrecognisedSwitchIsRefused`, `TestCheckInternalTLS` |

## S18. Internal-mesh TLS, client side, and dial defaults

**Code.** `go/lib/grpcclient/grpcclient.go` — `Dial`, `TLSDialOption`, `ClientTLSConfig`, `InternalTLSEnabled`, default service config

**Purpose.** One dial path: TLS posture from the same switch, OpenTelemetry propagation, a
retry service config, and keepalive.

**Configuration.**

| Setting | Default | Invalid or edge values |
|---|---|---|
| `W17_INTERNAL_TLS` | plaintext (h2c) | `on`-family → TLS; `terminated` → TLS against system roots only; `off`-family → plaintext; any other value → error from `TLSDialOption`, `ClientTLSConfig` and `Dial` |
| `W17_INTERNAL_TLS_CA` | system roots | unreadable or no PEM → error; ignored under `terminated`, with a warning |
| `W17_INTERNAL_TLS_CERT` / `W17_INTERNAL_TLS_KEY` | no client certificate | both set → presented for mTLS; only one set → error; ignored under `terminated`, with a warning |
| `lookup` | `os.Getenv` in `Dial` | nil passed directly to `TLSDialOption` → plaintext |
| retry | `UNAVAILABLE` only, and only a Trailers-Only one (grpc-go's rule); 3 attempts, backoff 0.1s–1s, throttling 100 tokens at ratio 0.1 | a w17 server's handler `UNAVAILABLE` carries `w17-answered` and is not retried |
| caller `opts` | appended last | for single-valued options the last one wins |

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| S18.1 | The default MUST be plaintext. | `TestTLSDialOption_Default_Plain`, `TestTLSDialOption_NilLookup_Plain`, `TestDial_NilLookupDefaults` |
| S18.2 | Switch on (every recognised spelling) or `terminated` → TLS. | `TestTLSDialOption_SwitchOn_TLS`, `TestInternalTLSEnabled_Spellings`, `TestInternalTLS_Terminated` |
| S18.3 | With the switch off, the other variables MUST be ignored. | `TestTLSDialOption_OffIgnoresKnobs` |
| S18.4 | Misconfiguration MUST error at dial-construction time, not on the first RPC. | `TestTLSDialOption_MissingCAFile_Errors`, `TestTLSDialOption_HalfMTLS_Errors`, `TestDial_TLSConfigError_Propagates` |
| S18.5 | Dial MUST NOT block, so a backend that is down at start does not fail startup. | `TestDial_NonBlocking` |
| S18.6 | Real handshakes: a custom CA verifies, an untrusted server fails, mTLS succeeds, a client without a certificate is rejected. | `TestBackendDial_HandshakeWithCustomCA`, `TestBackendDial_HandshakeFailsWithoutTrust`, `TestBackendDial_MTLSHandshake`, `TestBackendDial_MTLSRejectsClientWithoutCert` |
| S18.7 | Retry MUST cover only `UNAVAILABLE` and MUST be throttled; codes where the server may already have applied a write MUST NOT be retried. | `TestDefaultServiceConfig_RetriesOnlyUnavailable`, `TestDefaultServiceConfig_HasRetryThrottling`, `TestDefaultServiceConfig_IsValidJSON` |
| S18.12 | An `UNAVAILABLE` a handler of a w17 server returned MUST NOT be replayed by `Dial` or `grpcx.DialOpts`, unary or streaming: the handler may already have written. Every w17 server sends it after response headers carrying `w17-answered` (`grpcerr.AnsweredHeader`), which makes the response not Trailers-Only — Go (the recovery interceptors of `runtime.GRPCComponent` and `grpcerr.RecoverUnaryInterceptor` / `RecoverStreamInterceptor`), and the Python, TypeScript and Rust business tiers. A Trailers-Only `UNAVAILABLE` (a transport failure, a drain refusal before the handler) and a handler answer marked `grpcerr.ReplaySafe` (a database never reached, E33.9) MUST still be retried. | `TestDial_AHandlersUnavailableIsNotReplayed`, `TestDial_AReplaySafeOrTransportUnavailableIsRetried`, `TestGRPCComponent_AHandlersUnavailableIsNotReplayed`, `TestMarkAnswered_OnlyAHandlersUnavailable`; `py/tests/test_server.py` — `test_a_handlers_unavailable_is_answered_and_not_replayed`; `ts/business/tests/server.test.ts` — "a handler's UNAVAILABLE is answered after headers and not replayed"; `rs/w17-business/src/tests/wire.rs` — `the_tier_over_the_wire` (the `unavailable` case) |
| S18.8 | No path MUST skip certificate verification. | `TestMeshDialers_NeverSkipCertificateVerification` |
| S18.9 | In `terminated` mode the client MUST verify against the system roots only: `W17_INTERNAL_TLS_CA` and the client pair MUST be ignored, and a warning MUST name the ignored variables. | `TestClientTLSConfig_TerminatedUsesSystemRootsOnly`, `TestInternalTLS_Terminated` |
| S18.10 | An unrecognised switch value MUST be refused at dial construction with an error naming the variable, the value and the accepted spellings. | `TestTLSDialOption_UnrecognisedSwitchIsRefused`, `TestCheckInternalTLS` |
| S18.11 | `ClientTLSConfig` MUST return no configuration when the switch is off, and otherwise the same configuration `TLSDialOption` dials with, so other clients (the telemetry exporter, S19) share one posture. | `TestClientTLSConfig_OffIsNil`, `TestClientTLSConfig_TerminatedUsesSystemRootsOnly` |

## S19. Observability bootstrap

**Code.** `go/core/observx/observx.go` — `MustInit`, `Shutdown`, `Tracer`

**Purpose.** One init for the error tracker (Sentry), the OTLP trace exporter, an optional
Prometheus meter provider, and W3C propagation.

**Configuration.**

| Input | Default / effect |
|---|---|
| `ServiceName` | required; overridden by `OTEL_SERVICE_NAME` when that is non-empty |
| `OTelEndpoint` | falls back to `OTEL_EXPORTER_OTLP_ENDPOINT`; 10s construction context |
| `OTelTLS` / `W17_OTEL_TLS` | empty → follow the internal mesh: TLS exactly when a w17 client dials TLS (`W17_INTERNAL_TLS` on or `terminated`), with the same CA and client pair (system roots under `terminated`); plaintext when the switch is off. `on` / `true` / `1` / `yes` → TLS whatever the switch says. `off` / `false` / `0` / `no` → plaintext, logged when the mesh is on. Any other value → init error |
| `SampleRate` | `0` → 1.0; parent-based: a request that carries its caller's sampling decision keeps it, the rate applies to traces this service starts. Outside 0..1 or NaN → init error |
| `SentryDSN` | on when non-empty; traces sample rate fixed at 0.2 |
| `EnableMetrics` | Prometheus reader on the global meter provider |
| `ConfigAttrs` | non-secret, non-empty values → resource attribute `w17.config.<lower(key)>`; secret entries dropped |
| `W17_OBSERVX_DEBUG` | `1` / `true` / `yes` / `on` turns on `ReportEvent`; read at init only |
| `W17_OBSERVX_REQUEST_DATA` | `all` (default, also empty) / `errors` / `off`, any case: how far request data travels (S20). Any other value → init error naming the variable; read at init only |
| `W17_OBSERVX_REQUEST_DATA_SAMPLE` | `0`–`1`, default `1`: the share of requests whose data the request stream's telemetry sink records in mode `all` (`SampleRequestData`); errors are not sampled. Outside 0..1, NaN or not a number → init error |

**Shares.** Package globals (tracer, exporter, meter provider, tracker flag, debug flag,
config, log budgets) plus the OpenTelemetry globals (tracer provider, propagator, meter
provider) and the global Sentry hub. Every component in the process sees the same state.
The export transport reads the internal-mesh variables through `grpcclient.ClientTLSConfig`
(S18).

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| S19.1 | An empty service name MUST be an error. | `TestMustInit_ServiceNameRequired` |
| S19.2 | With no exporters, init MUST succeed and be cheap. | `TestMustInit_NoExporters_OK` |
| S19.3 | The full stack MUST initialise with agreeing resource schema URLs. | `TestMustInit_FullStack` |
| S19.4 | Environment overrides for service name and endpoint MUST apply with the documented precedence. | `TestMustInit_OTelServiceNameOverride`, `TestMustInit_OTelServiceNameEmptyKeepsConfig`, `TestMustInit_OTelEndpointFallback`, `TestMustInit_W17OTelEndpointWinsOverFallback` |
| S19.5 | A failure part-way through init MUST tear down whatever was installed (all or nothing), and MUST leave the settings it read (the configuration, the debug-event switch, the request-data mode and sample) as the last successful init set them. | `TestMustInit_SentryInitError`, `TestMustInit_FailureAfterSentryTearsItDown`, `TestShutdown_UnbindsTheSentryClient`, `TestMustInit_AFailedReinitLeavesTheSettingsUnapplied` |
| S19.6 | Re-init MUST shut down the previous providers first. | `TestMustInit_ReinitShutsDownThePreviousProviders` |
| S19.7 | `Shutdown` MUST be safe with nothing initialised. | `TestShutdown_NilSafe` |
| S19.8 | Secret config attributes MUST NOT be exported. | `TestConfigResourceAttrsExcludeSecrets` |
| S19.9 | `Tracer()` MUST never return nil. | `TestTracer_ReturnsNonNil` |
| S19.10 | After `Shutdown` or a failed init, the global tracer and meter providers MUST NOT point at shut-down instances: each is reset to a no-op provider when it is still the one observx installed. | `TestShutdown_ResetsGlobalProviders`, `TestMustInit_FailureResetsGlobalProviders` |
| S19.11 | Telemetry export MUST follow the deployment's transport-security posture: TLS whenever the internal-mesh switch is on, presenting the mesh's client pair to a collector that requires one, plaintext only when the switch is off or the operator opts out explicitly. | `TestOTLPExport_FollowsInternalTLS`, `TestOTLPExport_PresentsTheMeshClientPair`, `TestOTLPExport_PlaintextOnlyWhenOffOrOptedOut` |
| S19.12 | `OTelTLS=on` MUST force TLS with the switch off; an explicit opt-out while the mesh is on MUST be logged; an unrecognised value MUST fail init with an error naming `W17_OTEL_TLS`. | `TestOTLPExport_FollowsInternalTLS`, `TestOTLPExport_PlaintextOnlyWhenOffOrOptedOut`, `TestMustInit_RejectsUnknownOTelTLS` |
| S19.13 | Sampling MUST be parent-based: an incoming sampling decision is kept whatever the local rate. | `TestSampler_HonoursTheParentDecision` |
| S19.14 | A `SampleRate` outside 0..1, or NaN, MUST fail init instead of being clamped or ignored. | `TestMustInit_RejectsSampleRateOutsideZeroToOne` |
| S19.15 | An unrecognised `W17_OBSERVX_REQUEST_DATA`, or a `_SAMPLE` outside 0..1, NaN or not a number, MUST fail init with an error naming the variable. | `TestRequestDataEnv` |
| S19.16 | With an OTel endpoint and request data `all` (sample above 0), init MUST install the OTLP logs pipeline as the request telemetry sink; mode `errors` MUST NOT; `Shutdown` MUST remove it. | `TestMustInit_InstallsTheRequestLogsPipeline` |

**Deliberate limits.**
- An exporter that is down at start is not an error: OTLP over gRPC connects lazily, and the batcher drops spans later.

## S20. Error, event and refusal reporting

**Code.** `go/core/observx/observx.go` — `ReportError`, `ReportEvent`, `ReportRefusal`, `WithRequestScope`; `go/core/observx/requestdata.go` — `WithRequest`, `RequestData`, `SampleRequestData`

**Purpose.** Three channels: faults (span error plus error-tracker issue), debug events
(gated by `W17_OBSERVX_DEBUG`), and refusals (always recorded, never an issue).
`WithRequestScope` gives a request its own error-tracker hub, so breadcrumbs stay with the
request that recorded them. `WithRequest` records the request being served (a pointer,
nothing encoded); a fault reported for it carries the request, redacted by its plan (S22)
and cut to 16 KB of wire form (its JSON rendering bounded at 64 KB): in the error tracker as a `request` context (method, type, the fields as
JSON, the cut paths) with the tags `method`, `org_id`, `user_id` (from the scopes the
gateway threads), on the failing span as an `observx.request` event, and on the stderr
fallback line. The gRPC recovery interceptors (`service/runtime`, `core/grpcerr`) call it
for every unary request.

**Configuration.** Log budgets, fixed: the refusal line and the error and debug stderr
fallbacks each have a budget of a burst of 50 lines, then 10 lines per second. Lines over
the budget are counted; the count is logged with the next line written on that channel and
at `Shutdown`.

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| S20.1 | A nil error MUST be a no-op on all three. | `TestReportError_NilNoOp`, `TestReportRefusal_RecordsWithoutRaising` |
| S20.2 | `ReportError` MUST mark the active span as failed and record the error. | `TestReportError_AttachesToActiveOTelSpan` |
| S20.3 | Without the error tracker, `ReportError` MUST log to stderr with CR/LF escaped, within the log budget (S20.8). | `TestReportError_StderrFallback`, `TestReportError_StderrFallbackEscapesLineBreaks` |
| S20.4 | With the error tracker, the event MUST carry service, trace_id and span_id tags. | `TestReportError_SentryPath` |
| S20.5 | `ReportEvent` MUST be a no-op unless the debug knob is on; when on it adds a span event and never sets error status. | `TestReportEvent_OffByDefault_NoOp`, `TestReportEvent_DebugKnob_StderrFallback`, `TestReportEvent_SpanEvent_NoErrorStatus`, `TestReportEvent_SentryBreadcrumb` |
| S20.6 | `ReportRefusal` MUST always record (span event, and a log line within the log budget), never set error status and never raise an issue. | `TestReportRefusal_RecordsWithoutRaising` |
| S20.7 | One request's breadcrumbs MUST NOT be attached to another request's event: breadcrumbs are recorded only on the hub the request's context carries (none without one), and `ReportError` without a request hub MUST drop the shared hub's breadcrumbs. | `TestReportError_DoesNotCarryAnotherRequestsBreadcrumbs`, `TestRequestScope_KeepsBreadcrumbsPerRequest` |
| S20.8 | Log volume from client-driven refusals, and from the error and debug fallbacks, MUST be bounded per channel; suppressed lines MUST be counted and the count logged with the next written line and at `Shutdown`. | `TestReportRefusal_LogVolumeIsBounded`, `TestShutdown_ReportsPendingSuppressedLines` |
| S20.9 | `WithRequestScope` on a context that already carries a hub MUST return it unchanged, so a nested entry point (an in-process call) stays in its caller's request. | `TestRequestScope_KeepsBreadcrumbsPerRequest` |
| S20.10 | A fault reported for a recorded request MUST carry its plain fields and MUST NOT carry a field its plan leaves out — in the error tracker, on the span and on the stderr line. | `TestReportError_CarriesTheRedactedRequest`, `TestReportError_SpanEventOnlyOnTheFailingSpan`, `TestReportError_WithoutSentryLogsTheRequest` |
| S20.11 | The request data MUST go only on a failing span, never on one that did not report a fault. | `TestReportError_SpanEventOnlyOnTheFailingSpan` |
| S20.12 | Modes `all` and `errors` MUST attach the request to a fault; mode `off` MUST attach nothing and `WithRequest` MUST store nothing. | `TestReportError_ModeErrorsStillCarriesIt_ModeOffDoesNot`, `TestWithRequest_OffStoresNothing` |
| S20.13 | A request type without a plan MUST be omitted (the context says why), never written whole; a request over the size bound (16 KB of its wire form) MUST be cut and its cut paths named; a cut request whose JSON rendering — what the error tracker, the span and the log line carry — is still over 64 KB MUST be omitted, saying why. | `TestReportError_TypeWithoutPlanIsOmitted`, `TestReportError_LargeRequestIsCut`, `TestReportError_TheRenderedRequestIsBoundedToo` |
| S20.14 | Both gRPC recovery interceptors MUST record the unary request, so a fault reported while serving it carries it. | `TestRecoverUnary_ErrorCarriesTheRequest` (`service/runtime`, `core/grpcerr`) |
| S20.15 | `SampleRequestData` MUST be false outside mode `all` and with sample 0, true with sample 1, and hold the configured share otherwise. | `TestSampleRequestData` |
| S20.16 | `SampleRequestTelemetry` MUST be false without a sink and outside mode `all`, so no record is rendered for nobody. | `TestSampleRequestTelemetry_NeedsASink` |

**Deliberate limits.**
- A request whose entry point did not call `WithRequestScope` records no breadcrumbs. The SDK's entry points call it (the gRPC recovery interceptors, the REST recovery middleware, MCP tool calls); a hand-written entry point must call it too.
- Without the error tracker, `WithRequestScope` returns the context unchanged.
- A streaming RPC records no request (there is no single one). The REST and MCP surfaces of a gateway record theirs where the gateway's request layer is generated; until then a backend fault is reported, with its request, by the backend tier that served it.
- `WithRequest` stores a pointer: the request must not be changed after it is recorded.

## S21. In-process gRPC bridge

**Code.** `go/service/inprocgrpc/inprocgrpc.go` — `New`, `Conn`, `RegisterService`, `Invoke`, `NewStream`

**Purpose.** Lets a composed binary register tier servers on a `Conn` and call them
directly, with behaviour equivalent to a wire hop.

**Configuration.**

| Option | Effect |
|---|---|
| `WithUnaryInterceptor(i)`, `WithUnaryInterceptors(...)` | append to one unary chain, in option order |
| `WithStreamInterceptor(i)`, `WithStreamInterceptors(...)` | append to one stream chain, in option order |
| `RegisterService(sd, impl)` | registers a service; registration must complete before serving (documented contract). A service registered twice, or an impl that does not satisfy the descriptor's handler type, panics, as on a wire `*grpc.Server` |

**Behaviour.**
- Unary `Invoke`: refuses a done context with the matching status before the method lookup;
  unknown method → `Unimplemented`; rebuilds the context (relays the principal stamps to
  outgoing, detaches the transaction scope, drops the caller's `paging.Forward` mark, turns
  outgoing metadata into incoming, clears outgoing — grpc-go's own `NewIncomingContext` /
  `NewOutgoingContext`); opens an internal span; recovers a panic into a generic `Internal`;
  the incoming metadata is a copy of the caller's outgoing side, except when the bridge is
  handed the very context a gateway build returned (`reqmd.Builder.Attach`; nothing derived
  from it since, no principal relayed onto it, every key lower-case and with a value) — then
  the callee gets the build's map by reference: the builder copies before any write after
  `Attach`, every grpc-go reader of the incoming side copies, and no SDK API returns the map.
  The rule is the context's identity, which the SDK builds: nothing reads grpc-go's
  unexported context keys or structures. The SDK's incoming readers (`go/internal/mdview`)
  copy one key's list (`ValueFromIncomingContext`), or the whole metadata once for a
  namespace, so a handler's own `NewIncomingContext` shadows what it was handed; deep-copies
  request and reply; honours `grpc.Header` /
  `grpc.Trailer` call options and ignores the others (they configure a wire call); for a call
  made with a `paging.Forward` context, relays the page position the handler reported onto
  the caller's own response headers, as `paging.RelayPositionUnaryInterceptor` does over the
  wire (D9.15).
- Streaming `NewStream`: the handler runs on its own goroutine; unbuffered channels give
  backpressure; a separate `finished` channel ends the stream; a panic becomes `Internal`;
  the server context is a child of the caller's and is cancelled on finish.

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| S21.1 | Calls MUST dispatch directly, flip metadata and apply the interceptor. | `TestConn_DirectDispatch_MetadataAndInterceptor` |
| S21.2 | An unknown unary or stream method MUST return `Unimplemented`. | `TestConn_UnknownMethod_Unimplemented`, `TestConn_Streaming_Unregistered_Unimplemented` |
| S21.3 | A done context MUST be refused as on the wire, before the method lookup. | `TestInvoke_RefusesADoneContextLikeTheWire`, `TestInvoke_DoneContextWinsOverAnUnknownMethod`, `TestNewStream_RefusesADoneContext`, `TestInvoke_LiveContextStillDispatches` |
| S21.4 | A nested call MUST see only what a wire hop delivers: no transaction id, no leak of the caller's incoming metadata, and an unauthenticated caller stays unauthenticated. | `TestConn_NestedCall_SeesOnlyWhatAWireHopWouldDeliver`, `TestConn_Handler_StartsWithACleanOutgoingSide`, `TestConn_CallerWithNoOutgoingMetadata_DoesNotLeakItsIncoming`, `TestConn_UnauthenticatedCaller_StaysUnauthenticated`, `TestConn_Stream_NestedCall_SeesOnlyWhatAWireHopWouldDeliver` |
| S21.5 | The unary chain MUST run outermost first. | `TestConn_WithUnaryInterceptors_ChainOrder`, `TestTierChain_RunsTheSameComposedAndSplit`, `TestChainUnary_Single`, `TestConn_WithUnaryInterceptors_Empty`, `TestConn_NoInterceptor_StillDispatches` |
| S21.6 | Stream interceptors MUST run in chain order, and a rejection MUST surface. | `TestConn_StreamInterceptor_Runs`, `TestConn_WithStreamInterceptors_ChainOrder`, `TestConn_StreamInterceptor_RejectionSurfaces`, `TestConn_WithStreamInterceptors_Empty` |
| S21.7 | Headers and trailers MUST work for unary and streams; `Header()` MUST be released when the handler ends silently. | `TestConn_Invoke_HonoursHeaderAndTrailerCallOptions`, `TestConn_Invoke_NoHeaderSet_IsEmptyNotBroken`, `TestConn_Stream_HeaderAndTrailer`, `TestConn_Stream_HeaderUnblocksWhenHandlerEndsSilently` |
| S21.8 | A stream handler panic MUST become `Internal`, and the process survives. | `TestConn_Streaming_PanicRecovered` |
| S21.9 | A unary handler panic MUST become a generic `Internal`, and the process survives. | `TestConn_UnaryPanicBecomesInternalAndTheProcessSurvives`, `TestRecoverPanic_AssignsInternalStatus` |
| S21.10 | A late send from a spawned goroutine MUST return an error instead of panicking. | `TestServerStream_LateSendFromASpawnedGoroutineDoesNotPanic` |
| S21.11 | A client send after the handler returned MUST NOT hang. | `TestConn_Streaming_SendAfterServerDoneDoesNotHang` |
| S21.12 | Caller cancellation MUST reach the handler. | `TestConn_Streaming_CallerCancel` |
| S21.13 | A handler error MUST become the caller's final status. | `TestConn_Streaming_TrailerErrorPropagates`, `TestInvoke_HandlerError` |
| S21.14 | Context errors on streams (`Header`, `SendMsg`, `RecvMsg` on both sides), and a bare context error returned by a unary or stream handler, MUST be delivered as gRPC status errors (`Canceled` / `DeadlineExceeded`), as on the wire. | `TestConn_Stream_ContextErrorsAreStatusErrors`, `TestInvoke_HandlerContextErrorIsStatusError` |
| S21.15 | Messages MUST be deep-copied, so neither side can mutate the other's value. | `TestConn_MessagesAreDeepCopiedBothWays`; error paths `TestCloneMsg_NonProto`, `TestCopyProto_Errors` |
| S21.16 | A nested call MUST NOT be granted more than a wire hop. | covered by the S21.4 tests |
| S21.17 | Registering a service twice, or an impl that does not satisfy the handler type, MUST panic instead of replacing or accepting it. | `TestConn_RegisterService_DuplicateIsRefused`, `TestConn_RegisterService_WrongImplIsRefused` |
| S21.18 | Repeated interceptor options MUST append to one chain in option order; a later option MUST NOT drop an earlier one. | `TestConn_UnaryInterceptorOptionsAppend`, `TestConn_StreamInterceptorOptionsAppend` |
| S21.20 | The callee's context MUST be observationally the one the bridge built before it handed over the caller's build by reference (incoming and outgoing metadata value for value, nil and empty told apart, the transaction scope, the forward mark, the caller's other values, every SDK reader), for every caller shape: a gateway build, a build followed by a hand-written append or a replacement, `ActAs`, `paging.Forward`, a transaction scope, a relayed principal, keys a copy changes, none; and the same as over the wire for every shape the wire can carry. A handler's own `NewIncomingContext` MUST shadow what it was handed, for every reader. Only the very context a gateway build returned MUST be handed over by reference (any context derived from it is copied), and nothing the callee or the caller's builder does afterwards (any SDK or grpc-go writer, a nested call, concurrently under `-race`) MUST change it. | `TestServerContext_MatchesLegacy`, `TestSharedBuild_MatchesTheWire`, `TestSharedBuild_NeverWritten`, `TestSharedBuild_ConcurrentReaders`, `TestReaders_MatchGRPC`, `TestReaders_SeeTheInnermostMetadata`, `TestGet_FoldAgainstLower`, `TestAttach_NamesItsMapAndKeepsIt` |
| S21.21 | Allocation ceilings of the receiving side: the server context of a gateway build is one allocation (was 13); the incoming-metadata readers (`principal.CallerUserID`, `Scope`, `Label`, `KindFrom`, `DataScope`, `DeviceID`, `batchwrite.InCallerTx`, `listsort.SortByFromIncomingMD`, `paging.LimitFromIncomingMD` / `TotalFromIncomingMD`, `txregistry.RequestTxID`, `i18n.LocaleFromContext`) allocate nothing (were 10 each on a ten-key request), `CallerLabels` only its result; a composed REST create and list, gateway to storage readers, 41 each (were 68 and 120). | `TestServerContext_Allocs`, `TestIncomingReaders_Allocs`, `TestAllocs`, `TestReqMD_ComposedAllocCeiling` |
| S21.19 | A unary call made with a `paging.Forward` context MUST relay the page position its handler reported (only when the call succeeded) onto the caller's response headers, and an unforwarded sibling call MUST relay nothing; the handler itself MUST serve under a context without its caller's mark (`paging.WithoutForward`), so its own unforwarded calls relay nothing onto the response the caller reads its page from. | `TestConn_Invoke_RelaysThePagePositionOfAForwardedCall`, `TestConn_Invoke_AForwardedCallersMarkDoesNotReachTheHandler` |

**Deliberate limits.**
- A stream goroutine stays alive until the caller cancels its context or reads to the end — the same contract as grpc-go.
- No message-size limit and no deadline injection: there is no wire.

## S22. Redacted records

**Code.** `go/lib/redact/redact.go` — `Plan`, `Set`, `Default`, `Register`, `NewSet`, `Set.Append`

**Purpose.** The wire form of a request or response for the telemetry sinks and the request
event stream: the message without the fields whose value may never leave the request,
written straight from it (no copy), cut to fit a per-record ceiling. The compiler emits a
`_redact.pb.go` beside each `.pb.go` that registers its messages' plans into `Default` at
init, so a binary has the plan of every message type it links.

**Configuration.**

| Input | Effect |
|---|---|
| `Plan.Skip` | field numbers never written (`sensitive`, by label or by type) |
| ceiling (`Append`) | `> 0` bounds the appended length; `<= 0` none |

**Behaviour.** Over the ceiling the record is written again with every string, bytes,
repeated and map field capped at one common size, the smallest that fits (largest first); a
string is cut on a UTF-8 boundary, a list or map keeps its first entries; a field inside a
list is not cut on its own.

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| S22.1 | A planned-out field, an unknown field, `Any` / `Struct` / `Value` / `ListValue`, and a nested type without a plan MUST NOT be written; everything else MUST decode back equal (presence included). | `TestAppend_LeavesOutWhatMayNotLeave` |
| S22.2 | A top-level type without a plan MUST be an error (`ErrNoPlan`), not an unredacted record. | `TestAppend_NoPlan` |
| S22.3 | With a ceiling, the record MUST fit it, decode, keep strings valid UTF-8 and lists as prefixes, cut the largest fields to one common level, leave smaller fields whole, and name the cut paths. | `TestAppend_CutsTheLargestFirst`, `TestAppend_CutsInsideNestedMessagesButNotInsideLists`, `TestAppend_PackedAndMapCut`, `TestAppend_ManyCeilings`, `TestWaterLevel` |
| S22.4 | A record that cannot fit even with every variable-size field emptied MUST be an error (`ErrTooLarge`). | `TestAppend_TooLarge` |
| S22.5 | A record without a map MUST be written without allocating. | `TestAppend_NoAllocations` |
| S22.6 | `Register` MUST add to the plans already held and replace a re-registered name, safely beside concurrent `Append`. | `TestRegister_AddsAndReplaces`, `TestRegister_IsSafeBesideConcurrentAppend` (a map written in place fails it, reliably under `-race`) |

**Deliberate limits.**
- Field order on the wire is declaration order, not number order; decoders accept either.
- A record over the ceiling is encoded twice.

## S23. Private surfaces

**Code.** `go/lib/privatesurface/privatesurface.go` — `ServerTLS`, `ClientTLS`, `SelfTLS`, `ProxyID`, `Caller`, `ParseIdentity`, `Admit`, `ForwardedKeys`, `Forwarded`, `ToBackend`, `Dial`

**Purpose.** The runtime of a gateway another domain's services call (`(w17.private_api)`), never
a person: who may connect, who the call is for, what the gateway passes on to its backend. Every
hop is mutual TLS on a private PKI separate from the internal-mesh switch:

```
caller bundle ──mTLS──▶ private proxy ──mTLS──▶ <domain>-gateway-private ──▶ backend
(its identity leaf)     (verifies the caller,     (accepts the proxy only,
                         sets x-w17-caller)        reads the caller, admits its domain)
```

An identity is a certificate's URI SAN, `spiffe://w17/<domain>/<bundle>`. The generated private
gateway calls `ServerTLS` for its listener, then per call `Caller`, `Admit` against the surface's
`callers`, `Forwarded` and `ToBackend`; a caller reaches a surface with `Dial`; the container's
health probe dials its own listener with `SelfTLS`.

**Configuration.**

| Setting | Default | Invalid or edge values |
|---|---|---|
| `W17_PRIVATE_TLS_CERT` / `W17_PRIVATE_TLS_KEY` | — (required) | missing, unreadable or not a key pair → error from `ServerTLS`, `ClientTLS`, `SelfTLS`, `Dial`; nothing listens or dials |
| `W17_PRIVATE_TLS_CA` | — (required) | missing, unreadable, or holding no PEM certificate → the same error |
| `W17_PRIVATE_PROXY_ID` | `spiffe://w17/proxy/private` | surrounding space ignored; any other value is the only proxy identity the gateway accepts |
| `W17_INTERNAL_TLS` | — | not read: a private hop is mutual TLS whatever the mesh switch says |
| `Dial` address | `<domain>-private:50061` (`DefaultAddr`) | no port → error; a host that does not resolve → one warning at dial time naming the host and the private proxy |

**Shares.** `principal.ForwardToOutgoing` (I12) on `Dial`'s interceptors; the principal key names in
`ForwardedKeys`; `tooling/certgen.EnsureIdentity` mints the dev PKI.

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| S23.1 | The gateway listener (`ServerTLS`) MUST require a client certificate verified against the private CA: a client with none, or with one from another CA, MUST NOT complete the handshake. | `TestCallerOnlyThroughTheProxy`, `TestServerTLS_RefusesAClientOutsideThePrivateCA` |
| S23.2 | `Caller` MUST answer `Unauthenticated` unless the call came over verified TLS from a peer whose certificate carries the proxy identity (`ProxyID`, `W17_PRIVATE_PROXY_ID` when set) AND carries exactly one `x-w17-caller` value that parses as `spiffe://w17/<domain>/<bundle>`: no peer, a non-TLS or unverified peer, another identity (a caller dialling the gateway directly), no value, two values or a malformed one are all refused. | `TestCallerOnlyThroughTheProxy`, `TestCaller_RefusesAllButOneWellFormedCallerFromTheProxy`, `TestCaller_RefusesACallWithoutAVerifiedTLSPeer`, `TestAdmitAndParse` |
| S23.3 | `Admit` MUST answer `PermissionDenied` for a caller whose domain is not in the surface's callers. | `TestAdmitAndParse` |
| S23.4 | `Forwarded` MUST pass on only the `ForwardedKeys` (request facts a calling gateway states) and drop every other key, the identity stamps (`x-w17-user`, `x-w17-scope-*`, `w17-label-*`), `x-w17-caller-domain` and credentials among them; a product key naming any domain other than the caller's MUST be `PermissionDenied`. | `TestForwarded`, `TestForwarded_RefusesAnyForeignProductValue`, `TestForwardedKeys_IsExactlyTheStatedFacts` (the exact `ForwardedKeys` set; the device id and the data scope never cross), `TestForwarded_CarriesThePersonsLanguage` (`w17-language` and `w17-format-locale` cross, so a refusal the backend renders is in the person's language) |
| S23.5 | `ToBackend` MUST stamp the admitted caller's domain as `x-w17-caller-domain` — written only by the private gateway — beside the forwarded facts. | `TestForwarded` |
| S23.6 | `SelfTLS` MUST accept only this bundle's own listener: a chain verifying against the private CA AND a leaf carrying this bundle's URI SAN; a foreign CA's leaf with the same URI, or the private CA's leaf of another bundle, MUST be refused; a leaf with no URI SAN MUST be an error. No host name is checked (a production identity need carry no DNS SAN). | `TestSelfTLS_AcceptsOnlyThisBundlesListener` |
| S23.7 | `ServerTLS`, `ClientTLS`, `SelfTLS` and `Dial` MUST refuse to build without the whole material: a missing variable, an unreadable CA, a CA without a PEM certificate, an unreadable key. | `TestMaterialIsRequired`, `TestMaterial_RefusesWhatIsMissingOrUnreadable` |
| S23.8 | `Dial` MUST present this bundle's leaf, verify the surface's certificate against the private CA under the address's host name (a server of another CA is refused), and relay the gateway's stamps of the incoming call onto the outgoing one (I12). | `TestDialRelaysTheGatewaysStamps`, `TestDial_RefusesAServerOutsideThePrivateCA` |
| S23.9 | A surface host that does not resolve MUST be said once, at dial time, naming the host and the private proxy; an IP address or a resolving host MUST say nothing. | `TestWarnUnresolvable` |
| S23.10 | The private hop MUST be mutual TLS whatever `W17_INTERNAL_TLS` says: the listener requires and verifies a client certificate and a caller presents its leaf with the switch off. | `TestMTLSWhateverTheMeshSwitchSays` |

**Deliberate limits.**
- The proxy is trusted for the caller's identity: the gateway reads `x-w17-caller` from the proxy's connection and cannot re-verify the caller's certificate itself. That the proxy drops a client's own `x-w17-caller` and is the only route to the gateway is the proxy's and the deployment's guarantee, not this package's.
- The trust level of each forwarded fact (`x-w17-host`, `x-w17-org-from`, audience keys) is what an admitted domain's gateway states; the surface does not check them beyond the product key.
- No certificate revocation: a leaf of the private CA is valid until it expires.

## S24. Business companion process

**Code.** `go/service/bizcompanion/main.go` — `Main`, `Component`, `ListenAddr`, `ServiceName`, `ManifestEnv`, `ShutdownTimeout`

**Purpose.** The whole `main` of the split business-companion bundle: the Go process that serves a
non-Go business tier's egress clients and upload file stores (`W17Files`, D13) over gRPC, read from
the business bundle's manifest. It is assembled from the same parts as a generated service process:
the `health` subcommand (S16), the supervisor (S1) and the gRPC component (S5).

**Configuration.**

| Setting | Default | Invalid or edge values |
|---|---|---|
| `W17_COMPANION_MANIFEST` (`ManifestEnv`) | required | empty → error naming it; a manifest without a `companion` section → error ("needs no companion") |
| `<PREFIX>_BUSINESS_COMPANION_LISTEN_ADDR` (`ListenEnv`) | `:50051` | one function (`ListenAddr`) for the server and for `health`, so the probe asks the port the server bound |
| telemetry | service name `<domain>-business-companion`; `W17_SERVICE_VERSION`, `W17_ENV`, `W17_SENTRY_DSN`, `W17_OTEL_ENDPOINT` read directly | `SampleRate`, `EnableMetrics` and `ConfigAttrs` are left at their defaults (every trace sampled, no metrics listener, no config attributes); the S19 environment fallbacks (`OTEL_SERVICE_NAME`, `OTEL_EXPORTER_OTLP_ENDPOINT`, `W17_OTEL_TLS`) apply |
| drain | `ShutdownTimeout` 10s | — |

**Shares.** Everything S1, S5 and S19 share; the secret chain (D17) for the egress clients' DSNs.

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| S24.1 | `<binary> health` MUST probe the companion's gRPC listener (S16, `Final: true`) without reading secrets or starting a server; otherwise the companion MUST serve under `bootstrap.Run` with `runtime.GRPCComponent` (internal TLS, health, recovery, the per-RPC span) until SIGINT/SIGTERM, closing what `Register` opened in its shutdown hook. | `TestMainServesAndProbes` |
| S24.2 | A missing manifest variable, or a manifest whose business tier needs no companion, MUST be an error before anything is served. | `TestMainRefusals` |

**Deliberate limits.**
- Its telemetry surface is narrower than a generated main's (see the configuration table); a deployment that needs sampling or a metrics listener on the companion has no knob for it.

