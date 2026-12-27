# Events, identity and language

How events are emitted, carried and delivered, how the verified caller travels
between tiers, how permissions are checked, and how messages are translated and
formatted. Includes the eventbus-backed server-sent-events hub, because it is the
eventbus's live fan-out consumer. Packages: `go/lib/eventbus`, `go/lib/restgw`
(event hub only), `go/lib/principal`, `go/lib/acllock`, `go/lib/i18n`,
`go/lib/typere`, `go/lib/randstr`, `go/lib/eventlog`, `go/lib/pluginhook`.

## Features

| ID | Feature | Code |
|---|---|---|
| I1 | Dispatcher contract (emit side) | `go/lib/eventbus/dispatcher.go` — `Dispatcher.Dispatch`; `go/lib/eventbus/names.go` — `ValidateChannel`, `ValidateTopic` |
| I2 | Subscriber contract | `go/lib/eventbus/subscriber.go` — `SubscriberFactory`, `Subscribe`, `Drain`, `MatchGlob`, `recoverHandler` |
| I3 | Delivery modes (queue and fan-out) | `go/lib/eventbus/subscriber.go` — `DeliveryMode`, `DeliveryQueue`, `DeliveryFanOut` |
| I4 | In-memory transport | `go/lib/eventbus/memory.go` — `MemoryBus`, `MemoryBusOptions` |
| I5 | NATS JetStream transport | `go/lib/eventbus/nats.go` — `NatsBus`, `NatsBusOptions`; `go/lib/eventbus/retry.go` — `ChannelRetry`; `go/lib/eventbus/retention.go` — `StreamRetention` |
| I6 | Redis Streams transport | `go/lib/eventbus/redis.go` — `RedisBus`, `RedisBusOptions` |
| I7 | Bus observability | `go/lib/eventbus/observability.go` — `Observer`, `ObserverWithLatency`, `DefaultObserver`, `NopObserver` |
| I8 | Event context: metadata, labels, invalidate | `go/lib/eventbus/eventctx.go` — `MetadataFromContext`, `LabelsFromContext`; `go/lib/eventbus/w17invalidate.go` — `EmitInvalidate` |
| I9 | Server-sent-events fan-out hub | `go/lib/restgw/w17events_eventbus.go` — `EventbusEventSource`, `entitled`; `go/lib/restgw/w17events.go` — `HandleW17Events` |
| I10 | Principal, read side | `go/lib/principal/principal.go` — `UserID`, `Envelope`, `Scope`, `Label`; `go/lib/principal/device.go` — `DeviceID` |
| I11 | Principal, gateway side | `go/lib/principal/gateway.go` — `SanitizeGatewayMD`, `WithGatewayMD`; `go/lib/principal/reserved.go` — `IsGatewayOwnedKey` |
| I12 | Principal relay | `go/lib/principal/principal.go` — `ForwardToOutgoing` |
| I13 | Permission lock and checks | `go/lib/acllock/allocator.go` — `Allocate`; `go/lib/acllock/bits.go` — `HasPermission`, `HasAnyPermission`, `HasAllPermissions`, `HasAllPermissionsStrict`, `GrantAll`, `IDByString` |
| I14 | Message catalogs and translation | `go/lib/i18n/i18n.go` — `Register`, `RegisterCatalog`, `RegisterDir`, `SetDefaultLanguage`, `T`, `LocaleFromContext`; `go/lib/i18n/pocheck.go` — `ValidatePO` |
| I15 | Number and date formatting | `go/lib/i18n/formats.go`, `formatnum.go`, `formatdate.go`, `formatlocale.go` — `FormatLocaleFromContext` |
| I16 | Catalog tooling | `go/lib/i18n/extract.go`, `harvest.go` — `MarshalPO`, `MergePO`, `HarvestEnumLabels` |
| I17 | Shared value validators | `go/lib/typere/typere.go` — `UUID`, `Slug`, `URL`, `MAC`, `ValidEmail`, `FitsDecimal` |
| I18 | Random tokens | `go/lib/randstr/randstr.go` — `Token` |
| I19 | Request event pipeline | `go/lib/eventlog/pipeline.go` — `New`, `Pipeline.Submit`, `Pipeline.Close`, `Batch` |
| I20 | Request event recorder | `go/lib/eventlog/recorder.go` — `Open`, `NewRecorder`, `Surface`, `Record`; `http.go` — `HTTPMiddleware`, `Begin`; `conn.go` — `Surface.Conn`; `natssink.go` — `NATSSink`, `EnsureStream`; `redisstream.go` — `RedisSink`; `otel.go` |
| I21 | Request event consumers | `go/lib/eventlog/consumer.go` — `MarketingConsumer`, `AuditConsumer`, `Consumers`, `DecodeBatch` |
| I22 | Plugin hooks | `go/lib/pluginhook/pluginhook.go` — `Conn`, `Lazy`, `Late`, `Unary`, `ErrNotConnected` |

---

## I1. Dispatcher contract (emit side)

**Code.** `go/lib/eventbus/dispatcher.go` — `Dispatcher.Dispatch(ctx, channel, topic, envelope)`; `go/lib/eventbus/names.go` — `ValidateChannel`, `ValidateTopic`, `ErrInvalidChannel`, `ErrInvalidTopic`

**Purpose.** The one call every generated emit helper makes. Emit is
fire-and-forget: the RPC has already answered, and generated helpers discard the
returned error.

**Configuration.** None on the interface; each transport has its own options (I4–I6).
One name rule holds on every transport, the in-memory one included:

| Name | Rule | Invalid values |
|---|---|---|
| Channel | 1–200 characters of `A–Z a–z 0–9 _ -` (`ValidateChannel`) | refused with `ErrInvalidChannel` at `Subscriber`, at `Dispatch`, and for the keys of `ChannelRetries` at construction |
| Topic | `.`-separated non-empty segments without whitespace, control characters, `*` or `>` (`ValidateTopic`) | refused with `ErrInvalidTopic` at `Dispatch`; an empty topic is invalid |

**Shares.** Every transport; the `Observer` (I7), which is the only record of a
failure; the commit hook in `go/service/tx/txregistry/txregistry.go`, which runs
the emit after the database commit.

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| I1.1 | A marshal or publish failure MUST be returned to the caller and reported to the configured Observer. | `TestRedisBus_DispatchError` |
| I1.2 | The publish MUST be detached from the request's cancellation (`context.WithoutCancel`), so an emit after the RPC answered still goes out; on the broker transports it is bounded by `PublishTimeout` instead (I5.15, I6.10). | `TestNatsBus_DispatchDetachesCanceledCtx_Embedded`, `TestRedisBus_DispatchDetachesCanceledCtx_Embedded`, `TestMemoryBus_ContextDetached` |
| I1.3 | The default Observer MUST log every emit failure, delivery failure and drop with channel and topic, and report it to the error reporter. Successes are silent. | `TestDefaultObserver_EmitFailureLeavesATrace`, `TestMemoryBus_ObserverNilDefaults` |
| I1.4 | An event MUST NOT be lost without a trace on any transport, in any bus state. | `TestMemoryBus_DispatchAfterDrainIsRefused`, `TestDispatchAfterClose_IsAnErrorOnEveryTransport`, `TestNatsBus_ClosedForGoodIsSaidAndFailsDispatchAtOnce` |
| I1.5 | An empty topic MUST be refused on every transport with `ErrInvalidTopic` and reported through `OnEmitFailure`. | `TestDispatch_EmptyTopicRefusedOnEveryTransport` |
| I1.6 | A channel or topic that breaks the name rule MUST be refused identically on every transport, before any broker call, at both `Subscriber` and `Dispatch`; the names generated surfaces use MUST stay valid. | `TestChannelNameRefusedOnEveryTransport` |
| I1.7 | The channel names `w17` and `w17_*` (any case) MUST be refused: the request event stream owns the `w17.requests.>` subjects and the `W17_REQUESTS` stream. | `TestValidateChannel_ReservedW17` |

**Deliberate limits.**
- No transactional outbox. The event is published after the commit by the
  committing goroutine; a crash or broker outage between commit and publish loses
  it (producer side is at-most-once). The Observer line is the only record.
- Publishing runs on the committing goroutine, so a slow broker adds to commit latency, at most
  `PublishTimeout` per event on the broker transports.

---

## I2. Subscriber contract

**Code.** `go/lib/eventbus/subscriber.go` — `SubscriberFactory.Subscriber`, `Subscribe`, `Drain`, `MatchGlob`, `recoverHandler`, `recoverLoopTick`, `ErrBusClosed`, `ErrSubscriberDraining`; `go/lib/eventbus/permanent.go` — `Permanent`, `IsPermanent`

**Purpose.** `Subscriber(ctx, channel)` hands out one subscriber per channel;
`Subscribe(ctx, topicFilter, handler)` starts delivery; `Drain(ctx)` stops it and
waits for in-flight handlers. The generated dispatcher subscribes with `**` and
re-applies each subscription's glob itself.

The topics whose first segment is `w17` are reserved for the platform's own
messages (`w17.invalidate`), which are not the domain's envelope. A wildcard
never matches them, so a domain subscriber on `**` never receives a message it
cannot decode; the server-sent-events hub, which forwards them, subscribes with
`EveryTopic`.

**Configuration.** Glob syntax for `topicFilter`: `*` is one segment, `**` is zero
or more segments, a literal matches exactly; an empty filter matches only an
empty topic. The empty topic has no segment, so only the empty filter, `**` and
`EveryTopic` match it; a filter with a `*` never does. A reserved `w17.*` topic is matched only by a filter whose first
segment is literally `w17`, or by `EveryTopic` (`>`), which matches every topic.

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| I2.1 | `MatchGlob` MUST implement the glob syntax above. | `TestMatchGlob` |
| I2.2 | Every transport MUST honour `topicFilter` identically, so a hand-written subscriber receives only matching topics. | `TestMemoryBus_TopicFilterMatches`, `TestTopicFilter_Memory`, `TestTopicFilter_Nats_Embedded`, `TestTopicFilter_Redis_Embedded` |
| I2.3 | `Subscriber()` after `Close` MUST return `ErrBusClosed`, checked atomically with registration. | `TestNatsBus_SubscriberAfterCloseRefused_Embedded`, `TestRedisBus_SubscriberAfterCloseRefused_Embedded` |
| I2.4 | `Subscribe()` after `Drain` MUST return `ErrSubscriberDraining`, checked atomically with registration. | `TestNatsSubscriber_SubscribeAfterDrainRefused_Embedded`, `TestRedisSubscriber_SubscribeAfterDrainRefused_Embedded`, `TestMemoryBus_SubscribeAfterDrainIsRefused` |
| I2.5 | A handler panic MUST become a delivery error (retry or dead-letter on brokers) and be reported; it MUST NOT crash the process. The in-memory transport recovers and reports it only: no retry, no dead letter (I4.2). | `TestRecoverHandler_PanicBecomesError`, `TestHandlerPanic_IsRetriedThenDeadLettered`, `TestHandlerPanic_MemoryTransportRecoversAndReportsOnly` |
| I2.6 | A panic in loop plumbing MUST be recovered. | `TestRecoverLoopTick_RecoversPanic` |
| I2.7 | A reserved `w17.*` topic MUST NOT reach a subscription whose filter reaches it only through a wildcard (`**`, `*`), on every transport; a filter naming `w17` literally, and `EveryTopic`, MUST receive it. | `TestReservedTopic_Memory`, `TestReservedTopic_Nats_Embedded`, `TestReservedTopic_Redis_Embedded`, `TestMatchGlob_ReservedTopic` |
| I2.8 | A handler error wrapped with `Permanent` MUST be dead-lettered on the attempt that returned it, on every broker transport, through the same dead-letter path and `OnDrop(max_deliver_exceeded)` as a delivery at its cap; a dead-letter write that fails MUST leave it for redelivery, as at the cap. `errors.Is`/`errors.As` MUST see through the wrapper, and `Permanent(nil)` MUST be nil. The in-memory transport reports it through `OnDeliverFailure` like any error (I4.2). | `TestPermanent_DeadLettersOnFirstAttempt_Embedded`, `TestServiceBus_PermanentDeadLettersAtOnce`, `TestPermanent_WrapsTransparently` |
| I2.9 | `ScopeFrom` (a subscription's `scope_from`) MUST hold the handler's context to the payload's organization under every named scope, incoming and outgoing, touching no other key; it MUST refuse with a `Permanent` `ErrScopeFrom` an empty organization, an emitter that carried one of the scopes with another organization, and an emitter that carried neither an organization scope nor a verified user (`x-w17-user`). | `TestScopeFrom` |

---

## I3. Delivery modes (queue and fan-out)

**Code.** `go/lib/eventbus/subscriber.go` — `DeliveryMode`, `DeliveryQueue`, `DeliveryFanOut`

**Purpose.** Decides how replicas of one surface share a channel.

**Configuration.**

| Setting | Default | Invalid or edge values |
|---|---|---|
| `NatsBusOptions.Delivery`, `RedisBusOptions.Delivery` | `DeliveryQueue` (zero value): competing consumers, one message to one replica, starts from retained backlog | — |
| `DeliveryFanOut` | — | one consumer identity per process; every replica gets every message; starts at new messages only |
| `InstanceID` | empty → `hostname-pid-random` | sanitised to `[A-Za-z0-9_-]`; ignored in queue mode |

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| I3.1 | Queue mode: a surface deployed after its producer MUST process the retained backlog. | `TestNatsBus_StartPosition_Embedded`, `TestRedisBus_StartPosition_Embedded` |
| I3.2 | Fan-out mode: every replica MUST receive every message; history MUST NOT be replayed into a new process. | `TestNatsBus_DeliveryMode_ReplicaFanOut_Embedded`, `TestRedisBus_DeliveryMode_ReplicaFanOut_Embedded`, `TestNatsBus_StartPosition_Embedded`, `TestRedisBus_StartPosition_Embedded` |
| I3.3 | A fan-out NATS consumer MUST be ephemeral and reaped by the server 5 minutes after it stops pulling; a fan-out Redis group MUST be destroyed on `Close`. | `TestNatsBus_FanOutConsumerIsEphemeralAndReaped_Embedded`, `TestRedisBus_FanOutGroupDestroyedOnClose_Embedded` |
| I3.4 | After transient link loss shorter than the client's reconnect budget, a fan-out subscriber MUST receive the backlog since disconnect. | `TestFanOut_BacklogSinceDisconnectArrivesAfterReconnect` |

**Deliberate limits.**
- A restarted process gets a new fan-out identity starting at "new"; events emitted while it was down are not seen.
- Fan-out Redis groups of a process killed without `Close` remain (stream metadata only).
- An event hub (I9) needs fan-out; queue mode would split its audience between replicas. `Delivery` is per bus and nothing in the SDK refuses a mismatch: a surface that needs both modes (a hub and a queue subscriber) builds two buses. The generated main builds the hub's bus in fan-out.

---

## I4. In-memory transport

**Code.** `go/lib/eventbus/memory.go` — `MemoryBus`, `MemoryBusOptions`

**Purpose.** In-process loopback for memory-transport channels; implements both
`Dispatcher` and `SubscriberFactory`. Dispatch marshals, snapshots matching
handlers and runs one goroutine per matching handler per event. Each handler runs
with the context its `Subscribe` call was given, detached from its cancellation, as
a broker delivery would; the emitter's context reaches no handler, so a subscriber
sees only what the envelope carries.

**Configuration.**

| Setting | Default | Invalid or edge values |
|---|---|---|
| `BufferSizes map[channel]int` | absent → unbounded | `<= 0` → unbounded. Bounded: a per-channel semaphore limits concurrent handler invocations |
| `BlockTimeout` | 100 ms | `<= 0` → 100 ms. Dispatch blocks up to this per matching handler, then drops (`Drops()`, `OnDrop(buffer_full)`) |
| `Observer` | `DefaultObserver` | nil → default |

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| I4.1 | Round trip and topic filtering MUST work; channels MUST be isolated; several subscribers per channel MUST each receive the event. | `TestMemoryBus_RoundTrip`, `TestMemoryBus_TopicFilterMatches`, `TestMemoryBus_ChannelIsolation`, `TestMemoryBus_MultipleSubscribersPerChannel`, `TestMemoryBus_EmptyChannel` |
| I4.2 | Delivery is at-most-once with no retry; a handler error MUST be reported through `OnDeliverFailure`. | observer tests in `go/lib/eventbus/observability_test.go` |
| I4.3 | Handlers MUST survive request cancellation. | `TestMemoryBus_ContextDetached` |
| I4.4 | Drain MUST wait for in-flight handlers, bounded by its context. | `TestMemoryBus_DrainWaitsForInflight`, `TestMemoryBus_DrainTimeout` |
| I4.5 | Concurrent subscribe and dispatch MUST be race-free. | `TestMemoryBus_ConcurrentSubscribeAndDispatch` |
| I4.6 | Bounded channels MUST accept under capacity, drop after `BlockTimeout`, and be isolated per channel; unbounded is the default. | `TestMemoryBus_BufferUnboundedDefaults`, `TestMemoryBus_BufferDropsAfterTimeout`, `TestMemoryBus_BufferAcceptsUnderCapacity`, `TestMemoryBus_BufferPerChannelIsolation` |
| I4.7 | A Dispatch after Drain MUST return `ErrBusDraining` and fire `OnEmitFailure`; `OnEmitSuccess` fires only once the fan-out is admitted. | `TestMemoryBus_DispatchAfterDrainIsRefused` |
| I4.8 | `Subscribe` after Drain MUST return `ErrSubscriberDraining`, checked under the same lock as the registration. | `TestMemoryBus_SubscribeAfterDrainIsRefused` |
| I4.9 | Drain of any subscriber MUST apply to the whole bus: after it, `Dispatch` on every channel, including channels the drained subscriber never served, is refused with `ErrBusDraining`. | `TestMemoryBus_DispatchAfterDrainIsRefused` |
| I4.10 | A handler MUST run with its subscription's context and MUST NOT see the emitter's context values or its incoming or outgoing metadata (transaction id, principal, scopes). | `TestMemoryBus_HandlerContextIsNotTheEmitters` |
| I4.11 | A dispatch that matches no subscribed handler MUST fire `OnDrop(no_handler)`; the default Observer MUST log it once per channel and topic, not report every emit. | `TestMemoryBus_DispatchWithNoMatchingHandlerIsADrop`, `TestDefaultObserver_NoHandlerDropIsLoggedOncePerTopic` |

**Deliberate limits.**
- No ordering between events: each delivery is an independent goroutine. There is no `ChannelConcurrency` (I5): deliveries of one channel already overlap, capped by `BufferSizes` when set (`TestMemoryBus_DeliveriesOfOneChannelOverlap`).
- Unbounded mode (the default) has no backpressure: a slow handler under sustained emit grows goroutines.
- Bounded mode blocks the emitting (committing) goroutine for up to `BlockTimeout` × matching handlers.
- Drain is bus-wide, not per channel: draining any subscriber of a memory bus ends delivery on all its channels.

---

## I5. NATS JetStream transport

**Code.** `go/lib/eventbus/nats.go` — `NatsBus`, `NewNatsBus`, `NatsBusOptions`; `go/lib/eventbus/retry.go` — `ChannelRetry`

**Purpose.** Broker transport with at-least-once delivery and a dead-letter
stream. Channel → stream `<channel>` with subjects `<channel>.>`; topic → subject
`<channel>.<topic>`; consumer name `<DurablePrefix>-<channel>[-<filter>][-<InstanceID>]`.
A consumer reads only the subjects its topic filter can match: a literal or `*`
segment maps to itself, a trailing `**` to `<prefix>` plus `<prefix>.>`; a filter
the subject syntax cannot express exactly (`**`, `EveryTopic`, `**` before the last
segment) reads `<channel>.>`.
In the filter part letters and digits are kept, `.` becomes `_`, and every other
byte is escaped behind `-` (`*` → `-s`, `_` → `-u`, `-` → `-d`, any other byte →
`-xHH`), so distinct filters always get distinct consumers.

**Configuration.**

| Setting | Default | Invalid or edge values |
|---|---|---|
| `DSN` | required | must start with `nats://` or `tls://` |
| `ConnectWait` | 0 → 30 s (`DefaultConnectWait`) | how long `NewNatsBus` retries a broker it cannot reach; negative → one attempt; a broker that answers and refuses fails at once |
| `DurablePrefix` | required | prefixes every consumer name; letters, digits, `_` and `-` only, refused at construction otherwise |
| `Domain` | empty → no stamp, no filtering | letters, digits, `_` and `-` only, refused at construction otherwise; set → every emit carries header `W17-Domain`, and a delivery stamped with another domain is acked without calling the handler (logged once per channel and domain). The business runtimes (TypeScript, Python, Rust) stamp the manifest's domain the same way on every publish |
| `Delivery`, `InstanceID` | see I3 | — |
| `DefaultMaxDeliver` | 0 → 3 | negative passed to JetStream unchanged |
| `DefaultAckWait` | 0 → 30 s | negative passed to JetStream unchanged |
| `ChannelRetries map[channel]ChannelRetry` | none | a zero field inherits the default; a key that breaks the channel rule is refused at construction |
| `ChannelRetry.Backoff` | `BackoffNone`: redelivered at once (NATS) or once idle `AckWait` (Redis) | `BackoffConstant` waits `AckWait`, `BackoffLinear` attempt × `AckWait`, `BackoffExponential` 2^attempt × `AckWait`; every delay is capped at `MaxBackoff` (5 min). NATS applies it with `NakWithDelay`; ignored by a fan-out subscription |
| `ChannelRetry.Topics map[topic]TopicRetry` | none: every topic retries as its channel | keyed by exact topic. `MaxDeliver` can only lower the channel's (a higher value is the channel's, because the broker consumer stops at the channel's cap); `AckWait` is the base of the topic's `Backoff`, not the attempt timeout (the consumer has one); `Backoff` overrides the channel's. A delivery past the topic's cap is dead-lettered without running the handler |
| `ChannelConcurrency map[channel]int` | none: every channel delivers one message after another | missing, `0`, `1` or negative → one at a time (the path before the option); `N > 1` → up to N handlers of one subscription at once. A key that breaks the channel rule is refused at construction. Shared with the Service Bus adapter, which takes the same options |
| `PublishTimeout` | 0 → 2 s (`DefaultPublishTimeout`) | one bound over the stream check, the publish and the acknowledgement |
| `Retention StreamRetention{MaxAge, MaxMsgs}` | `MaxAge` 0 → 7 days (`DefaultStreamMaxAge`), no count limit | negative `MaxAge` → no age limit; `MaxMsgs <= 0` → no count limit. Applied to every channel stream the bus ensures, oldest discarded first |
| `DLQRetention StreamRetention` | `MaxAge` 0 → 30 days (`DefaultDLQMaxAge`), no count limit | as `Retention`, for every dead-letter stream |
| `Observer` | `DefaultObserver` | nil → default |

**Behaviour.**
- Handler success → `Ack`; error → `Nak` → redelivery until `MaxDeliver`.
- Each pull asks for one message, and the next pull goes out only after the
  callback for the previous one returned, so no message waits in the client while
  its `AckWait` runs: `AckWait` bounds the handler's own attempt.
- With `ChannelConcurrency` N > 1 the callback hands each message to a goroutine of
  its own (holding one of N slots until it is settled) and returns only once a slot
  is free, so the next one-message pull goes out only when its message can start at
  once. Every delivery settles on its own as above (ack, Nak with backoff, claim and
  dead letter, Observer, attempt deadline, in-flight mark), and `Drain` waits for every
  one of them.
- A handler error wrapped with `Permanent` is dead-lettered on that attempt, through
  the same claim and dead-letter path as the final attempt (I2.8).
- On the final attempt a failed message is dead-lettered to stream `<channel>_dlq`
  (subjects `_dlq.<channel>[.<topic>]`) after claiming its terminal outcome in a
  broker-side KV bucket (`w17_eventbus_dlq_claims`, TTL 1 h), then acked.
- A handler that never completes its last attempt is dead-lettered through the
  `MAX_DELIVERIES` advisory, consumed by a queue group so one replica acts, after
  the same claim.
- DLQ broker operations retry 3 times with 200 ms backoff.
- Each subscription's topic filter is applied with `MatchGlob` to the delivered topic; a non-matching
  message is settled without invoking the handler. Each filter has its own consumer.
- A publish that finds no stream drops the cached entry, re-creates the stream and publishes once more.
- Consume errors that can mean the consumer is gone (deleted, not found, no responders, missed
  heartbeats) start one recovery per subscription: unless the consumer was reported deleted, it is
  looked up first and a transient error changes nothing; otherwise the stream, dead-letter stream
  and claim bucket are re-ensured, the consumer re-created and a new pull loop swapped into the
  subscription under the subscriber lock. Recovery retries until it succeeds or the subscriber drains.
  A recovery that re-created the consumer before `Subscribe` registered the subscription waits for
  the registration, then swaps its loop in.
- `Drain` stops each pull loop by draining it, not stopping it: messages already prefetched into
  the client still reach the consume callback, which Naks them, and `Drain` returns once that
  buffer is empty (bounded by its context). They go back to the broker at once instead of waiting
  out `AckWait`.
- Broker down later: the client reconnects and logs each state change; when it
  gives up, a "closed for good" line is logged and an error reported, and every later
  `Dispatch` fails at once with `ErrConnectionClosed` through `OnEmitFailure`.

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| I5.1 | Options MUST be validated at construction (DSN scheme, required prefix); naming MUST follow the mapping above. | `go/lib/eventbus/nats_test.go` |
| I5.2 | Delivery MUST be at-least-once: a failed handler is redelivered up to `MaxDeliver`, with per-channel retry overrides. | `TestNatsBus_HandlerErrorRedelivers_Embedded`, `TestNatsBus_ChannelRetriesOverride_Embedded` |
| I5.3 | `OnDrop(max_deliver_exceeded)` MUST fire only after the payload is in the DLQ; a failed DLQ write MUST report `OnDeliverFailure` and Nak instead. | `TestNatsBus_DLQRouting_Embedded`, `TestNatsBus_FailedDLQWriteIsAFailureNotADrop_Embedded`, `TestNatsSubscriber_RouteToDLQ_BrokerFreeGuards` |
| I5.4 | Exactly one terminal outcome per message across replicas (DLQ or success), including for slow handlers. | `TestNatsBus_MaxDeliverAdvisory_SingleReplicaRoutes_Embedded`, `TestNatsBus_SlowSuccessNotDropped_Embedded`, `TestNatsBus_SlowFailureAtCapStillDLQs_Embedded`, `TestNatsBus_AdvisoryWhileBuffered_NoDropPlusSuccess_Embedded`, `TestNatsBus_CrossReplicaAdvisory_NoDropPlusSuccess_Embedded` |
| I5.5 | Deliveries that arrive during drain MUST be Nak'd for redelivery, not dropped. | `TestNatsBus_DeliveryDuringDrainIsHandedBack_Embedded`, `TestNatsBus_DrainDuringDelivery_NoWaitGroupRace_Embedded`, `TestNatsSubscriber_AdvisoryRespectsDraining` |
| I5.6 | `Close` MUST drain all subscribers, then close the connection; a handler still running when `Close`'s context ends MUST be returned as an error wrapping the context's, naming the channel. It MUST be idempotent and MUST NOT produce error-level callbacks for its own close. | `TestNatsBus_CloseAtShutdownIsNotAnError`, `TestNatsBus_CloseIdempotent_Embedded`, `TestBusClose_WaitsForAnInFlightHandler`, `TestBusClose_ReportsADrainThatTimedOut` |
| I5.7 | A broker outage MUST be logged. | `TestNatsBus_ABrokerOutageIsStillHeard` |
| I5.8 | Consume-loop errors MUST be logged. | `TestNatsConsumeFailureIsLogged` |
| I5.9 | `NewNatsBus` MUST retry a broker it cannot reach for `ConnectWait` and then fail; a broker that refuses MUST fail at once; the error MUST NOT carry the DSN's credential, a DSN that does not parse included. | `TestNewNatsBus_UnreachableBrokerFails` (`ConnectWait: -1`), `TestNewNatsBus_GivesUpAfterConnectWait_WithoutTheToken`, `TestNewNatsBus_ABadDSNIsNotEchoedWithItsPassword` |
| I5.10 | After a stream or consumer is lost under a live bus (stream deleted, broker recreated without its JetStream state), emit and consume MUST recover without a process restart. | `TestNatsBus_RecoversFromStreamLoss_Embedded`, `TestNatsBus_EmitOnlyProcessRecreatesALostStream_Embedded`, `TestNatsBus_RecoversFromBrokerRecreated_Embedded` |
| I5.11 | After the client stops reconnecting, the bus MUST log a "closed for good" line, report an error, and fail every later `Dispatch` at once through `OnEmitFailure`. | `TestNatsBus_ClosedForGoodIsSaidAndFailsDispatchAtOnce` |
| I5.12 | Channel and topic names MUST be valid on every transport or be refused before use; `DurablePrefix` and the keys of `ChannelRetries` MUST be checked at construction. | `TestChannelNameRefusedOnEveryTransport`, `TestDispatch_EmptyTopicRefusedOnEveryTransport`, `TestBusConstruction_RefusesInvalidNames` |
| I5.13 | Distinct topic filters on one channel MUST map to distinct consumer names; a plain dotted filter keeps its name. | `TestSanitizeDurableSuffix_Injective`, `TestSanitizeDurableSuffix`, `TestTopicFilter_Nats_Embedded` |
| I5.14 | Every channel stream and dead-letter stream the bus ensures MUST carry the configured retention limits, or the defaults when none are configured. | `TestNatsBus_StreamRetention_Embedded` |
| I5.15 | During a broker outage one `Dispatch` MUST fail within `PublishTimeout` rather than hold the committing goroutine for the client's own timeout. | `TestNatsBus_PublishTimeoutBoundsOutage_Embedded` |
| I5.16 | A subscription's consumer MUST be delivered only the subjects its topic filter can match, never the whole channel for a filter with an exact subject form. | `TestNatsBus_NarrowFilterReadsOnlyItsSubjects_Embedded`, `TestNatsFilterSubjects` |
| I5.17 | A message delivered to the client MUST NOT age past `AckWait` before its handler starts: one slow handler MUST NOT cause the messages after it to be redelivered. | `TestNatsBus_QueuedDeliveriesDoNotOverrunAckWait_Embedded` |
| I5.18 | With `Domain` set, a subscriber MUST NOT hand its handler a message stamped with another domain, and MUST deliver an unstamped one; without `Domain` nothing is stamped or filtered. | `TestDomainIsolation_Nats_Embedded`, `TestDomainOption_RefusesAnInvalidName` |
| I5.19 | A consumer recovery that finishes before `Subscribe` has registered the subscription MUST wait for the registration and swap its pull loop in; it MUST NOT stop the new loop and leave the subscription on the lost consumer. | `TestNatsRecoverConsumer_WaitsForTheHandleToBeRegistered` |
| I5.20 | A topic's `MaxDeliver` below its channel's MUST dead-letter the topic's message at the topic's cap, without another handler run; a higher one MUST be treated as the channel's. A `Backoff` MUST space redeliveries as configured, capped at `MaxBackoff`; a fan-out subscription MUST redeliver without backoff and keep the caps. | `TestNatsBus_TopicRetry_Embedded`, `TestRetryPlan_FanOutStripsBackoffKeepsCaps`, `TestRetryPlan_CapsAndShapes`, `TestRetryPlanDelay` |
| I5.21 | With `ChannelConcurrency` N > 1 a subscription MUST run up to N handlers at once and never more, with retry, backoff and dead letter per message; without it (or at 1) delivery MUST stay one at a time. `Drain` MUST wait for every delivery in flight, bounded by its context, and none MAY start after it began. The same MUST hold on Service Bus. | `TestChannelConcurrency_OverlapsUpToN_Embedded`, `TestChannelConcurrency_RetryAndDeadLetterPerMessage_Embedded`, `TestChannelConcurrency_DrainWaitsForEveryInFlightDelivery_Embedded`, `TestServiceBus_ChannelConcurrencyOverlapsAndDrains`, `TestBusConstruction_RefusesInvalidNames` |

**Deliberate limits.**
- No ordering under retry: a Nak'd message is redelivered after later ones. First deliveries within one process arrive in stream order; across queue-mode replicas there is no ordering. With `ChannelConcurrency` above one, deliveries within one process overlap and finish in any order.
- No `InProgress` heartbeat: a handler that runs past `AckWait` can execute concurrently with its redelivery. Handlers must be idempotent.
- One message per pull costs one broker round trip per message; throughput per consumer is bounded by it, `ChannelConcurrency` included: it overlaps the handlers, not the pulls.
- Retention is set by the SDK, not by the operator: every time the bus ensures a stream it
  writes the configured limits (or the defaults), replacing limits set on the broker by other
  means. Set `MaxAge: -1` for no age limit.
- Retention removes messages regardless of whether a consumer has read them; a consumer that is
  down longer than `MaxAge` loses the older backlog.
- Stream names are not namespaced: two domains (or projects) on one broker that declare the same
  channel name share its stream and dead-letter stream, and each process ensuring the stream
  rewrites its retention. `Domain` keeps their envelopes apart at delivery (each subscriber reads
  and settles the other's messages unhandled); it does not separate storage, retention or
  backlog. Renaming the streams would strand every existing deployment's backlog and consumers.

---

## I6. Redis Streams transport

**Code.** `go/lib/eventbus/redis.go` — `RedisBus`, `NewRedisBus`, `RedisBusOptions`

**Purpose.** Broker transport on Redis Streams. Channel → stream key `<channel>`;
each entry `{topic, payload}`, plus `domain` from a bus with a `Domain`; DLQ stream `<channel>.dlq`. A consume loop reads
batches with `XREADGROUP` (block 1 s) and `XACK`s on success; failures stay pending.
While a read of several entries is served, the entries not yet started are
re-claimed to the reader (`XCLAIM … 0 … RETRYCOUNT 1 JUSTID`) every third of
`AckWait`, so their idle time never reaches `AckWait` while they wait their turn.
With `ChannelConcurrency` N > 1 a read asks for no more entries than there are free
slots (and no more than `ReadBatch`), each entry runs on a goroutine of its own and stays
marked in flight until its handler is done, and the claim loop's redeliveries take a
slot each, so no more than N handlers of the subscription run at once.
A claim loop runs every `AckWait`, re-claims pending entries idle at least
`AckWait` (pages of 100, up to 10 pages per tick, each page starting after the
last entry of the previous one), and either re-runs the handler or, at
`MaxDeliver`, copies to the DLQ and acks. Each subscription's topic filter is applied with
`MatchGlob`; a non-matching entry is acknowledged without invoking the handler. The catch-all
filter (`**` or empty) reads through the channel's group; a narrower filter reads through a group
of its own (`<group>-<filter>`, with the filter escaped as in I5), so that acknowledgement never
takes an entry from a sibling subscription it matches. `NewRedisBus` PINGs the broker, bounded by
a timeout, before returning. Each append trims its stream to the retention limits: age with
`MINID ~`, count with `MAXLEN ~`.

**Configuration.**

| Setting | Default | Invalid or edge values |
|---|---|---|
| `DSN` | required | `redis://…` / `rediss://…`, opened by `go/lib/redis`: with `cluster=true` a cluster client that follows the slots from the DSN's host and any `addr=`, else a single-server client. A single-server DSN at a cluster fails on the first key another shard holds with an error that says to add `cluster=true` |
| Server | Redis ≥ 7.0 | the claim loop relies on `XCLAIM` of an entry the stream has trimmed returning nothing and removing it from the pending list; Redis 6 keeps such a row, and the claim loop would offer it again on every tick |
| `GroupPrefix` | required | — |
| `Domain` | empty | as I5: set → every entry carries field `domain`, an entry stamped with another domain is acknowledged without calling the handler |
| `Delivery`, `InstanceID` | see I3 | — |
| `ConsumerName` | hostname | must be unique per process within a prefix |
| `DefaultMaxDeliver` | 0 → 3 | — |
| `DefaultAckWait` | 0 → 30 s | — |
| `ReadBatch` | 0 → 10 | — |
| `ChannelConcurrency` | as I5 | — |
| `ChannelRetries`, `Observer` | as I5 | — |
| `ChannelRetry.Backoff`, `ChannelRetry.Topics` | as I5 | the claim loop re-claims an entry once it has been idle `AckWait`, so a backoff shorter than `AckWait` cannot space retries closer than that; a failed delivery re-claims its own entry to restart the idle time, so the backoff counts from the failure, not from the delivery |
| `PublishTimeout` | 0 → 2 s (`DefaultPublishTimeout`) | bounds one `XADD` and its reply |
| `Retention`, `DLQRetention` | as I5 (7 days and 30 days, no count limit) | applied on each append to the channel stream and to `<channel>.dlq` |

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| I6.1 | Delivery MUST be at-least-once with up to `MaxDeliver` handler attempts, then dead-letter. | `TestRedisBus_HandlerErrorClaimRedelivers_Embedded`, `TestRedisBus_DLQRouting_Embedded`, `TestRedisBus_ChannelRetriesOverride_Embedded` |
| I6.2 | The claim loop MUST NOT reclaim or dead-letter a message whose handler is still running, including queued siblings of the same batch; the guard is per consumer identity. | `TestRedisBus_BatchSiblingIsNotReclaimedWhileQueued`, `TestRedisBus_InFlightGuardIsPerConsumerIdentity_Embedded`, `TestRedisBus_InFlightAtCapNotDLQd_Embedded` |
| I6.3 | A lost group (flush or non-persistent restart) MUST be recreated at `$`; entries between loss and recreation are skipped. | `TestRedisBus_RecoversFromLostGroup_Embedded` |
| I6.4 | Drain of one subscriber MUST leave others running; `Close` MUST be idempotent, and MUST drain and report as I5.6 does. | `TestRedisBus_DrainOneOfTwoSubscribers_Embedded`, `TestRedisBus_CloseIdempotent_Embedded`, `TestBusClose_WaitsForAnInFlightHandler`, `TestBusClose_ReportsADrainThatTimedOut` |
| I6.5 | `NewRedisBus` MUST fail when the broker is unreachable at construction, with any DSN password redacted from the error. | `TestNewRedisBus_UnreachableBrokerFails` |
| I6.6 | Consume-loop and pending-scan errors MUST be logged and reported once per outage, and the recovery logged. | `TestRedisSubscriber_LoopFailuresAreReported` |
| I6.7 | `ReadBatch` and pending lists larger than one page MUST be handled without loss: a claim tick pages on past entries that are not due yet. | `TestRedisBus_ReadBatchAbove100LosesNothing`, `TestRedisBus_BackoffDoesNotHideDueEntries_Embedded` |
| I6.8 | A narrower topic filter MUST read through its own consumer group, so an entry it skips still reaches a sibling subscription on the same channel whose filter matches it. | `TestTopicFilter_Redis_Embedded` |
| I6.9 | Each append MUST trim the stream to the configured age and count limits, or to the default age when none are configured. | `TestRedisBus_StreamRetention_Embedded`, `TestRedisBus_DLQRetention_Embedded` |
| I6.10 | One `Dispatch` MUST fail within `PublishTimeout` when the broker does not answer. | `TestRedisBus_PublishTimeoutBoundsAHangingBroker` |
| I6.11 | An entry queued behind a slow handler in one read MUST NOT be taken over by another replica's claim loop before it starts. | `TestRedisBus_QueuedEntryIsNotTakenOverByAnotherReplica` |
| I6.12 | I5.18 MUST hold on Redis. | `TestDomainIsolation_Redis_Embedded`, `TestDomainOption_RefusesAnInvalidName` |
| I6.13 | An entry without a `topic` field (not an event envelope) MUST NOT reach any handler, the catch-all `**` included; it MUST be acknowledged and reported through `OnDeliverFailure`. | `TestRedisBus_EntryWithoutTopicIsSettledUnhandled_Embedded` |
| I6.14 | I5.20 MUST hold on Redis, a backoff counting from the failed attempt; entries not yet due MUST NOT hide due entries behind them from the claim loop. | `TestRedisBus_TopicRetry_Embedded`, `TestRedisBus_BackoffCountsFromTheFailure_Embedded`, `TestRedisBus_BackoffDoesNotHideDueEntries_Embedded` |
| I6.15 | With `cluster=true` every channel MUST be delivered and claimed again after a failure whichever shard holds its stream; every bus command names one key, so a channel's stream and its `<channel>.dlq` MAY live on different shards. A single-server DSN at a cluster MUST fail naming `cluster=true`. | `TestRedisBus_Cluster_EveryChannelOnEveryShard`, `TestRedisBus_Cluster_ASingleServerDSNSaysToAddCluster` (live, CI's cluster job), `TestOpen_PicksTheClientTheDSNNames`, `TestHint_SaysToAddClusterOnMOVEDOnly` |
| I6.16 | I5.21 and I2.8 MUST hold on Redis; an entry running past `AckWait` under `ChannelConcurrency` MUST NOT be reclaimed or dead-lettered while it runs, and the claim loop's redeliveries MUST stay within the N. | `TestChannelConcurrency_OverlapsUpToN_Embedded`, `TestChannelConcurrency_RetryAndDeadLetterPerMessage_Embedded`, `TestChannelConcurrency_DrainWaitsForEveryInFlightDelivery_Embedded`, `TestPermanent_DeadLettersOnFirstAttempt_Embedded`, `TestRedisBus_ChannelConcurrency_ClaimLoopSkipsInFlight_Embedded`, `TestRedisBus_ChannelConcurrency_RedeliveriesStayWithinN_Embedded` |

**Deliberate limits.**
- Ordering is sequential within one consume loop; retries come later from the claim loop, out of order.
- A failed read backs off 200 ms.
- Redis has no subject filter: every subscription's group reads the whole stream and settles the entries outside its filter.
- The queued-entry refresh is a re-claim to this reader: an entry another replica took over in a refresh tick that came late is taken back.
- Trimming is approximate and happens on append: a stream can hold somewhat more than its limits,
  and an idle stream keeps entries past their age until the next append. With both an age and a
  count limit, the count trim is a best-effort second command.

---

## I7. Bus observability

**Code.** `go/lib/eventbus/observability.go` — `Observer`, `ObserverWithLatency`, `DefaultObserver`, `NopObserver`

**Purpose.** Five callbacks (emit success and failure, delivery failure, drop, and
related), plus optional `ObserverWithLatency.OnDeliverComplete`, fired on success
and failure. `DefaultObserver` logs failures and drops; `NopObserver` is the
explicit silent opt-out. Callbacks run on the hot path.

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| I7.1 | Callbacks MUST fire for each outcome; drops MUST fire `OnDrop`. | `TestMemoryBus_ObserverCallbacks`, `TestMemoryBus_ObserverDropFires` |
| I7.2 | The latency hook MUST fire on both success and failure, and only for observers that implement it. | `TestMemoryBus_ObserverLatencyFiresOnBothPaths`, `TestMemoryBus_PlainObserverSkipsLatencyHook` |
| I7.3 | `NopObserver` MUST be silent. | `TestNopObserver_*` |
| I7.4 | A panicking Observer callback MUST NOT crash the emitting goroutine. | `TestMemoryBus_PanickingObserverDoesNotBreakEmit`, `TestNatsBus_PanickingObserverDoesNotBreakEmit_Embedded`, `TestRedisBus_PanickingObserverDoesNotBreakEmit_Embedded` |

---

## I8. Event context: metadata, labels, invalidate

**Code.** `go/lib/eventbus/eventctx.go` — `MetadataFromContext`, `LabelsFromContext`; `go/lib/eventbus/w17invalidate.go` — `EmitInvalidate`

**Purpose.** `MetadataFromContext` captures request metadata into
`Event.Metadata`, from one side (incoming if non-empty, else outgoing). The
generated subscriber dispatch re-injects it into the handler's context; this is
how the principal and data scopes cross the event hop. It carries the
gateway-stamped principal and scopes (`x-w17-*`), labels (`w17-label-*`), locale,
trace and correlation context and custom propagated headers. It drops every key
`ReservedMetadataKey` reports: the transport-internal `w17-tx-id` and
`w17-conn-id`, the hop transport's own keys (`callmeta.TransportKey`: `:`-pseudo-headers,
`content-type`, `user-agent`, `te`, `host`, `grpc-*` — so an event is the same whether the
emitter was served in process or over the wire), and credential-bearing keys; an empty scope or
label is no scope or label and is not carried; `x-w17-host` and `x-w17-audience` are trimmed as
`principal.Host` / `Audience` read them. Generated subscriber dispatch filters
the replayed map with the same predicate, and restores it (`RestoreMetadata`, as
`queuedwrite.WithMetadata` does — `callmeta.Delivered`) as the handler's incoming side and on its
outgoing side, except the page keys, which a next call carries only after `paging.Forward`.

On delivery the bus itself refuses an envelope whose metadata carries
`w17-tx-id` or `w17-conn-id`: every transport reads the envelope's metadata map
(field 50001, `EnvelopeMetadataField`, the slot every generated envelope uses)
without decoding the envelope type, and fails the delivery with
`ErrTransactionKeyInEnvelope` before any handler runs. The refusal holds for a
subscriber that does not use the generated dispatch and for an envelope from a
publisher outside the SDK.

Credential rule: `authorization`, `proxy-authorization`, `cookie`, `set-cookie` and
`x-w17-credential` and the DPoP proof `dpop` by exact name (also behind grpc-gateway's `grpcgateway-` prefix),
plus any key with a whole `-`/`_`/`.` segment among `auth`, `authorization`,
`apikey`, `api`+`key`, `bearer`, `cookie`, `credential(s)`, `jwt`, `key`, `otp`,
`pass`, `passwd`, `password`, `pwd`, `secret`, `session`, `signature`, `token`. The gateway-owned namespaces (`x-w17-*`,
`w17-label-*`) are exempt from the segment rule.

Repeated keys collapse to one value, chosen as the key's reader on the subscriber
side chooses: the first value for the gateway-owned namespaces, the last value for
every other key, skipping an empty one (the metadata-binding convention the locale readers follow). `LabelsFromContext`
extracts `w17-label-<name>` entries with a non-empty value into `Event.Labels`, the event's audience
(an empty value is no label, as `principal.Label` reads it).
`EmitInvalidate` dispatches an `InvalidateEvent` on the reserved topic
`w17.invalidate`, labelled from the context like any other event. The event is
not the domain's envelope; only the hub (`EveryTopic`) and filters naming `w17`
receive it (I2.7).

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| I8.1 | The gateway tier (outgoing only) and the server tier (incoming) MUST produce the same metadata and labels. | `TestEventContextReaders_*` |
| I8.2 | The transaction header and the storage routing token (`w17-tx-id`, `w17-conn-id`) MUST NOT ride an envelope; both literals are pinned against the constants of the packages that set them. | `TestMetadataFromContext_DropsTheTransactionHeader`, `TestHeaderName_IsTheStrippedEnvelopeKey`, `TestConnIDHeader_IsTheStrippedEnvelopeKey` |
| I8.3 | An emit outside a labelled request MUST be unlabelled; invalidate events MUST take labels from incoming or outgoing metadata. | `TestEmitInvalidate_*` |
| I8.4 | `Event.Metadata` MUST NOT carry a key matching the credential rule above, while principal, scope, label, locale, trace and custom keys still travel; a name that holds a flagged word only as letters inside a segment (`x-keyboard-layout`) still travels. | `TestMetadataFromContext_DropsCredentials`, `TestMetadataFromContext_DropsCommonSecretHeaderShapes` |
| I8.5 | Repeated keys MUST collapse as their subscriber-side readers pick (first for `x-w17-*` / `w17-label-*`, last non-empty otherwise), so a subscriber resolves the same language and format locale as the emitter. | `TestMetadataFromContext_RepeatedKeysMatchTheirReaders`, `TestMetadataFromContext_AnEmptyLastLocaleValueIsSkipped` |
| I8.6 | A delivery whose envelope metadata carries `w17-tx-id` or `w17-conn-id` (any letter case) MUST be refused on every transport before any handler runs, reported, and dead-lettered through the transport's normal failure path; the key as a value, in labels, or as part of a longer name MUST NOT be refused. | `TestEnvelopeGuard_Memory`, `TestEnvelopeGuard_NATS_Embedded`, `TestEnvelopeGuard_Redis_Embedded`, `TestEnvelopeGuard_RefusedEnvelopeIsDeadLettered_Redis`, `TestEnvelopeGuard_RefusedKeysAreStrippedOnEmit` |
| I8.8 | An event's and a system event's metadata MUST be the same for a call served in process and over the wire (no transport key); an empty scope or label MUST NOT be carried or restored; the host and the audience MUST be what their readers read; a delivery's own calls MUST NOT carry the page keys unless it forwards them (report 01a280aa-0c94). | `TestEvents_ServerTierSnapshot`, `TestSysevents_RecordedCallKeepsFilteredMetadata`, `TestEmptyScopeIsAbsentEverywhere`, `TestMultiValue_GatewayOwnedFirstValue`, `TestQueuedWrite_AcceptThenDeliver`, `TestQueuedWrite_DeliveryRelaysThePageOnlyWhenForwarded` (`go/internal/mdcontract`) |
| I8.7 | A DPoP proof (`dpop`, any letter case, also behind `grpcgateway-`) MUST NOT ride `Event.Metadata` and MUST be a reserved key for the subscriber-side filter; a label with an empty value MUST NOT be extracted into `Event.Labels`. | `TestMetadataFromContext_DropsTheDPoPProof`, `TestLabelsFromContext_DropsEmptyValues` |

**Deliberate limits.**
- The delivery refusal reads field 50001 only. A hand-written envelope that keeps its metadata elsewhere is not checked.
- An internal service that sends `w17-tx-id` straight to storage over gRPC is not an event; that caller is inside the service mesh, where trust between services applies, not this check.
- The credential rule is a denylist, not an allowlist, because declared metadata propagation uses arbitrary header names. A credential under a name that matches neither an exact name nor a flagged segment (`x-hubsig`, `x-signingkey`) travels with the event; a header that only looks like a credential (`x-idempotency-key`) does not.

---

## I9. Server-sent-events fan-out hub

**Code.** `go/lib/restgw/w17events_eventbus.go` — `EventbusEventSource`, `entitled`, `handleDelivery`; `go/lib/restgw/w17events.go` — `HandleW17Events`

**Purpose.** One bus subscriber per configured channel, opened lazily on the first
client with `EveryTopic` (the domain's events and the reserved `w17.invalidate`),
fanned out to every connected client, filtered by exact topic and
by labels.

**Configuration.**

| Setting | Default | Invalid or edge values |
|---|---|---|
| Principal-labels deriver | none → no isolation, every event broadcast | configured → isolation (audience rule below) |
| Per-client buffer | 64 frames | full → the frame is dropped for that client only |
| Per-write deadline | 30 s | — |

**Audience rule.** With isolation, an unlabelled event reaches nobody; a labelled
event reaches a client only if every event label is present (a missing key is not
an empty value) with the same value in the principal's labels. A client whose principal cannot be resolved receives nothing.

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| I9.1 | Events MUST be forwarded by topic across one or several channels, through a single shared subscriber per channel, the reserved `w17.invalidate` included. | `TestEventbusEventSource_ForwardsTheReservedInvalidate`, `go/lib/restgw/w17events_eventbus_test.go` |
| I9.2 | The audience rule MUST hold: label filtering, unlabelled denied, unresolved principal denied, broadcast without isolation. | `TestEventbusEventSource_LabelFiltering`, `TestEventbusEventSource_UnlabelledEvent*`, `go/lib/restgw/w17events_eventbus_test.go` |
| I9.3 | Every replica MUST receive every event. | `TestEventbusEventSource_EveryReplicaReceivesEveryEvent`, `go/lib/restgw/w17events_replicas_test.go` |
| I9.4 | A failed open MUST drain what it opened, bounded by 10 s, without holding the client lock. | `TestEventbusEventSource_FailedOpenDrainsWhatItOpened`, `TestEventbusEventSource_PartialOpenDrainsWithoutHoldingTheHubLock`, `TestEventbusEventSource_FailedOpenDrainIsBoundedAtTenSeconds` |
| I9.5 | Streams MUST end on client disconnect or server drain. | `TestW17EventsEndsOnDrain`, `go/lib/restgw/w17events_drain_test.go` |
| I9.6 | A transcode error MUST be logged with channel, topic and cause, reported to the error reporter (both at most once per topic per minute, the next one counting the suppressed failures), and the event dropped (skipped for that client set). | `TestEventbusEventSource_TranscodeErrorIsLogged`, `TestEventbusEventSource_TranscodeError`, `TestEventbusEventSource_TranscodeSkip`, `TestEventbusEventSource_TranscodeReportIsThrottledPerTopic` |
| I9.7 | A slow client MUST lose only its own frames; other clients MUST be unaffected. | `TestEventbusEventSource_SlowClientLosesOnlyItsOwnFrames` |
| I9.8 | A write to a stalled client MUST end within the write deadline. | `TestHandleW17Events_StalledClientEndsWithinTheWriteDeadline` |
| I9.9 | The hub MUST resume delivery after the broker loses and recreates its consumer. | `TestEventbusEventSource_ResumesAfterTheBrokerRecreatesItsConsumer` |
| I9.10 | An event label MUST be matched by presence: an empty-valued event label MUST NOT be granted to a principal that lacks the label. | `TestEntitled_ALabelMustBePresentNotMerelyEqualToTheZeroValue` |

**Deliberate limits.**
- Deliveries are always acked; nothing is retried.
- No SSE `id:` field and no `Last-Event-ID` resume: events emitted while a browser reconnects are not replayed.
- The shared subscriptions live for the process and are never drained.

---

## I10. Principal, read side

**Code.** `go/lib/principal/principal.go` — `UserID`, `Envelope`, `Scope`, `ScopeKey`, `Label`, `LabelKey`, `ErrNoPrincipal`; `go/lib/principal/device.go` — `DeviceID`, `DeviceMetadataKey`

**Purpose.** Reads the gateway-verified caller from incoming gRPC metadata:
`x-w17-user` (base64 of the auth response proto), `x-w17-scope-<name>` per scope of the
auth response — the hint scopes the auth plugin reports (`org_permissions`,
`org_product_roles`, read by `acllock.HeldInAnOrganization`, E4.7) included —
`w17-label-<name>` per broadcast label, and `x-w17-device`, the verified DPoP device
id (the RFC 7638 thumbprint of the key whose token-bound proof the gateway checked), which
a gateway without DPoP, or a request with only an unbound proof, never carries.
`DataScope` reads `x-w17-data-scope`, the range of rows an audience gateway allows:
`owner` (every data scope of a model applies, the owner axis included), `org` (the
organization axis only) or `all` (none; stamped only by the admin surface's gateway); a
method declared with `(w17.widen_scope)` widens it, and the relay (I12) carries the
widened value into every downstream call of the request.

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| I10.1 | `UserID` MUST take the `x-w17-scope-user_id` fast path, else the envelope; the scope MUST win over the envelope. | `TestUserID_FromScope`, `TestUserID_FromEnvelope`, `TestUserID_ScopeWinsOverEnvelope` |
| I10.2 | `UserID` MUST fail closed with `ErrNoPrincipal` (wrapped) on absence, bad base64, bad proto or empty id. | `TestUserID_FailsClosed` |
| I10.3 | `Envelope` and `Scope` MUST report "not present" on absent or empty values. | `TestEnvelope_FullClaims`, `TestEnvelope_FailsClosed`, `TestScope`, `TestScopeKey` |
| I10.4 | `Label` and `LabelKey` MUST report "not present" on absent or empty values. | `TestLabel_AbsentOrEmptyIsNotPresent` |
| I10.5 | Only incoming metadata MUST be read; the first value of a multi-valued key wins. | `TestUserID_FromScope`, `TestReaders_IgnoreOutgoingMetadata`, `TestReaders_FirstValueWins` |
| I10.6 | `DeviceID` MUST report a device only for exactly one non-empty incoming `x-w17-device` value; absent, empty, doubled or outgoing-only values MUST read as no device. | `TestDeviceID_ReadsTheStamp` |
| I10.7 | `DataScope` MUST return `owner`, `org` or `all` for exactly one such value; an unknown value or several values MUST read as `owner`, the narrowest range; no value MUST read as "" (no audience gateway: every data scope applies). `reqmeta`'s `DataScope` — the generated storage guard's reading — MUST answer the same (`callmeta.Meta.DataScopeRange`). | `TestDataScope`, `TestMultiValue_DataScope` |
| I10.8 | `UserID` and `Envelope` MUST fail closed on an empty `x-w17-user` value as on an absent one, and `Envelope` MUST leave `dst` as the caller supplied it. | `TestEnvelope_FailsClosedOnAnEmptyValueAndLeavesDst`, `TestUserID_FailsClosed` |

**Deliberate limits.**
- The envelope is not signed. Its integrity rests on the gateway stripping
  client-supplied gateway-owned keys (I11) and on backend tiers being reachable
  only from trusted tiers (network policy or internal mutual TLS). Deployments
  MUST NOT expose backend tiers to untrusted callers.

---

## I11. Principal, gateway side

**Code.** `go/lib/principal/gateway.go` — `SanitizeGatewayMD`, `WithGatewayMD`; `go/lib/principal/reserved.go` — `IsGatewayOwnedKey`; `go/lib/principal/orgscope.go`; `go/lib/principal/device.go` — `SetDeviceID`

**Purpose.** Strips every client-supplied key in the gateway-owned namespaces
`x-w17-*` and `w17-label-*`, and the transaction keys `w17-tx-id` and `w17-conn-id`
(whole name), all case-insensitive, before the gateway stamps the verified
principal, then installs the result on both incoming and outgoing sides as
independent copies. `IsGatewayOwnedKey` is the per-key form for surfaces that build
metadata from headers; `IsEdgeReservedKey` adds `grpcgateway-*` and the
`Grpc-Metadata-` header form for the HTTP edges. `w17-org` is a client-supplied, untrusted organization
selector, deliberately outside the namespace.

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| I11.1 | A scope or label the auth response omits MUST NOT be suppliable by the client. | `TestWithGatewayMD_SanitizesBothSides` |
| I11.2 | Unauthenticated paths MUST be sanitised too. | `TestWithGatewayMD_UnauthenticatedPathAlsoSanitized` |
| I11.3 | The incoming and outgoing copies MUST NOT alias each other or the caller's `md`. | `TestWithGatewayMD_SidesDoNotAlias`, `TestWithGatewayMD_TheCallersMapDoesNotAliasEitherSide` |
| I11.4 | `IsGatewayOwnedKey` MUST classify exactly the two namespaces and the two transaction keys (whole name only), case-insensitively. | `TestIsGatewayOwnedKey`, `TestIsEdgeReservedKey` |
| I11.5 | `SanitizeGatewayMD` MUST strip the transaction keys a client sends on the rpc gateway. | `TestSanitizeGatewayMD_StripsTransactionKeys` |
| I11.6 | A client MUST NOT be able to supply `x-w17-device` on any spelling: it is stripped with the namespace, `SetDeviceID` stamps only the gateway's value and removes the key for an empty id; no REST surface forwards a client's copy to a backend. | `TestDeviceID_ClientCannotInject`, `TestEdge_ClientCannotSetReservedMetadataOnAnySurface` |
| I11.7 | A client MUST NOT be able to supply `x-w17-data-scope`: it is stripped with the namespace on every gateway, so `all` reaches a tier only from the admin surface's gateway. | `TestDataScope_RelayedAndGatewayOwned` |

---

## I12. Principal relay

**Code.** `go/lib/principal/principal.go` — `ForwardToOutgoing`

**Purpose.** Relays exactly the verified caller's set from incoming to outgoing
metadata for the next gRPC hop: the principal (`x-w17-user`, `x-w17-scope-*`,
`w17-label-*`), the device (`x-w17-device`), a token mint's verified key
(`x-w17-dpop-jkt`, stamped only on a mint since 0.3), the data scope (`x-w17-data-scope`), and the audience context the
gateway stamps (`x-w17-audience`, `x-w17-membership-kinds`, `x-w17-org-from`,
`x-w17-host`). It is installed on every
inter-tier dial and on the in-process path. When the incoming side carries any of
these keys, the verified principal wins: the outgoing copy of the whole relayed set
is replaced, so an outgoing value for a relayed key is overwritten and a relayed key
present only on the outgoing side is dropped. Every other outgoing key is kept.
Paging, tracing, locale and transaction metadata are deliberately not relayed. A
context with no incoming relayed key (the gateway, which stamps the outgoing side
directly, or an unauthenticated call) is returned unchanged. Any incoming relayed key
triggers the replacement, not only the principal: a context carrying an incoming
`x-w17-host` alone loses the outgoing principal stamps. `x-w17-host` selects among the
caller's memberships; it never grants one.

`ActAs(ctx, user, scopes)` (`go/lib/principal/actas.go`) is the explicit act below: it
stamps `user` as the outgoing principal with `scopes` as its `x-w17-scope-*` and drops
every relayed key from both sides, so a later `ForwardToOutgoing` cannot put the
previous principal back. The data scope, device and audience context are dropped with
them, which narrows a downstream call, never widens it. Who may act as whom is the
caller's decision, made before it calls (a method behind a private surface, S23).

`Without(ctx)` (`go/lib/principal/request.go`) is the same strip without a new
principal: every relayed key leaves both sides, every other key (transaction routing,
tracing, locale, paging) stays. The readers beside it (`ProofThumbprint`, `Host`,
`Audience`, `OrgFrom`, `MembershipKinds`, `CallerDomain`, `EnvelopeBytes`, and
`AuthHeaders` for an auth method's `AuthReq.headers`) are the supported way to read the
rest of the gateway's stamps: the key names are a wire detail with no compatibility
promise. `ProofThumbprint` answers the device on a bound request and the mint key on a
mint — the value `x-w17-dpop-jkt` carried on both before a 0.3 gateway stopped stamping
it beside `x-w17-device`.

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| I12.1 | The principal, scopes and labels MUST survive any number of hops. | `TestForwardToOutgoing_RelaysPrincipal`, `TestForwardToOutgoing_RelaysBroadcastLabels`, `TestForwardToOutgoing_SecondHopKeepsTheLabel` |
| I12.2 | Metadata outside the relayed set above MUST NOT be relayed. | `TestForwardToOutgoing_ExcludesNonPrincipal` |
| I12.3 | With an incoming principal, the relayed set MUST replace the outgoing copy (overwritten values, outgoing-only relayed keys dropped) while other outgoing keys are kept; values MUST NOT be duplicated and the call MUST be idempotent. | `TestForwardToOutgoing_VerifiedPrincipalWins` |
| I12.4 | A context with no incoming relayed key MUST be returned unchanged, so the stamps the gateway wrote on the outgoing side travel as written; any incoming relayed key (`x-w17-host` alone included) MUST trigger I12.3's replacement. | `TestForwardToOutgoing_NoIncomingIsNoop`, `TestForwardToOutgoing_GatewayStampsUntouched`, `TestForwardToOutgoing_AnyIncomingRelayedKeyTriggersTheReplacement` |
| I12.5 | The device id MUST be relayed on every path the principal takes — `ForwardToOutgoing`, the `grpcx.DialOpts` unary and stream interceptors over a real connection, and the in-process bridge at any depth — and a stale outgoing device MUST be dropped when the verified caller carries none. | `TestForwardToOutgoing_RelaysDevice`, `TestDialOpts_RelaysTheDeviceID`, `TestConn_NestedCall_RelaysTheDeviceID`, `TestConn_IncomingDeviceIsRelayed` |
| I12.6 | A token mint's verified key (`x-w17-dpop-jkt`) MUST be relayed like the device id, with no principal on the request, so a facade over the auth plugin's mint hands it on; a stale outgoing copy MUST be dropped when the verified caller carries none. | `TestForwardToOutgoing_RelaysTheMintKey` |
| I12.7 | The data scope, the audience context (`x-w17-audience`, `x-w17-membership-kinds`, `x-w17-org-from`, `x-w17-host`) and the client's address the gateway resolved (`x-w17-client-addr`, written on every backend call of a REST or admin request) MUST be relayed with the principal; I12.3's replacement applies to them as to every relayed key. | `TestForwardToOutgoing_RelaysTheAudienceContext`, `TestForwardToOutgoing_RelaysTheClientAddress`, `TestDataScope_RelayedAndGatewayOwned`, `TestHops_NestedCallRelaysThePrincipalOnly` |
| I12.8 | `ActAs` MUST stamp exactly the named user and scopes and drop every relayed key on both sides; it MUST refuse an empty user id, an empty scope value, a scope name outside `[a-z0-9_]`, and a `user_id` scope that names another user than the envelope. | `TestActAs_TheCalleeSeesTheUserAndScopes`, `TestActAs_ReplacesEveryOtherPrincipal`, `TestActAs_RefusesAScopeThatDisagreesWithTheUserOrIsNotAName`, `go/lib/principal/actas_test.go` |
| I12.9 | `Without` MUST remove every relayed key from both the incoming and the outgoing metadata and keep every other key, so neither the readers nor `ForwardToOutgoing` find a principal afterwards. | `TestWithout_DropsThePrincipalOnBothSidesAndKeepsTheRest` |
| I12.10 | `ProofThumbprint` MUST answer the device when one is stamped and the mint key otherwise; `EnvelopeBytes` MUST tell an absent envelope from a present one it cannot read (several values, empty, not base64 → present + `ErrNoPrincipal`); the context readers and `AuthHeaders` MUST read the first value and answer ""/nil when nothing was stamped. | `TestProofThumbprint_DeviceOnABoundRequestMintKeyOnAMint`, `TestEnvelopeBytes_AbsentPresentAndBroken`, `TestRequestReaders_FirstValueAndParsedLists`, `TestAuthHeaders_ReadsTheGatewayEntriesInAnyCase`, `TestCallerDomainKey_IsWhatPrincipalReads`, `TestCredentialMetadataKey_IsWhatAuthHeadersReads` |

**Deliberate limits.**
- Calling a downstream tier as a different principal is an explicit act: drop the
  principal first with `Without` (or name the user with `ActAs`).
- The relayed envelope is unsigned; the trust boundary is the one stated in I10.

---

## I13. Permission lock and checks

**Code.** `go/lib/acllock/lock.go`; `go/lib/acllock/allocator.go` — `Allocate`; `go/lib/acllock/bits.go` — `HasPermission`, `HasAnyPermission`, `HasAllPermissions`, `HasAllPermissionsStrict`, `GrantAll`, `IDByString`; `go/lib/acllock/permission_key.go` — `PermissionKey`; `go/lib/acllock/orgheld.go` — `HeldInAnOrganization`, `OrgPermissionsOfProductRoles` (the organization-required answer, E4.7)

**Purpose.** Model of a domain's permission allocation table, and the runtime
check helpers. `IDByString` accepts the enum value name or the cascade code.

**Configuration.**

| Input | Behaviour |
|---|---|
| `HasPermission(ids, id)` with empty `ids` | false |
| `HasPermission(ids, id)` with `id <= 0` | false, whatever `ids` holds: IDs are allocated from 1 |
| `HasAnyPermission` with empty `wanted` | false |
| `HasAllPermissions` with empty `wanted` | **true** (documented); use `HasAllPermissionsStrict`, which returns false |
| nil lock | no IDs, not found |

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| I13.1 | `Allocate` MUST keep existing IDs, give new permissions the smallest positive unused, unreserved ID, move removed IDs to `Reserved`, skip empty strings, and be deterministic for a given input order, whatever order the previous lock's map is walked in. | `TestAllocate_EmptyPrev`, `TestAllocate_PreservesExisting`, `TestAllocate_RemovedGoesToReserved`, `TestAllocate_IsDeterministic`, `go/lib/acllock/allocator_internal_test.go` |
| I13.2 | A reserved ID MUST never be reused, across any number of generations. | `TestAllocate_GenerationsKeepEveryIDAccountedFor` |
| I13.3 | `Allocate` MUST NOT consume an ID without assigning or reserving it (for example on duplicate input entries). | `TestAllocate_DuplicateEntryConsumesNoID`, `TestAllocate_GenerationsKeepEveryIDAccountedFor` |
| I13.4 | Checks MUST deny by default and never grant on error; no helper returns an error; a check for an ID of 0 or below MUST deny even when `ids` carries it. | `TestHasPermission`, `TestHasAllPermissions`, `go/lib/acllock/strict_test.go`, `TestHasPermission_IDZeroOrBelowIsNeverGranted` |
| I13.5 | `HasAnyPermission` with empty `wanted` MUST return false. | `TestHasAnyPermission` |
| I13.6 | `GrantAll` MUST return every current, non-reserved ID. | `TestGrantAll` |
| I13.7 | `IDByString` MUST resolve declared enum names and cascade codes. | `TestIDStringLookups`, `go/lib/acllock/permission_alphabet_test.go` |

**Deliberate limits.**
- Permission IDs are per domain and `permission_ids` is a flat int32 list, so a check is meaningful only against the lock of the same domain.
- `Allocate` does not compute the checksum.

---

## I14. Message catalogs and translation

**Code.** `go/lib/i18n/i18n.go` — `Register`, `RegisterDir` (`RegisterFS` deprecated), `SetDefaultLanguage`, `Reset`, `T`, `LocaleFromContext`, `negotiateCatalog`

**Purpose.** gettext catalogs registered from embedded `.po` files; `T(ctx, msgid,
params)` translates for the request's locale and substitutes `{name}` placeholders.

**Configuration.**

| Setting | Default | Invalid or edge values |
|---|---|---|
| `RegisterCatalog(lang, po) error` | — | empty `lang` → no-op; returns syntax problems (with line numbers) and conflicting translations; a malformed `.po` is still registered best-effort |
| `Register(lang, po)` | — | as `RegisterCatalog`, but logs the problems instead of returning them (`TestRegisterAndSetDefaultLanguage_LogTheirProblems`) |
| `RegisterDir(fs)` | — | language = file base name; returns `RegisterDirResult{Languages, Problems}`: each problem prefixed with its file path, a read error included (it no longer stops the walk), and `ErrNoCatalogs` for a tree with no `.po` file — the shape of every SDK's `register_dir`. `RegisterFS` (deprecated until 0.4) keeps the old joined error |
| Same language registered twice | — | the catalogs are merged; a conflicting translation keeps the first one and is reported |
| `SetDefaultLanguage` | `en` | empty ignored; a second, different value (case and `_`/`-` aside) is logged and takes effect (`TestRegisterAndSetDefaultLanguage_LogTheirProblems`) |
| Catalog tag | — | matched regardless of case and `_`/`-` spelling, for catalogs and for the default language (`pt_BR.po` serves `pt-BR`); a catalog under a non-canonical tag (`iw`) is registered under its canonical tag (`he`) as well |
| Locale | last non-empty `w17-language` value, incoming before outgoing, else default | parsed as Accept-Language member by member (a member that does not parse is skipped, not the list), in q order: each tag, then its base language, else the default catalog. Only the first 512 bytes of the value are parsed, cut at a member boundary |

**Lookup.** For each message `T` looks in the negotiated catalog, then in the
default-language catalog, then returns the msgid. An empty `msgstr` counts as
untranslated. Substitution is one left-to-right pass over the translated text.

**Shares.** Catalogs and the default language are process-global.

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| I14.1 | Translation and substitution MUST work; the default catalog MUST be the fallback; a missing locale MUST give the msgid. | `TestT_RegisteredLocale_TranslatesAndSubstitutes`, `TestT_DefaultLocaleFallback`, `TestT_RequestedLocaleMissing_FallsBackToDefault`, `TestT_NoCatalogForDefaultLanguage_ReturnsMsgid` |
| I14.2 | Negotiation MUST handle multi-value Accept-Language, region to base language, last value wins, incoming before outgoing; an empty value MUST be skipped; a member that does not parse MUST NOT void the rest of the list, in the catalog and the format-locale negotiation alike. | `TestT_AcceptLanguageMultiValue_NegotiatesCatalog`, `TestT_AcceptLanguageRegion_FallsBackToBase`, `TestLocaleFromContext_LastValueWins`, `TestLocaleFromContext_OutgoingMetadata`, `TestLocaleFromContext_IncomingBeatsOutgoing`, `TestLocaleFromContext_SkipsEmptyValues`, `TestNegotiation_ABadMemberDoesNotVoidTheList` |
| I14.3 | Unknown placeholders MUST survive verbatim; an empty msgid MUST return "" so the `.po` header never leaks. | `TestSubstitute_UnknownPlaceholderPassesThrough`, `TestT_EmptyMsgid_ReturnsEmpty` |
| I14.4 | Concurrent use MUST be safe. | `TestCatalogs_ConcurrentRegisterAndTranslate` (under `-race`) |
| I14.5 | A msgid missing from the requested catalog, present with an empty `msgstr`, or marked `#, fuzzy`, MUST fall back to the default-language catalog, then to the msgid (per message, not per catalog). | `TestT_FallbackIsPerMessage`, `TestT_EmptyMsgstrFallsThrough`, `TestFuzzyEntryIsNotServed` |
| I14.6 | Substitution MUST be deterministic and MUST NOT expand placeholder tokens inside parameter values. | `TestSubstitute_DeterministicSinglePass`, `TestSubstitute_BraceEdges` |
| I14.7 | Catalog names MUST be matched regardless of `_`/`-` spelling and case (`pt_BR.po` serves `pt-BR`), and a catalog under a deprecated tag MUST serve the canonical one (`iw.po` serves `he` and `iw-IL`). | `TestCatalogTag_UnderscoreAndCaseInsensitive`, `TestRegisterCatalog_ServesTheCanonicalTag` |
| I14.8 | A malformed catalog, an entry marked `#, fuzzy` (the header excepted), an entry with a `msgctxt` or plural forms (neither is served), an indexed `msgstr[N]` outside a plural entry, and a catalog tree without any `.po` file, MUST be reported at registration: `ValidatePO` and `RegisterCatalog` return the problems with line numbers, `RegisterDir` lists them per file path and adds `ErrNoCatalogs` (`RegisterFS` joins them). | `TestValidatePO`, `TestValidatePO_ReportsFuzzyEntries`, `TestRegisterFS_ReportsMalformedCatalog`, `TestRegisterFS_NoCatalogIsReported`, `TestRegisterDir_LanguagesAndEveryProblem`, `TestRegisterDir_NoCatalogIsAProblem` |
| I14.9 | Registering a language twice MUST merge the catalogs; a conflicting translation MUST keep the first one and be reported. | `TestRegisterCatalog_MergesAndReportsConflicts` |
| I14.10 | A language value MUST NOT be parsed past its first 512 bytes: a megabyte Accept-Language does not make every `T` parse a megabyte. | `TestNegotiation_BoundsTheValueItParses` |

---

## I15. Number and date formatting

**Code.** `go/lib/i18n/formats.go` — `FormatTableJSON`, `HasFormatLocale`, `FormatKinds`; `go/lib/i18n/formatnum.go` — `DecimalString`; `go/lib/i18n/formatmoney.go` — `FormatMoney`; `go/lib/i18n/formatdate.go` — `RenderTimePattern`; `go/lib/i18n/formatlocale.go` — `FormatLocaleFromContext`

**Purpose.** A frozen per-locale table embedded from `formats.json`, resolved locale
→ base language → `en` with case and `_` normalisation, with per-kind project
overrides looked up along the same chain (the tag's own override, then its base
language's), so a regional request (`cs-CZ`) gets the override declared for its
language (`cs`). The admin runtime's `resolveFormatsKind`
(`ts/admin-runtime/src/valueFormat.ts`) resolves the same way. `FormatLocaleFromContext` uses the last `w17-format-locale` value, incoming
before outgoing, else `LocaleFromContext`; Accept-Language lists are negotiated.

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| I15.1 | Numbers MUST use decimal-string arithmetic, round half-up away from zero, never print negative zero, drop leading integer zeros (keeping one), and return non-decimal input unchanged. | `TestFormatGoldenVectors` |
| I15.2 | Dates MUST render in UTC with a closed token vocabulary — every token, the 12-hour `hh`/`h`, `A` and the second `ss` included, renders as documented (`RenderTimePattern`); unparseable input MUST be returned unchanged. | `TestFormatGoldenVectors` (the `pattern` vectors render every token) |
| I15.3 | The table MUST be complete; the resolution chain and overrides MUST apply. | `TestFormatTableRowsAreComplete`, `TestFormatTablePatternsAreRenderable`, `TestResolveFormatsChain`, `TestResolveFormatsKindOverride` |
| I15.4 | Format-locale fallback and negotiation MUST apply; an empty `w17-format-locale` value is skipped. | `TestFormatLocaleFromContext`, `TestFormatLocaleFromContextNegotiatesAcceptLanguage`, `TestMetadataFromContext_AnEmptyLastLocaleValueIsSkipped` |
| I15.5 | An explicit format locale MUST be honoured on both incoming and outgoing metadata. | `TestFormatLocaleFromContext_OutgoingMetadata` |
| I15.6 | A project override MUST apply to a regional request of its language, unless the regional tag has an override of its own, in Go and in the admin runtime alike. | `TestResolveFormatsKindOverride_RegionalRequest`, `ts/admin-runtime/src/valueformat.test.ts` ("applies a language's override to a regional request") |
| I15.7 | `FormatMoney(value, scale, currency)` MUST read `value` as minor units at `scale` (a negative scale is 0), render at the currency's own decimals (rounded half-up, padded), place the currency's symbol per the locale (an unknown code renders as itself, a lowercase or padded code is normalised), lead with the sign, render zero (and an amount that rounds to zero) unsigned, render without a currency at the scale's decimals, and pass a non-numeric value through unchanged — in Go and in the admin runtime alike. | `TestFormatGoldenVectors` (the `money` vectors), `TestCurrencyTableDecimals`, `TestFormatMoneyEdges`, `ts/admin-runtime/src/valueformat.test.ts` |
| I15.8 | `FormatTableJSON` MUST be the embedded `formats.json` byte for byte, a fresh copy on each call. | `TestFormatTableJSON_IsTheEmbeddedFileByteForByte` |
| I15.9 | `DecimalString` MUST never render exponent notation, at either end of the float range: its output always parses as a decimal. | `TestDecimalString_NeverRendersAnExponent` |
| I15.10 | `HasFormatLocale` MUST answer for exactly the locale asked, walking no fallback (`cs-CZ` has no row of its own); `FormatKinds` MUST be the closed set of six kinds. | `TestHasFormatLocale`, `TestFormatKinds` |

---

## I16. Catalog tooling

**Code.** `go/lib/i18n/extract.go`, `go/lib/i18n/harvest.go` — `MarshalPO`, `ScaffoldPO`, `DefaultLocalePO`, `MarshalJSON`, `MergePO`, `EntriesFromPO`, `EmitDomainCatalogs`, `HarvestEnumLabels`

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| I16.1 | `MergePO` MUST keep translator edits, drop obsolete msgids, and keep untranslated entries empty; it MUST keep each kept entry's translator comments (`# …`) and the prior header fields it does not write itself (`Plural-Forms`, `Last-Translator`, `Language-Team`, `PO-Revision-Date`, …); an entry marked `#, fuzzy` MUST keep its flag and its suggested `msgstr`, and `EntriesFromPO` MUST report it `Fuzzy` with no `msgstr`, so a catalog built from it does not serve it. | `TestMergePO_PreservesTranslatorEdits`, `TestMergePO_DropsObsoleteMsgids`, `TestMergePO_LeavesAnUntranslatedEntryUntranslated`, `TestEntriesFromPO_ReportsAnUntranslatedEntryAsEmpty`, `TestMergePO_KeepsTheFuzzyFlag`, `TestMergePO_KeepsTheTranslatorsHeaderAndComments` |
| I16.2 | Extraction, scaffolding and enum-label harvesting MUST produce the catalogs the runtime reads. | `TestMarshalPO_BasicShape`, `TestMarshalPO_RoundTripsThroughRegister`, `TestScaffoldPO_AllMsgstrEmpty`, `TestDefaultLocalePO_MsgstrMirrorsMsgid`, `TestEmitDomainCatalogs_PerLanguageOutput`, `TestEntriesFromPO_RoundTrip`, `TestMarshalJSON_SortedAndStable`, `TestHarvestEnumLabels_TopLevelEnum`, `TestHarvestEnumLabels_NestedMessageEnums` |
| I16.3 | `MarshalJSON` MUST emit `{msgid: msgstr}` sorted by msgid with a stable indent, keep empty msgstrs, skip the empty msgid and refuse an empty language; `EntriesFromMsgids` MUST give the default language its baseline (msgstr = msgid) and every other language empty msgstrs. | `TestMarshalJSON_SortedAndStable`, `TestMarshalJSON_UnicodeAndQuotes`, `TestMarshalJSON_EmptyLangAndEmptyMsgid`, `TestEntriesFromMsgids_BaselineVsScaffold`, `TestEntriesFromMsgids_Empty` |

---

## I17. Shared value validators

**Code.** `go/lib/typere/typere.go` — `UUID`, `Slug`, `URL`, `MAC`, `ValidEmail`, `FitsDecimal`

**Purpose.** Validators referenced by generated handlers.

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| I17.1 | `ValidEmail` MUST require one `@`, a non-empty local part and a domain with an inner dot, and reject any byte `<= 0x20` or `0x7f` and any Unicode space or control character (no-break space, line and paragraph separators, C1 controls); non-ASCII letters pass. | `TestValidEmail`, `TestValidEmail_RejectsControlChars`, `TestValidEmail_RejectsUnicodeSpaceAndControl` |
| I17.2 | `FitsDecimal(s, precision, scale)` MUST be value preserving, reject exponent and NaN, and accept empty input. | `TestFitsDecimal` |
| I17.3 | `FitsDecimal` MUST agree with the database for every column shape the declaration validator admits (including scale greater than precision and negative scale). | `TestFitsDecimal_AgreesWithPostgresOnEveryScale` |
| I17.4 | `UUID` (8-4-4-4-12 hex, any version, case-insensitive), `Slug`, `URL` (`^https?://.+$`) and `MAC` (six hex pairs, one separator throughout: all `:` or all `-`) MUST match their documented shapes. | `TestTypeRegexes_MatchTheirDocumentedShapes` |

**Deliberate limits.**
- These are shape checks. `URL` does no host check and accepts only a lower-case scheme. `ValidEmail` blocks control characters but not markup; output escaping is the renderer's job.

---

## I18. Random tokens

**Code.** `go/lib/randstr/randstr.go` — `Token`

**Purpose.** `Token(n)` returns `n` base64url characters from `crypto/rand`
(6·n bits of entropy).

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| I18.1 | Output MUST be exactly `n` characters from the base64url alphabet, with no padding. | `TestToken_LengthInvariant`, `TestToken_CharsetInvariant`, `TestToken_NoPaddingInTruncated` |
| I18.2 | Every character MUST be drawn from `crypto/rand`, never `math/rand`. | `TestToken_SourceUsesCryptoRandOnly` (the package's imports), `TestToken_NonRepeating` |
| I18.3 | `n <= 0` MUST be an error. | `TestToken_RejectsNonPositive` |

**Deliberate limits.**
- The caller chooses `n`; a short `n` gives low entropy.

## I19. Request event pipeline

**Code.** `go/lib/eventlog/pipeline.go` — `New`, `Config`, `Pipeline.Submit`, `Pipeline.Close`, `Pipeline.Stats`, `Batch`, `Failure`

**Purpose.** Carries the record of every request a gateway serves to a sink (the event
bus, OTel) without a goroutine per request: the request hands a pointer to a queue, one
batcher encodes the records into batches, one sender delivers each batch.

**Configuration.**

| Setting | Default / effect |
|---|---|
| `Size`, `Encode`, `Sink`, `Fail` | required; `Size` runs on the request path, the rest in the background |
| `EncodeFailed` | optional: encodes, for `Fail`, a record that never reached a batch (on the submitter's goroutine); default `Encode` |
| `BatchBytes` | required (> 64): a batch's largest encoded size, the sink's limit |
| `BatchItems` | 1000: a batch closes at this many records |
| `BatchPeriod` | 10ms: a batch closes this long after its first record |
| `QueueBytes` | 64 MiB: memory held by queued and in-flight records, by `Size`; one item larger than it takes the whole budget |
| `QueueItems` | 65536: capacity of the request-side queue |
| `SendQueue` | 4: closed batches waiting for the sender |
| `BlockTimeout` | 1s: the longest `Submit` waits for room |

**Behaviour.** The batch is a protobuf message: field 1 the batch id (16 bytes, UUIDv7),
field 2 each record as `Encode` wrote it, so a consumer decodes it with its own Batch type.
`Submit` returns nil when queued, otherwise the reason, the record having already gone to
`Fail`; the caller goes on either way.

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| I19.1 | Every submitted record MUST be delivered, in submission order from one producer, each batch with its own id, its wire form decoding to its records. | `TestPipeline_DeliversEveryRecordInOrder` |
| I19.2 | A batch MUST close at `BatchItems`, at `BatchPeriod` after its first record, and before its encoding would exceed `BatchBytes`. | `TestPipeline_BatchClosesByCount`, `TestPipeline_BatchClosesByPeriod`, `TestPipeline_BatchClosesBySize` |
| I19.3 | A slow sink MUST slow the producers down, never drop a record. | `TestPipeline_BackpressureLosesNothing` |
| I19.4 | Queued and in-flight records MUST NOT hold more than `QueueBytes`; a record that finds no room within the wait MUST go to `Fail` with its encoding. | `TestPipeline_QueueBoundInBytes` |
| I19.5 | `Submit` MUST NOT wait past `BlockTimeout` or its context. | `TestPipeline_QueueBoundInBytes`, `TestPipeline_WaitEndsWithTheRequest` |
| I19.6 | A record that does not encode, whose encoder panics, or that cannot fit a batch MUST go to `Fail`, and the pipeline MUST go on. | `TestPipeline_FailurePaths`, `TestPipeline_TooLargeRecord` |
| I19.7 | A batch the sink refuses or panics on MUST go to `Fail` whole, with its id and records. | `TestPipeline_SinkErrorAndPanicFailTheBatch` |
| I19.8 | `Close` MUST deliver everything queued; a record submitted after it MUST go to `Fail` with `ErrClosed`. | `TestPipeline_CloseDrainsThenRefuses` |
| I19.9 | A `Close` whose context ends MUST return, failing what it still holds: every record is delivered or failed, none lost unreported. | `TestPipeline_CloseBoundedByItsContext`, `TestPipeline_SubmitRacingClose` |
| I19.10 | `Submit` racing `Close` MUST NOT panic; a `Submit` arriving once `Close` has begun MUST fail with `ErrClosed` at once, not wait behind a submitter that waits for room; submitters still waiting when `Close`'s context ends MUST give up with `ErrClosed`. | `TestPipeline_SubmitRacingClose`, `TestPipeline_SubmitDuringACloseThatWaitsFailsAtOnce` |
| I19.11 | `Submit` with room MUST NOT allocate. | `TestPipeline_SubmitDoesNotAllocate` |
| I19.12 | `New` MUST refuse a configuration without `Size`, `Encode`, `Sink`, `Fail` or a usable `BatchBytes` (more than 64). | `TestNew_RequiresItsParts` (each part dropped in turn, `BatchBytes` 64 refused and 65 accepted) |
| I19.13 | A batch MUST carry the distinct tags of its records (`Config.Tag`), at most `MaxBatchTags`, and say when there were more. | `TestPipeline_BatchCarriesItsDistinctTags` |
| I19.14 | `TrySubmit` MUST NOT wait: without room now the record goes to `Fail` with `ErrQueueFull` at once, without being encoded. | `TestRecorder_DropDoesNotWait`, `TestRecorder_ADroppedRecordIsNotEncoded` |
| I19.15 | `SubmitWait` MUST return once its record's batch is stored, closing the batch at once rather than at the period. | `TestPipeline_SubmitWaitReturnsOnDelivery` |
| I19.16 | `SubmitWait` MUST return the batch's failure when the sink keeps refusing it past `RetryFor`; a wait that ends with its context MUST leave the record in the pipeline, delivered later. | `TestPipeline_SubmitWaitLearnsTheFailure`, `TestPipeline_SubmitWaitEndsWithItsContext` |
| I19.17 | A batch the sink refuses MUST be retried with backoff for `RetryFor` before it fails; the window starts when the first attempt failed, so a first attempt that ran its whole publish timeout is still retried. | `TestPipeline_RetryDelivers`, `TestPipeline_SubmitWaitLearnsTheFailure` |

**Deliberate limits.**
- A sink MUST return once its context ends: `Close` past its deadline cancels it and waits for it.
- Order across producers is the order they reached the queue; a gateway with several replicas has no order across them.
- A recovered panic is reported at most once a second (the count rides on the report).
- Retries, the `sync` audit wait and the sinks themselves belong to the gateway's event layer, not to the pipeline.

## I20. Request event recorder

**Code.** `go/lib/eventlog/recorder.go` — `Open`, `NewRecorder`, `Recorder.Surface`, `Surface.Start`, `Record`; `go/lib/eventlog/http.go` — `Surface.HTTPMiddleware`, `Begin`; `go/lib/eventlog/conn.go` — `Surface.Conn`; `go/lib/eventlog/natssink.go` — `NATSSink`, `EnsureStream`, `NATSBatchBytes`; `go/lib/eventlog/redisstream.go` — `RedisSink`, `IsRedisDSN`; `go/lib/eventlog/otel.go`

**Purpose.** Records the requests of a gateway's surfaces into the request event stream:
one record per request on `w17.requests.<domain>.<api>` (the `W17_REQUESTS` stream), for
the project's marketing and audit consumers, and — sampled — into the telemetry backend.
A surface hook starts a `Record` (the request path's one allocation), fills it and finishes
it; the batcher builds the envelope: the request and response by their redaction plans
(S22) under the per-domain lock's oneof numbers, then the `w17.RequestEventMeta`.

**Configuration.**

| Setting | Default / effect |
|---|---|
| `Domain`, `Surfaces` (purposes per surface) | required; a surface with no purpose has no recorder (`Surface` returns nil, whose methods are no-ops) |
| `Auth` | the auth response's `scopes` and `marketing_consent` numbers; `user_id` is field 2 by contract |
| `RecordCeiling` | 64 KiB per record; the request and response share it |
| `Stream` | the stream's limits when it creates it: 7 days, 10 GiB (halved, down to 64 MiB, while the server has no room for it, and logged), 1 replica, 2-minute duplicate window; an existing stream keeps its own |
| `Fail` | default: each undelivered record as numbered log lines (base64, under 16 KiB a line), and a report at most once a second |
| `Open(dsn)` | dials NATS (retries forever, logs every drop and return) and owns the connection; a `redis://` / `rediss://` DSN stores the stream on Redis Streams instead (`{w17:requests}`), opened by `go/lib/redis` (`cluster=true` → a cluster client). Every key of the request stream — the stream, its dead letters and the duplicate-window keys — carries the `{w17:requests}` hash tag, so the publish script and each consumer command stay on one slot |
| `Redis` | instead of `JS` / `NC`: the Redis client the batches are stored through, for a project whose bus is Redis alone; the stream is bounded by `Stream.MaxAge` (trimmed on publish) — Redis has no byte cap of its own |

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| I20.1 | A record MUST carry its meta (id, purposes, api, domain, method, route, status, code, start, duration, caller, membership kind, caller service, consent, client, request id, and on a stream `messages_sent` / `messages_received`), the request without its planned-out fields, and the response only when the method opts in and the call succeeded. | `TestRecorder_WritesTheEnvelope`, `TestRecorder_ResponseOnlyWhenOptedInAndOK`, `TestRecorder_MembershipKindFromTheDeclaredField`, `TestRecord_SetCallerServiceIsRecorded` |
| I20.2 | Marketing MUST record signed-in requests only; audit MUST record every request, anonymous and refused ones included. | `TestRecorder_PurposesPerRequest` |
| I20.3 | A record MUST fit its ceiling, and the cut fields' paths MUST be named, prefixed `request.` / `response.`; the client facts MUST be bounded as well — user agent, referrer and request id to `MaxClientField` (2 KiB) each, at most `MaxUTMParams` (8) UTM parameters (first by name) of `MaxUTMField` (256 B) per name and value — and a cut one named (`client.user_agent`, `client.referrer`, `client.utm`, `request_id`), so no header a client sends can push a record out of a batch; a client string that is not valid UTF-8 MUST be stored with the bad bytes replaced, not fail the record. | `TestRecorder_CutPathsArePrefixed`, `TestRecorder_ClientMetaIsBounded`, `TestRecorder_InvalidUTF8ClientIsStored` |
| I20.4 | A marketing record set to drop MUST NOT wait for room. | `TestRecorder_DropDoesNotWait` |
| I20.5 | The default failure path MUST write each undelivered record in numbered parts under the log driver's line limit, readable back into the record, and count those it has no encoding for. A batch the sink stored but did not acknowledge in time is logged as undelivered too; a hand redelivery of it within the stream's duplicate window (2 min) is dropped as a duplicate, after it stored twice (consumers deduplicate on the record id). | `TestRecorder_FailureLogLines` |
| I20.6 | Over JetStream, each surface's records MUST be stored on its subject, a batch's organizations on `W17-Orgs` and its id on `Nats-Msg-Id`. The organizations (`W17-Orgs`, the Redis entry's `orgs`) MUST be `*` whenever they cannot be named exactly: more than `MaxBatchTags`, an id holding `,` or `*`, or a list longer than 2 KiB. | `TestRecorder_OverJetStream`, `TestSubject`, `TestBatchOrgs_SaysStarWhenItCannotNameThemExactly`, `TestSinks_CarryTheBoundedOrgs` |
| I20.7 | The NATS sink MUST count a batch delivered only once stored, store a re-sent batch once, honour its context, and create the stream when a publish finds none. | `TestNATSSink_StoresEachBatchOnce`, `TestNATSSink_UnstoredBatchFails`, `TestNATSSink_HonoursItsContext`, `TestNATSSink_CreatesTheStreamOnDemand` |
| I20.8 | The HTTP middleware MUST finish the record the handler began, with the status, the client through the trusted proxies, the UTM parameters and the request id; the client and the request id MUST be in the record from the moment it begins (`Begin`, or the first recorded call through `Surface.Conn`), so a record finished inside the handler — a sync audit record — carries them too; a request without `Begin` MUST record nothing; the writer MUST keep `Flush` and `Hijack`. | `TestHTTPMiddleware_FinishesTheRecordTheHandlerBegan`, `TestHTTPMiddleware_SyncAuditThroughConnKeepsTheClient`, `TestHTTPMiddleware_SyncAuditFinishedInTheHandlerKeepsTheClient`, `TestHTTPMiddleware_OffSurfaceAndNoSlot`, `TestHTTPMiddleware_KeepsHijack` |
| I20.9 | `Surface.Conn` MUST record a request's first call of a recorded method into the request's record and pass every other call through. | `TestConn_RecordsTheRequestsBackendCall` |
| I20.10 | The caller MUST be read from the stamped metadata, outgoing or incoming, and an interceptor's untyped request and response MUST be recorded. | `TestRecord_SetCallerFromContext`, `TestRecord_InterceptorShape` |
| I20.11 | `Open` MUST start with NATS not up yet, and `Close` MUST close the connection it owns; `Open` and `Consumers.Serve` MUST NOT return the DSN's password in an error, a DSN that does not parse included. | `TestOpen_StartsBeforeNATSAndOwnsTheConnection`, `TestOpenAndServe_ABadDSNIsNotEchoedWithItsPassword` |
| I20.12 | A sampled record MUST reach the telemetry sink as a log record joined to its span, its body the record without its planned-out fields; without a sink nothing MUST be rendered; a record refused before it reached a batch MUST NOT be rendered. | `TestTelemetrySink_EmitsTheRecordJoinedToItsSpan`, `TestTelemetrySink_OffWithoutASink`, `TestRecorder_ARefusedRecordIsNotRenderedToTelemetry` |
| I20.13 | A sync audit record MUST hold its caller until its batch is stored; a later `Finish` MUST do nothing. | `TestRecorder_SyncAuditWaitsForTheAck` |
| I20.14 | The sync wait MUST NOT outlast `SyncWait`; the record MUST still be delivered after the request went on. | `TestRecorder_SyncAuditWaitIsBounded` |
| I20.15 | Marketing MUST never wait, whatever the method's mode. | `TestRecorder_SyncIsAuditOnly` |
| I20.16 | Through `Surface.Conn`, a sync audit method's backend call MUST return to the handler only once its record is stored, and the record MUST be stored once; nothing MUST write to a finished record (every setter — `SetClient`, `SetRequestID`, `SetRequest`, `SetResult`, `SetCaller*`, `SetCallerService` — and `FinishUnary` / `FinishStream` do nothing after `Finish`), so a record still queued after `SyncWait` is never written while the batcher reads it. | `TestConn_SyncAuditHoldsTheCall`, `TestHTTPMiddleware_LateSyncRecordIsNotWrittenAfterFinish` (under `-race`), `TestRecord_NoSetterWritesAFinishedRecord` |
| I20.17 | `EnsureStream` MUST create a missing stream within the server's storage, halving its cap while it does not fit and reporting the halving as an error (the cap stays until the stream is edited), and MUST leave an existing stream's limits as they are, logging every configured limit the existing stream does not have; a consumer process that creates the request stream MUST use its `RequestStream` limits. | `TestEnsureStream_FitsTheServerAndLeavesAnExistingStreamAlone`, `TestEnsureStream_AHalvedCapIsReported`, `TestEnsureStream_SaysWhenAnExistingStreamsLimitsDiffer`, `TestConsumers_CreateTheRequestStreamWithTheConfiguredLimits` |
| I20.18 | The caller's marketing consent MUST be carried, never applied: a signed-in request on a marketing surface MUST be recorded whether its consent is yes, no or not kept, and the record's `marketing_consent` MUST be the principal's value, unset when the auth response does not declare the field. Read through a gateway's auth cache, it is at most `ConsentCacheCeiling` (5 min) stale: `CapAuthCacheTTL` keeps a shorter TTL and caps a longer one (logged); a stream's consent is the one at connect. | `TestRecorder_ConsentIsCarriedNotApplied`, `TestCapAuthCacheTTL_KeepsWhatFitsAndCapsTheRest` |
| I20.19 | A record's organization MUST be the caller's `org_id` scope, from the stamped metadata or the auth response; no other scope MAY name one. | `TestRecorder_TheOrgScopeIsTheOrganization` |
| I20.20 | On Redis, each surface's batch MUST be stored with its subject, its id and its organizations as entry fields, a re-sent batch MUST be stored once within the duplicate window, and entries past the max age MUST be trimmed on publish. | `TestRedisSink_StoresTheBatchWithItsSubjectAndOrgs`, `TestRedisSink_ARetriedBatchIsStoredOnce`, `TestRedisSink_TrimsPastMaxAge` |
| I20.21 | A handler that panics after `Begin` MUST still be recorded, with the status written before the panic or 500, and the panic MUST go on unrecovered; a second `Begin` in one request MUST NOT drop the first record: every record begun is finished with the request's status. | `TestHTTPMiddleware_HandlerPanicAfterBeginIsStillRecorded`, `TestHTTPMiddleware_SecondBeginKeepsTheFirstRecord` |
| I20.22 | A referrer MUST be recorded without its query and fragment; a method that takes its credential in the URL (`Method.URLCredential`) MUST record no referrer, and a later record of the same surface whose referrer is a page seen calling such a method MUST record none either. | `TestHTTPMiddleware_URLCredentialRouteRecordsNoReferrer`, `TestHTTPMiddleware_ReferrerKeepsNoQueryAndOrdinaryPagesKeepTheirPath` |
| I20.23 | A recorder over NATS MUST bound its batches by the server's `max_payload` once the connection knows it, lowering the bound learnt at construction (NATS's default when it started before NATS) and never raising it. | `TestOpen_BatchesFollowTheServersMaxPayloadOnceConnected` |
| I20.24 | A streaming call's record MUST count the messages sent and received (`CountStream`, `MessageSent`, `MessageReceived`, safe from two goroutines) and hold the first message the client sent as its request; `FinishStream` records the stream's gRPC code and no response. | `TestRecord_StreamCountsItsMessages`, `TestRecord_MessageCountsFromTwoGoroutines` |
| I20.25 | A method without a redaction plan (or whose request or response fails to redact) MUST NOT be recorded at all, meta included: the record takes the failure path, without an encoding, and is reported. Fail closed: nothing of a request is stored that its plan does not cover. | `TestRecorder_ARequestWithoutARedactionPlanIsNotRecorded` |
| I20.26 | The recorder's own connection lines (lost, reconnected) MUST name the server without the DSN's credential. | `TestOpen_ReconnectLogMasksTheCredential` |
| I20.27 | A record MUST own the request it records (a copy taken at `SetRequest`): a streaming handler that reuses its receive buffer records the stream's first message, and a handler that edits what it decoded does not change the record. | `TestRecord_KeepsItsOwnCopyOfTheRequest` |

**Deliberate limits.**
- A request refused before its hook ran (a route that does not exist, a DPoP edge refusal) is not recorded; an admin request is recorded through its backend call, so an admin refusal before any call (no session) is not either — its sign-in is.
- One record per request: a second recorded backend call in the same admin request is not recorded.
- Capability-link pages are learned per surface and per process (the last 1024): a call made from such a page before it called its credential route, or served by another replica, records the page's path, credential included when the credential is in the path.
- The failure log is a second store of what the records hold (the redacted request, the client, the caller): its retention and who may read it are the log driver's, not the stream's.
- The consent a record carries is the caller's as of the auth verdict the request used: for a unary
  request at most `ConsentCacheCeiling` old (I20.18); for a stream, the verdict at connect — the
  re-auth watchdog (E17) re-probes the credential but does not refresh the record's caller, so a
  withdrawal during a long stream is not in that stream's record.
- Consent is not the recorder's to enforce: a marketing record is the project's usage data, and whether its caller may be sent marketing messages is for the consumer that sends them, which reads `marketing_consent`.

## I21. Request event consumers

**Code.** `go/lib/eventlog/consumer.go` — `MarketingConsumer`, `AuditConsumer`, `Consumers.Marketing`, `Consumers.Audit`, `Consumers.Run`, `Consumers.Serve`, `DecodeBatch`; `go/lib/eventlog/redisstream.go` (the Redis stream)

**Purpose.** The contract a project's marketing and audit integrations read the request
event stream through. A purpose is a method, so a consumer cannot be registered for the
wrong one by mistake. Each registered consumer reads from its own durable consumer on the
`W17_REQUESTS` stream and receives only the records of its purpose, decoded with the
method's own types when the binary links them. Each consumer fetches (JetStream) or
reads (Redis) one batch at a time and asks for the next only once it settled the
previous one, so no batch waits in the process while its `AckWait` runs.

**Configuration.**

| Setting | Default / effect |
|---|---|
| name (`Marketing` / `Audit`) | required, 1–64 of `A–Z a–z 0–9 _ -`: the identity its progress is kept under |
| subjects | `w17.requests.>`; narrower ones must stay under `w17.requests.` |
| `DurablePrefix` | required; durable `<prefix>-<purpose>-<name>` |
| `MaxDeliver` | 5 offers, then `_dlq.w17.requests.<purpose>.<name>` (`W17_REQUESTS_DLQ`) |
| `AckWait` | 30s per Consume |
| `Backoff` | 1s doubling to 1m between offers |
| `Stream` | the dead letter stream's limits, as the recorder's but 1 GiB |
| `RequestStream` | the `W17_REQUESTS` limits used when this process is the first to ensure the stream (consumers started before any recorder); zero → the recorder's defaults. Give it the recorders' `Stream`: the first binary to create the stream decides its limits |
| `Redis` | instead of `JS`: consume `{w17:requests}`, one consumer group per registered consumer (named as the durable), dead letters on `{w17:requests}:dlq`; `ConsumerName` (default `<hostname>-<pid>`) names this process in each group, `ClaimInterval` (1s) how often a failed batch is looked at for its retry |

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| I21.1 | Each consumer MUST receive only the records of its purpose, the request and response decoded with the method's types. | `TestConsumers_EachItsPurposeAndItsOwnProgress` |
| I21.2 | A consumer that fails MUST be offered the batch again after its backoff, without another consumer receiving it twice. | `TestConsumers_EachItsPurposeAndItsOwnProgress` |
| I21.3 | A batch its consumer fails (or panics on) MaxDeliver times MUST go to the dead letter subject with the reason and the original subject, and be reported; several consumers dead-lettering one batch MUST each store their own dead letter (its `Nats-Msg-Id` is the batch id scoped to the consumer's dead letter subject). A dead-letter publish that fails MUST leave the batch to be offered again after the backoff (the broker consumer has no delivery cap of its own; the SDK counts the attempts), and a batch offered past MaxDeliver MUST be dead-lettered without calling the consumer again. | `TestConsumers_DeadLetterAfterMaxDeliver`, `TestConsumers_TwoConsumersDeadLetterOneBatch`, `TestConsumers_AFailedDeadLetterAtTheCapIsRetried` |
| I21.4 | Registration MUST refuse a bad name, a subject outside the stream and a duplicate of one purpose. | `TestConsumers_Registration` |
| I21.5 | A record whose method the binary does not link MUST keep its bytes; a record without meta MUST NOT decode. | `TestDecodeBatch_UnlinkedTypesKeepTheirBytes` |
| I21.6 | `Serve` MUST refuse an empty DSN and, with NATS down, wait for it until its context ends. | `TestConsumers_ServeNeedsADSNAndStopsWithItsContext` |
| I21.7 | On Redis, I21.1–I21.3 MUST hold as on JetStream: each consumer its purpose and its own group, a failed batch offered again after its backoff without another consumer receiving it twice, MaxDeliver failures moved to the dead letter stream with the reason and subject and then acknowledged; a batch on a subject the consumer does not read MUST be acknowledged without calling it. | `TestRedisConsumers_EachItsPurposeAndItsOwnProgress`, `TestRedisConsumers_DeadLetterAfterMaxDeliver`, `TestRedisConsumers_AnotherSubjectIsNotOffered`, `TestSubjectMatches` |
| I21.8 | `Open` and `Serve` MUST pick the backend by the DSN's scheme. | `TestRedisDSN_OpenAndServe` |
| I21.9 | A batch MUST NOT be offered again, nor have its attempt count raised, because it waited behind a slow Consume: on JetStream, and on Redis across processes. | `TestConsumers_QueuedBatchesAreNotRedelivered`, `TestConsumers_QueuedBatchesAreNotRedelivered_Redis` |
| I21.10 | On a cluster-mode Redis (`cluster=true`) the recorder MUST store through its publish script and a consumer's group MUST read the batches back, every key on the `{w17:requests}` slot. | `TestRedisDSN_Cluster_OpenAndServe` (live, CI's cluster job) |
| I21.11 | On Redis the claim loop MUST page through the whole pending list, each page starting after the last entry of the previous one, so a due batch behind a page of entries that are not due is still offered again. | `TestRedisConsumers_AFailedBatchBehindAFullPageIsOfferedAgain` |
| I21.12 | On Redis, a consumer group that went away under a running consumer (a Redis restarted without its data, a deleted key) MUST be created again by the consumer, which goes on reading; a batch still being served MUST NOT be offered again by the claim loop. | `TestRedisConsumers_AGroupThatWentAwayIsCreatedAgain`, `TestRedisConsumers_ABatchInFlightIsNotOfferedAgain` |

**Deliberate limits.**
- Delivery is at least once: a consumer deduplicates on the record id.
- A batch is acknowledged as a whole: a consumer that handled part of it and failed is offered all of it again.
- On Redis every consumer group reads every subject's batches whole and settles those outside its subjects; there is no per-subject read.

---

## I21a. Request consumers on system events (go/lib/eventlog `SystemEvents*`)

**Purpose.** On the 0.3 contract the request event stream is retired: every
node records the calls it serves as system events (`go/lib/sysevents`), and
ONE subscriber per domain (`go/lib/sysevents/subscriber`) reads each batch
once. The adapter keeps every consumer written against this package working
unchanged: `MarketingSystemEvents`, `AuditSystemEvents` and
`SystemEventsConsumer` turn one consumer into a `subscriber.Consumer`, and
`Consumers.SystemEvents(opts)` turns every registered one into the
`[]subscriber.Registered` the subscriber runs (each named
`<purpose>-<name>`, a Slow consumer).

**What a record is.** One edge event (a REST, rpc, cli, MCP or admin call —
`SystemEvent.edge` set) whose purposes include the consumer's:
- `api` from the origin (rest → REST, rpc and cli → RPC, mcp → MCP,
  admin → ADMIN); `domain` from `SystemEventsOptions.Domain`; the subject
  `w17.requests.<domain>.<api>`, one `ConsumedBatch` per subject, in the
  order the events were recorded;
- `method` the subscriber's resolved method, `route`, `http_status`,
  `grpc_code`, `start`, `duration_micros`, `trace_id` (hex), `request_id`,
  the message counts, the client (utm keys without `utm_`);
- the caller from the event's verified metadata: `user_id` (field 2 of the
  stamped auth response), `membership_kind` and — when the edge set none —
  `marketing_consent` at the `AuthFields` numbers, `org_id` from
  `x-w17-scope-org_id` (else the response's scopes), `caller_service` from a
  private surface's `x-w17-caller` / `x-w17-caller-domain`;
- `Request` / `Response`: the subscriber's REDACTED messages; `RequestRaw` /
  `ResponseRaw` their encoding. No envelope numbers, never truncated.

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| I21a.1 | A consumer MUST receive only edge events whose purposes include its own; marketing only signed-in calls (a user id). | `TestSystemEvents_Marketing`, `TestSystemEvents_AuditSubjectsAndErrors` |
| I21a.2 | A record's id MUST be derived from the event's trace and span ids, and a batch's from its records', so a redelivered batch carries the same ids. | `TestSystemEvents_Marketing` |
| I21a.3 | A consumer's error MUST fail the delivery (the subscriber redelivers it); subjects MUST stay under `w17.requests.` and filter as NATS subjects. | `TestSystemEvents_AuditSubjectsAndErrors`, `TestMatchSubject` |
| I21a.4 | `Consumers.SystemEvents` MUST hand every registered consumer to the subscriber, named `<purpose>-<name>`. | `TestConsumers_SystemEvents` |

## I22. Plugin hooks

**Code.** `go/lib/pluginhook/pluginhook.go` — `Conn`, `Lazy`, `Late`, `Conn.Set`, `Unary`, `ErrNotConnected`

**Purpose.** How a plugin's code calls its project back: a hook the activation binds to
a business method of the plugin's domain. The generated bundle hands the plugin one
function per bound method, built with `Unary` over a `Conn`. The plugin runs in the
storage tier and the hook's method in the business tier, so the connection is bound
late and neither tier waits for the other at boot.

**Configuration.**

| Constructor | Behaviour |
|---|---|
| `Lazy(dial)` | a standalone storage bundle: dials on the first call, under the `Conn`'s lock, so concurrent first calls dial once; a failed dial is returned to that call and retried on the next |
| `Late()` + `Set(cc)` | a composed binary: the in-process business tier is set once it is registered; a call before `Set` returns `ErrNotConnected` (a plain error, no gRPC status) |

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| I22.1 | A `Late` connection MUST answer `ErrNotConnected` until `Set`, then carry every call over the connection set. | `TestUnary_LateConn` |
| I22.2 | A `Lazy` connection MUST dial once, reuse the connection, and retry a failed dial on the next call. | `TestUnary_LazyConnDialsOnceAndRetriesAFailure` |
| I22.3 | The verified caller MUST ride the hook call (`ForwardToOutgoing`, I12): the project's method sees the principal the plugin's handler was called with. | `TestUnary_LateConn` |

**Deliberate limits.**
- Unary methods only.
- The call goes from the storage tier straight to the business tier of the same domain,
  relaying the principal: it does not pass a gateway, so no gateway ACL runs on it. The
  hook's method is the project's own code, trusted as every inter-tier call is (I10).
