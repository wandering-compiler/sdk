"""System events: every call the tier serves becomes ONE ``w17.sysevents.SystemEvent``.

Wire-compatible with sdk/go's recorder (``go/lib/sysevents``): the same
events, batched into the same ``SystemEvents``, written to the same stream of
the domain's broker — channel ``w17-system``, topic ``sysevents.<service>``,
kept 24 hours — where sdk/go's subscriber (telemetry, marketing, audit) reads
them. Each event names the method by its type id (FNV-1a 64 of
``/pkg.Service/Method``), carries the request and the response, redacted
(see below; a stream carries its message counts instead), timing, the
code and status message the caller received, the W3C trace context and the
request metadata filtered as an event envelope's is (no credential, no
transport key); its origin is ``business``.

Redacted at the source: a request or response is encoded through the
redaction plans the compiler generates per message type (the ``sensitive``
and credential fields left out, at any depth), which the manifest's
``redaction`` section carries and the runtime registers into ``redact.DEFAULT``
— the encoding sdk/go's ``redact.Set.Append`` writes. A message of a type
without a plan is not written at all (deny by default), nor are unknown
fields, extensions or ``Any``/``Struct``/``Value``/``ListValue``: the stream
never holds a secret such as a token shown once at its creation. A failed
call carries its request and no response.

The request path takes one step: the server hands the call's references (the
request and response messages, the incoming metadata, the trace, the timing)
to ONE in-process queue, nothing serialized. One writer task per queue builds
the events, closes a batch at ``W17_SYSEVENTS_BATCH_BYTES`` or
``W17_SYSEVENTS_BATCH_WAIT`` after its first event, and writes it, retrying
with backoff while the broker fails. Meanwhile the queue fills and the
overload rule decides (``W17_SYSEVENTS_OVERLOAD``): ``drop`` (the default)
samples events out from ``W17_SYSEVENTS_START_THROTTLE`` and drops them at
``W17_SYSEVENTS_HARD_MAX``, counting them on the next batch; ``slow`` makes a
call wait for room before its handler runs, up to 50 ms, and then answers
``RESOURCE_EXHAUSTED`` — the one way telemetry changes an answer.

The trace context is read from the incoming ``traceparent`` (a new root
without one); each call has its own span id, and the handler's outgoing
calls carry ``traceparent`` naming the call's span as their parent (OTel's
propagator replaces it when OpenTelemetry is on). ``trace_from_context(ctx)``
returns it.

Each call also records its chain (``SystemEvent.chain``): the origins of the
calls it was made under, the edge first, read from the incoming
``w17-origins`` (``ORIGINS_KEY``). The handler's outgoing calls carry
``w17-origins`` with the recorder's own origin added, so the callee records
``[..., "business"]``; ``chain_from_context(ctx)`` returns it, and an
outbound call (``start_outbound``) records it as its chain.

Besides the calls, the recorder records the process's in-process metrics
(``metrics.DEFAULT``: its own ``w17.sysevents.*`` counters among them) as a
``KIND_METRICS`` event every ``W17_SYSEVENTS_METRICS_INTERVAL`` (15 s; ``off``
turns it off) and once more at the drain — never dropped by the overload rule
— and each call the tier makes through the business companion (an egress
client, a file store) as a ``KIND_CLIENT`` event, a child of the call that made
it (``start_outbound``). Every batch carries ``W17_ENV`` and
``W17_SERVICE_VERSION`` (``SystemEvents.environment``, ``.service_version``).

``W17_SYSEVENTS=off`` turns it off; so does a manifest whose ``events``
section names no broker DSN. The drain writes what is queued before the
buses close.
"""

from __future__ import annotations

import asyncio
import collections
import logging
import math
import os
import random
import re
import secrets
import socket
import time
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field, replace
from typing import Any, Protocol

from grpclib.const import Status
from grpclib.exceptions import GRPCError

from . import metrics, redact
from .context import Context, Metadata

__all__ = [
    "CHANNEL",
    "TOPIC_PREFIX",
    "STREAM_MAX_AGE",
    "ORIGIN_BUSINESS",
    "OVERLOAD_DROP",
    "OVERLOAD_SLOW",
    "ENV_ENABLED",
    "ENV_OVERLOAD",
    "ENV_HARD_MAX",
    "ENV_START_THROTTLE",
    "ENV_BATCH_BYTES",
    "ENV_BATCH_WAIT",
    "ENV_QUEUES",
    "ENV_METRICS_INTERVAL",
    "ENV_ENVIRONMENT",
    "ENV_SERVICE_VERSION",
    "DEFAULT_METRICS_INTERVAL",
    "KIND_UNARY",
    "KIND_STREAM",
    "KIND_METRICS",
    "KIND_CLIENT",
    "Outbound",
    "start_outbound",
    "outbound_from_context",
    "process",
    "set_process",
    "Config",
    "Stats",
    "Sink",
    "StreamSink",
    "MemorySink",
    "Recorder",
    "Trace",
    "TRACEPARENT_KEY",
    "ORIGINS_KEY",
    "MAX_CHAIN",
    "chain_from_context",
    "type_id",
    "topic",
    "parse_traceparent",
    "new_trace",
    "trace_from_context",
    "config_from_env",
    "parse_go_duration",
]

log = logging.getLogger("w17_business.sysevents")

#: The eventbus channel of system events (Go: sysevents.Channel).
CHANNEL = "w17-system"
#: Every system-event topic starts with it: ``sysevents.<service>``.
TOPIC_PREFIX = "sysevents."
#: How long the stream keeps an event (Go: sysevents.StreamMaxAge).
STREAM_MAX_AGE = 24 * 3600.0
#: The origin every event this tier records carries.
ORIGIN_BUSINESS = "business"

OVERLOAD_DROP = "drop"
OVERLOAD_SLOW = "slow"

ENV_ENABLED = "W17_SYSEVENTS"  # on | off (default on)
ENV_OVERLOAD = "W17_SYSEVENTS_OVERLOAD"  # drop | slow
ENV_HARD_MAX = "W17_SYSEVENTS_HARD_MAX"  # entries
ENV_START_THROTTLE = "W17_SYSEVENTS_START_THROTTLE"  # entries
ENV_BATCH_BYTES = "W17_SYSEVENTS_BATCH_BYTES"  # bytes
ENV_BATCH_WAIT = "W17_SYSEVENTS_BATCH_WAIT"  # a Go duration (1s, 250ms)
ENV_QUEUES = "W17_SYSEVENTS_QUEUES"  # count
ENV_METRICS_INTERVAL = "W17_SYSEVENTS_METRICS_INTERVAL"  # a Go duration, or off
#: Every batch is stamped with them (SystemEvents.environment, .service_version).
ENV_ENVIRONMENT = "W17_ENV"
ENV_SERVICE_VERSION = "W17_SERVICE_VERSION"

DEFAULT_HARD_MAX = 65536
DEFAULT_SLOW_WAIT = 0.050
DEFAULT_BATCH_BYTES = 256 << 10
DEFAULT_BATCH_WAIT = 1.0
DEFAULT_RETRY_MIN = 0.100
DEFAULT_RETRY_MAX = 10.0
#: The metrics interval config_from_env sets when W17_SYSEVENTS_METRICS_INTERVAL is unset.
DEFAULT_METRICS_INTERVAL = 15.0
#: One sink write attempt; a timed-out attempt is retried like a failed one.
WRITE_TIMEOUT = 30.0

KIND_UNARY = 1
KIND_STREAM = 2
KIND_METRICS = 3
KIND_CLIENT = 4

_U32 = (1 << 32) - 1


def topic(service: str) -> str:
    """The topic a service's batches are written under."""
    return TOPIC_PREFIX + service


def type_id(full_method: str) -> int:
    """The stable id of a method: FNV-1a 64 of its full name
    (``/pkg.Service/Method``, UTF-8), as Go's ``sysevents.TypeID``."""
    h = 0xCBF29CE484222325
    for b in full_method.encode():
        h ^= b
        h = (h * 0x100000001B3) & 0xFFFFFFFFFFFFFFFF
    return h


# --- config (config.go) -------------------------------------------------------


@dataclass(frozen=True)
class Config:
    """A Recorder's configuration; zero fields take their defaults
    (``with_defaults``). Durations are in seconds."""

    service: str = ""
    instance: str = ""
    origin: str = ORIGIN_BUSINESS
    hard_max: int = 0
    start_throttle: int = 0
    queues: int = 0
    overload: str = ""
    slow_wait: float = 0.0
    batch_bytes: int = 0
    batch_wait: float = 0.0
    retry_min: float = 0.0
    retry_max: float = 0.0
    #: Every this long the process's metrics (``metrics``' snapshot) are
    #: recorded as one KIND_METRICS event, and once more at close; 0 → none
    #: (config_from_env sets DEFAULT_METRICS_INTERVAL).
    metrics_interval: float = 0.0
    #: The registry snapshotted; None → metrics.DEFAULT.
    metrics: metrics.Registry | None = field(default=None, compare=False)
    #: Stamped on every batch; "" leaves them unset.
    environment: str = ""
    service_version: str = ""

    def with_defaults(self) -> Config:
        c = self
        hard_max = c.hard_max if c.hard_max > 0 else DEFAULT_HARD_MAX
        start = c.start_throttle if c.start_throttle > 0 else hard_max // 2
        start = min(start, hard_max)
        queues = c.queues if c.queues > 0 else 1
        queues = min(queues, hard_max)
        retry_min = c.retry_min if c.retry_min > 0 else DEFAULT_RETRY_MIN
        retry_max = c.retry_max if c.retry_max > 0 else DEFAULT_RETRY_MAX
        return replace(
            c,
            hard_max=hard_max,
            start_throttle=start,
            queues=queues,
            overload=OVERLOAD_SLOW if c.overload == OVERLOAD_SLOW else OVERLOAD_DROP,
            slow_wait=c.slow_wait if c.slow_wait > 0 else DEFAULT_SLOW_WAIT,
            batch_bytes=c.batch_bytes if c.batch_bytes > 0 else DEFAULT_BATCH_BYTES,
            batch_wait=c.batch_wait if c.batch_wait > 0 else DEFAULT_BATCH_WAIT,
            retry_min=retry_min,
            retry_max=max(retry_max, retry_min),
            instance=c.instance or socket.gethostname(),
            metrics_interval=max(c.metrics_interval, 0.0),
            metrics=c.metrics if c.metrics is not None else metrics.DEFAULT,
        )


_GO_UNITS = {"ns": 1, "us": 1_000, "µs": 1_000, "μs": 1_000, "ms": 1_000_000, "s": 1_000_000_000,
             "m": 60_000_000_000, "h": 3_600_000_000_000}
_NUM = re.compile(r"([0-9]*)(?:\.([0-9]*))?")
_UNIT = re.compile(r"[^0-9.]+")


def parse_go_duration(s: str) -> int | None:
    """Go's ``time.ParseDuration``: ``[-+]`` and one or more ``<decimal><unit>``
    (``1s``, ``250ms``, ``1m30s``, ``.5h``), units ns us µs ms s m h; ``0``
    alone. Nanoseconds, or None when it does not parse."""
    neg = False
    if s[:1] in ("+", "-"):
        neg, s = s[0] == "-", s[1:]
    if s == "0":
        return 0
    if not s:
        return None
    total = 0
    while s:
        m = _NUM.match(s)
        whole, frac = (m.group(1), m.group(2)) if m else ("", None)
        if not whole and not frac:
            return None
        s = s[m.end():] if m else s
        u = _UNIT.match(s)
        if u is None or u.group(0) not in _GO_UNITS:
            return None
        mult = _GO_UNITS[u.group(0)]
        s = s[u.end():]
        total += int(whole or "0") * mult
        if frac:
            total += int(frac) * mult // 10 ** len(frac)
    return -total if neg else total


def _env_int(env: Mapping[str, str], name: str) -> int:
    v = (env.get(name) or "").strip()
    if not v:
        return 0
    try:
        n = int(v, 10)
    except ValueError:
        n = 0
    if n <= 0 or not v.lstrip("+-").isdigit():
        log.warning("sysevents: %s=%r is not a positive integer; using the default", name, v)
        return 0
    return n


def config_from_env(service: str, env: Mapping[str, str] | None = None) -> tuple[Config, bool]:
    """The Config of a tier named ``service`` from the ``W17_SYSEVENTS*``
    environment, and whether system events are on (``W17_SYSEVENTS`` is not
    off). A value that does not parse is logged and left at its default:
    telemetry settings never stop a tier from starting (Go's ConfigFromEnv)."""
    env = os.environ if env is None else env
    enabled = True
    v = (env.get(ENV_ENABLED) or "").strip().lower()
    if v in ("off", "false", "0", "no"):
        enabled = False
    elif v not in ("", "on", "true", "1", "yes"):
        log.warning("sysevents: %s=%r is neither on nor off; system events stay on", ENV_ENABLED, v)
    overload = ""
    v = (env.get(ENV_OVERLOAD) or "").strip().lower()
    if v in (OVERLOAD_DROP, OVERLOAD_SLOW):
        overload = v
    elif v:
        log.warning("sysevents: %s=%r is neither drop nor slow; using drop", ENV_OVERLOAD, v)
    batch_wait = 0.0
    v = (env.get(ENV_BATCH_WAIT) or "").strip()
    if v:
        ns = parse_go_duration(v)
        if ns is not None and ns > 0:
            batch_wait = ns / 1e9
        else:
            log.warning("sysevents: %s=%r is not a positive duration; using the default", ENV_BATCH_WAIT, v)
    metrics_interval = DEFAULT_METRICS_INTERVAL
    v = (env.get(ENV_METRICS_INTERVAL) or "").strip().lower()
    if v in ("0", "off", "false", "no"):
        metrics_interval = 0.0
    elif v:
        ns = parse_go_duration(v)
        if ns is not None and ns >= 0:
            metrics_interval = ns / 1e9
        else:
            log.warning("sysevents: %s=%r is not a duration (or off); using %gs", ENV_METRICS_INTERVAL, v,
                        DEFAULT_METRICS_INTERVAL)
    cfg = Config(
        service=service,
        overload=overload,
        hard_max=_env_int(env, ENV_HARD_MAX),
        start_throttle=_env_int(env, ENV_START_THROTTLE),
        batch_bytes=_env_int(env, ENV_BATCH_BYTES),
        queues=_env_int(env, ENV_QUEUES),
        batch_wait=batch_wait,
        metrics_interval=metrics_interval,
        environment=(env.get(ENV_ENVIRONMENT) or "").strip(),
        service_version=(env.get(ENV_SERVICE_VERSION) or "").strip(),
    )
    return cfg, enabled


# --- trace (trace.go) -----------------------------------------------------------

TRACEPARENT_KEY = "traceparent"
_ZERO16 = bytes(16)
_ZERO8 = bytes(8)
_LOWER_HEX = frozenset("0123456789abcdef")


@dataclass(frozen=True)
class Trace:
    """A call's W3C trace context: the trace (the caller's, or new at a root),
    the call's own span, the caller's span (zero at a root), the flags."""

    trace_id: bytes = _ZERO16
    span_id: bytes = _ZERO8
    parent_span_id: bytes = _ZERO8
    flags: int = 0

    @property
    def is_root(self) -> bool:
        return self.parent_span_id == _ZERO8

    def traceparent(self) -> str:
        """``00-<trace id>-<span id>-<flags>``: this call as the parent."""
        return f"00-{self.trace_id.hex()}-{self.span_id.hex()}-{self.flags:02x}"


def _hex(s: str, n: int) -> bytes | None:
    if len(s) != 2 * n or not _LOWER_HEX.issuperset(s):
        return None
    return bytes.fromhex(s)


def parse_traceparent(v: str) -> Trace | None:
    """A W3C ``traceparent`` value, the sender's span in ``span_id``; None for
    a malformed one, version ``ff``, or an all-zero trace or span id."""
    if len(v) < 55 or v[2] != "-" or v[35] != "-" or v[52] != "-":
        return None
    ver = _hex(v[0:2], 1)
    if ver is None or ver[0] == 0xFF:
        return None
    if len(v) > 55 and (ver[0] == 0 or v[55] != "-"):
        return None
    tid, sid, flags = _hex(v[3:35], 16), _hex(v[36:52], 8), _hex(v[53:55], 1)
    if tid is None or sid is None or flags is None or tid == _ZERO16 or sid == _ZERO8:
        return None
    return Trace(trace_id=tid, span_id=sid, flags=flags[0])


def _random_id(n: int) -> bytes:
    while True:
        b = secrets.token_bytes(n)
        if any(b):
            return b


def new_trace(traceparent: str | None) -> Trace:
    """A call's trace context: the incoming ``traceparent`` as the parent, else a
    new trace (sampled); a new span id either way."""
    parent = parse_traceparent(traceparent) if traceparent else None
    if parent is not None:
        return Trace(trace_id=parent.trace_id, span_id=_random_id(8), parent_span_id=parent.span_id,
                     flags=parent.flags)
    return Trace(trace_id=_random_id(16), span_id=_random_id(8), flags=0x01)


_TRACE_KEY = object()


def trace_from_context(ctx: Context) -> Trace | None:
    """The trace context the recorder made for the call ``ctx`` serves (its
    ``span_id`` is the call's span); None outside a recorded call."""
    return ctx.value(_TRACE_KEY)


def _with_trace(ctx: Context, t: Trace) -> Context:
    """The handler's ctx: the trace on it, and ``traceparent`` on the outgoing
    metadata, so the handler's own calls carry this call as their parent."""
    return ctx.with_value(_TRACE_KEY, t).with_outgoing(ctx.outgoing.with_set(TRACEPARENT_KEY, t.traceparent()))


# --- chain (chain.go) -----------------------------------------------------------

#: The metadata a node passes its chain on in: the origins of the calls the
#: outgoing call is made under, the edge first, comma separated
#: (``rest,business``). The callee records it as its event's chain and passes
#: it on with its own origin added. Gateway-owned (an edge strips it from
#: client input) and never copied into an event's metadata.
ORIGINS_KEY = "w17-origins"
#: Bounds a chain: a longer incoming one keeps its first MAX_CHAIN origins.
MAX_CHAIN = 16
_ORIGIN_CHARS = frozenset("abcdefghijklmnopqrstuvwxyz0123456789_-")
_CHAIN_KEY = object()


def _valid_origin(o: str) -> bool:
    """Whether ``o`` can be a chain's origin: 1 to 32 of ``[a-z0-9_-]``."""
    return 0 < len(o) <= 32 and _ORIGIN_CHARS.issuperset(o)


def _incoming_chain(md: Metadata) -> tuple[str, ...]:
    """The chain ``md`` names: its FIRST ``w17-origins`` value (one a node set,
    never one appended after it), each origin a token; an origin that is not
    one ends the chain there."""
    v = md.first(ORIGINS_KEY)
    if not v:
        return ()
    out: list[str] = []
    for o in v.split(","):
        if len(out) == MAX_CHAIN or not _valid_origin(o):
            break
        out.append(o)
    return tuple(out)


def _under(chain: tuple[str, ...], origin: str) -> tuple[str, ...]:
    """The chain the calls made by a call of ``origin``, itself made under
    ``chain``, carry: ``chain`` with ``origin`` added (bounded by MAX_CHAIN)."""
    if not _valid_origin(origin) or len(chain) >= MAX_CHAIN:
        return chain
    return (*chain, origin)


def _with_chain(ctx: Context, chain: tuple[str, ...]) -> Context:
    """The handler's ctx: the chain its calls are made under on it, and on the
    outgoing metadata (``w17-origins``, replacing any value there)."""
    ctx = ctx.with_value(_CHAIN_KEY, chain)
    if not chain:
        return ctx
    return ctx.with_outgoing(ctx.outgoing.with_set(ORIGINS_KEY, ",".join(chain)))


def chain_from_context(ctx: Context) -> tuple[str, ...]:
    """The chain the calls made from ``ctx`` are made under: the served call's
    chain with its origin added (empty outside a recorded call)."""
    return ctx.value(_CHAIN_KEY) or ()


# --- sinks (sink.go) --------------------------------------------------------------


class Sink(Protocol):
    """Takes the recorder's batches. ``write`` is awaited by one writer per
    queue, one batch at a time; raising makes the writer retry the same batch
    with backoff."""

    async def write(self, batch: Any) -> None: ...


class StreamSink:
    """Writes each batch to the domain's broker — channel ``w17-system``,
    topic ``sysevents.<service>`` — through an event publisher (opened with a
    24 h stream max age, as Go's OpenStream)."""

    def __init__(self, publisher: Any) -> None:
        self.publisher = publisher

    async def write(self, batch: Any) -> None:
        await self.publisher.dispatch(Context(), CHANNEL, topic(batch.service), batch)


class MemorySink:
    """Hands each batch to in-process subscribers (tests)."""

    def __init__(self) -> None:
        self.batches: list[Any] = []
        self._subs: list[Callable[[Any], Any]] = []

    def subscribe(self, fn: Callable[[Any], Any]) -> None:
        self._subs.append(fn)

    async def write(self, batch: Any) -> None:
        self.batches.append(batch)
        for fn in self._subs:
            fn(batch)


# --- the recorder (recorder.go, writer.go) ---------------------------------------


@dataclass
class Stats:
    """A Recorder's counters."""

    enqueued: int = 0
    dropped: int = 0
    batches: int = 0
    written: int = 0
    write_failures: int = 0


class _Pending:
    """One call as the request path hands it over: references and scalars,
    nothing serialized."""

    __slots__ = ("type_id", "kind", "req", "resp", "md", "start_ns", "dur_ns", "code", "message", "trace",
                 "n_in", "n_out", "origin", "chain", "_t0", "_slot", "_queue")

    def __init__(self, tid: int, kind: int, md: Metadata, trace: Trace, origin: str, queue: _Queue) -> None:
        self.type_id = tid
        self.kind = kind
        self.req: Any = None
        self.resp: Any = None
        self.md = md
        self.start_ns = time.time_ns()
        self._t0 = time.perf_counter_ns()
        self.dur_ns = 0
        self.code = 0
        self.message = ""
        self.trace = trace
        self.n_in = 0
        self.n_out = 0
        self.origin = origin
        #: The origins the call was made under (SystemEvent.chain).
        self.chain: tuple[str, ...] = ()
        self._slot = False
        self._queue = queue


class _Queue:
    """One bounded queue and its overload state; ``depth`` counts the slots
    taken (taken before an event is queued — under slow before the handler —
    and given back when the writer takes it)."""

    def __init__(self, capacity: int, start: int) -> None:
        self.items: collections.deque[_Pending] = collections.deque()
        self.capacity = capacity
        self.start = start
        self.depth = 0
        self.closed = False
        self.wake = asyncio.Event()
        # Set (and replaced) whenever a slot is given back while a slowed call
        # waits for one.
        self._changed: asyncio.Event | None = None

    def admit_drop(self) -> bool:
        depth = self.depth
        if depth >= self.start:
            if depth >= self.capacity:
                return False
            if random.random() * (self.capacity - self.start) >= self.capacity - depth:
                return False
        self.depth += 1
        return True

    def changed(self) -> asyncio.Event:
        if self._changed is None:
            self._changed = asyncio.Event()
        return self._changed

    def release(self) -> None:
        self.depth -= 1
        ev = self._changed
        if ev is not None:
            self._changed = None
            ev.set()

    async def admit_slow(self, ctx: Context, deadline: float) -> None:
        """Slow's rule: in the band, wait (until ``deadline``, monotonic) for the
        depth to fall under start, then take a slot; at capacity wait until the
        deadline for one, else raise _Full. Raises the ctx's status when ctx
        ends first."""
        if self.start <= self.depth < self.capacity:
            while self.depth >= self.start and await self._wait(ctx, deadline):
                pass
        while self.depth >= self.capacity:
            if not await self._wait(ctx, deadline):
                raise _Full
        self.depth += 1

    async def _wait(self, ctx: Context, deadline: float) -> bool:
        """Wait for a slot to be given back, until ``deadline``; False once it
        passed. Raises the ctx's status when ctx ends first."""
        left = deadline - time.monotonic()
        if left <= 0:
            return False
        _check_ctx(ctx)
        rem = ctx.time_remaining()
        try:
            await asyncio.wait_for(self.changed().wait(), left if rem is None else max(min(left, rem), 0.0))
        except TimeoutError:
            pass
        _check_ctx(ctx)
        return True


def _check_ctx(ctx: Context) -> None:
    rem = ctx.time_remaining()
    if ctx.is_done() or (rem is not None and rem <= 0):
        raise _ctx_status(ctx)


class _Full(Exception):
    pass


def _ctx_status(ctx: Context) -> GRPCError:
    from .context import CtxError

    if ctx.err() is CtxError.CANCELED:
        return GRPCError(Status.CANCELLED, str(CtxError.CANCELED))
    return GRPCError(Status.DEADLINE_EXCEEDED, str(CtxError.DEADLINE_EXCEEDED))


_SCOPE = "w17_business.sysevents"
_enqueued_c = metrics.DEFAULT.counter("w17.sysevents.enqueued", "{event}", "System events queued.", scope=_SCOPE)
_dropped_c = metrics.DEFAULT.counter("w17.sysevents.dropped", "{event}",
                                     "System events dropped under overload or lost at shutdown.", scope=_SCOPE)
_batches_c = metrics.DEFAULT.counter("w17.sysevents.batches", "{batch}", "System event batches written to the sink.",
                                     scope=_SCOPE)
_write_failures_c = metrics.DEFAULT.counter("w17.sysevents.write_failures", "{write}",
                                            "Failed batch writes; each one is retried with backoff.", scope=_SCOPE)


class _Instruments:
    """The recorder's own metrics on the process registry (Go's
    sysevents/metrics.go), each series carrying ``service``:
    w17.sysevents.{enqueued,dropped,batches,write_failures}."""

    def __init__(self, service: str, registry: metrics.Registry | None = None) -> None:
        attrs = {"service": service}
        if registry is None or registry is metrics.DEFAULT:
            cs = (_enqueued_c, _dropped_c, _batches_c, _write_failures_c)
        else:
            cs = tuple(registry.counter(c.desc.name, c.desc.unit, c.desc.description, scope=_SCOPE)
                       for c in (_enqueued_c, _dropped_c, _batches_c, _write_failures_c))
        self.enqueued, self.dropped, self.batches, self.write_failures = (c.bind(attrs) for c in cs)

    def add(self, name: str, n: int) -> None:
        if n:
            getattr(self, name).add(n)


class _Built:
    """An event built already (a metrics snapshot, an outbound call): the
    writer takes it as it is."""

    __slots__ = ("ev",)

    def __init__(self, ev: Any) -> None:
        self.ev = ev


class Recorder:
    """Records every call the server hands it as one system event. One per
    process (``open_stream`` shares it); ``close`` drains it.

    ``sink`` None records nothing: ``start`` answers None and the server only
    calls through."""

    def __init__(self, cfg: Config, sink: Sink | None, pool: Any = None) -> None:
        self.cfg = cfg.with_defaults()
        self.sink = sink
        self._stats = Stats()
        self._since_batch = 0
        self._closed = sink is None
        self._abort = False
        self._in = _Instruments(self.cfg.service, self.cfg.metrics)
        if pool is None:
            from .descriptors import default_pool

            pool = default_pool()
        self._event_cls = pool.message("w17.sysevents.SystemEvent")
        self._batch_cls = pool.message("w17.sysevents.SystemEvents")
        self._metrics_task: asyncio.Task[None] | None = None
        n = self.cfg.queues
        capacity = (self.cfg.hard_max + n - 1) // n
        start = self.cfg.start_throttle * capacity // self.cfg.hard_max
        self._queues = [_Queue(capacity, start) for _ in range(n)] if sink is not None else []
        self._writers: list[asyncio.Task[None]] = []
        self._ids: dict[str, int] = {}

    @property
    def slow(self) -> bool:
        return self.cfg.overload == OVERLOAD_SLOW

    def stats(self) -> Stats:
        return replace(self._stats)

    # --- the request path -------------------------------------------------------

    def _start_writers(self) -> None:
        """Start the writers (and the metrics loop) on the running loop, once:
        on the first call, or ``start_background`` at boot."""
        if not self._writers and self._queues and not self._closed:
            loop = asyncio.get_running_loop()
            self._writers = [loop.create_task(self._write(q)) for q in self._queues]
            if self.cfg.metrics_interval > 0:
                self._metrics_task = loop.create_task(self._metrics_loop())

    def start_background(self) -> None:
        """Start the writers and the metrics loop now (the runtime calls it
        at boot, so a tier that serves no call still reports its metrics)."""
        self._start_writers()

    # --- metrics (recorder.go: metricsLoop) ---------------------------------------

    async def _metrics_loop(self) -> None:
        while True:
            await asyncio.sleep(self.cfg.metrics_interval)
            if self._closed:
                return
            self._record_metrics()

    def _metrics_event(self) -> Any:
        ev = self._event_cls(kind=KIND_METRICS, origin=self.cfg.origin, start_unix_nano=time.time_ns())
        assert self.cfg.metrics is not None
        self.cfg.metrics.snapshot().fill(ev.metrics)
        return ev

    def _record_metrics(self) -> bool:
        """Queue one KIND_METRICS event, outside the overload rule: a free
        slot or none — a full queue skips it (the next tick's snapshot carries
        the same totals, and more)."""
        if self._closed or not self._queues:
            return False
        q = self._queues[0]
        if q.depth >= q.capacity:
            return False
        q.depth += 1
        self._enqueue_built(q, self._metrics_event())
        return True

    def _enqueue_built(self, q: _Queue, ev: Any) -> None:
        """Queue an event built already whose slot is held."""
        q.items.append(_Built(ev))  # type: ignore[arg-type]
        q.wake.set()
        self._stats.enqueued += 1
        self._in.add("enqueued", 1)

    async def _record_last_metrics(self, timeout: float) -> None:
        """The last snapshot, at close: it waits for room (the writers are
        still draining) until ``timeout``."""
        if self.cfg.metrics_interval <= 0 or not self._queues:
            return
        self._start_writers()
        if self._metrics_task is not None:
            self._metrics_task.cancel()
            await asyncio.gather(self._metrics_task, return_exceptions=True)
            self._metrics_task = None
        q = self._queues[0]
        deadline = time.monotonic() + max(timeout, 0.0)
        while q.depth >= q.capacity:
            left = deadline - time.monotonic()
            if left <= 0:
                return
            try:
                await asyncio.wait_for(q.changed().wait(), left)
            except TimeoutError:
                return
        q.depth += 1
        self._enqueue_built(q, self._metrics_event())

    # --- outbound calls (outbound.go) ---------------------------------------------

    def _record_outbound(self, ev: Any) -> None:
        """Queue a KIND_CLIENT event under the drop rule whatever the overload
        mode: an outbound call is never slowed by telemetry."""
        if self._closed or not self._queues:
            self._drop(1)
            return
        try:
            self._start_writers()
        except RuntimeError:  # no running loop: the writers start with the first call
            pass
        q = self._queues[type_id(ev.outbound.peer) % len(self._queues)]
        if not q.admit_drop():
            self._drop(1)
            return
        self._enqueue_built(q, ev)

    async def start(self, path: str, ctx: Context, *, stream: bool = False) -> tuple[_Pending, Context] | None:
        """Begin recording one call: its pending entry and the handler's ctx
        (the trace and chain on it, ``traceparent`` and ``w17-origins``
        outgoing). None when the recorder is
        closed. Under slow, waits for room first and raises RESOURCE_EXHAUSTED
        (or the ctx's status) without the handler running."""
        if self._closed:
            return None
        self._start_writers()
        tid = self._ids.get(path)
        if tid is None:
            tid = self._ids[path] = type_id(path)
        q = self._queues[tid % len(self._queues)]
        md = ctx.incoming
        p = _Pending(tid, KIND_STREAM if stream else KIND_UNARY, md, new_trace(md.first(TRACEPARENT_KEY)),
                     self.cfg.origin, q)
        p.chain = _incoming_chain(md)
        if self.slow:
            deadline = time.monotonic() + self.cfg.slow_wait
            try:
                await q.admit_slow(ctx, deadline)
            except _Full:
                self._drop(1)
                raise GRPCError(Status.RESOURCE_EXHAUSTED, "the server is overloaded: try again later") from None
            except GRPCError:
                self._drop(1)
                raise
            p._slot = True
        return p, _with_chain(_with_trace(ctx, p.trace), _under(p.chain, p.origin))

    def finish(self, p: _Pending, code: int, message: str) -> None:
        """The call ended with ``code``/``message`` (what the caller receives):
        queue it — the request path's one step."""
        p.dur_ns = time.perf_counter_ns() - p._t0
        p.code = code
        p.message = message
        if code != 0:
            p.resp = None
        q = p._queue
        if self._closed:
            # Close ran while the handler did: the writers may be gone.
            if p._slot:
                q.release()
            self._drop(1)
            return
        if not p._slot and not q.admit_drop():
            self._drop(1)
            return
        q.items.append(p)
        q.wake.set()
        self._stats.enqueued += 1
        self._in.add("enqueued", 1)

    def _drop(self, n: int) -> None:
        self._stats.dropped += n
        self._since_batch += n
        self._in.add("dropped", n)

    def _lost(self, n: int) -> None:
        self._stats.dropped += n
        self._in.add("dropped", n)

    # --- the writer --------------------------------------------------------------

    async def _write(self, q: _Queue) -> None:
        batch: list[Any] = []
        try:
            await self._write_loop(q, batch)
        except asyncio.CancelledError:
            # Close gave up: the batch being built was never handed to a
            # flush (which counts its own).
            self._lost(len(batch))
            raise

    async def _write_loop(self, q: _Queue, batch: list[Any]) -> None:
        size = 0
        first_at = 0.0
        built = 0
        loop = asyncio.get_running_loop()

        async def flush() -> None:
            nonlocal size
            events = batch[:]
            batch.clear()
            size = 0
            await self._flush(events)

        while True:
            if not q.items:
                if q.closed:
                    if batch:
                        await flush()
                    return
                q.wake.clear()
                if not batch:
                    await q.wake.wait()
                    continue
                try:
                    await asyncio.wait_for(q.wake.wait(), max(first_at + self.cfg.batch_wait - loop.time(), 0.0))
                except TimeoutError:
                    await flush()
                continue
            p = q.items.popleft()
            q.release()
            ev = p.ev if type(p) is _Built else self._event(p)
            if not batch:
                first_at = loop.time()
            batch.append(ev)
            n = ev.ByteSize()
            size += 1 + _varint_len(n) + n
            if size >= self.cfg.batch_bytes or loop.time() >= first_at + self.cfg.batch_wait:
                await flush()
            built += 1
            if built % 64 == 0:
                await asyncio.sleep(0)  # let the calls run between events

    def _event(self, p: _Pending) -> Any:
        """A call's SystemEvent: here, off the request path, each message
        encoded once through its redaction plan (nothing for a type without
        one) and the metadata filtered as an envelope's."""
        from . import events

        t = p.trace
        ev = self._event_cls(
            type_id=p.type_id,
            kind=p.kind,
            start_unix_nano=p.start_ns,
            duration_nanos=p.dur_ns,
            code=p.code,
            error=p.message if p.code else "",
            trace_id=t.trace_id,
            span_id=t.span_id,
            messages_in=p.n_in,
            messages_out=p.n_out,
            origin=p.origin,
            chain=p.chain,
        )
        if not t.is_root:
            ev.parent_span_id = t.parent_span_id
        if p.req is not None:
            ev.request = redact.DEFAULT.encode(p.req)
        if p.resp is not None:
            ev.response = redact.DEFAULT.encode(p.resp)
        if len(p.md) > 0:
            md = events.metadata_from_context(Context(incoming=p.md))
            if md:
                ev.metadata.update(md)
        return ev

    async def _flush(self, events: list[Any]) -> None:
        """Write one batch, retrying with backoff while the sink fails; the drops
        since the previous batch ride on it. Abandoned (and counted dropped)
        once close gave up."""
        if self._abort:
            self._lost(len(events))
            return
        batch = self._batch_cls(service=self.cfg.service, instance=self.cfg.instance, dropped=self._take_dropped(),
                                environment=self.cfg.environment, service_version=self.cfg.service_version)
        batch.events.extend(events)
        backoff = self.cfg.retry_min
        failures = 0
        while True:
            try:
                assert self.sink is not None
                await asyncio.wait_for(self.sink.write(batch), WRITE_TIMEOUT)
            except asyncio.CancelledError:
                self._lost(len(events))
                raise
            except Exception as e:  # noqa: BLE001 — retried
                self._stats.write_failures += 1
                self._in.add("write_failures", 1)
                if failures == 0:
                    log.warning("sysevents: %s: writing a batch of %d events failed, retrying with backoff: %s",
                                self.cfg.service, len(events), e)
                failures += 1
                if self._abort:
                    self._lost(len(events))
                    return
                try:
                    await asyncio.sleep(backoff)
                except asyncio.CancelledError:
                    self._lost(len(events))
                    raise
                backoff = min(2 * backoff, self.cfg.retry_max)
                continue
            if failures:
                log.info("sysevents: %s: the sink took the batch after %d failed writes", self.cfg.service, failures)
            self._stats.batches += 1
            self._stats.written += len(events)
            self._in.add("batches", 1)
            return

    def _take_dropped(self) -> int:
        n, self._since_batch = self._since_batch, 0
        if n > _U32:
            self._since_batch = n - _U32
            return _U32
        return n

    # --- close --------------------------------------------------------------------

    async def close(self, timeout: float) -> bool:
        """Stop taking events (calls then only call through), write everything
        queued, and return True once it is written — or False at ``timeout``,
        when what is still queued is dropped. May be called more than once."""
        first = not self._closed
        if first:
            # The last metrics snapshot goes in before the queue closes.
            t0 = time.monotonic()
            await self._record_last_metrics(timeout)
            timeout -= time.monotonic() - t0
        self._closed = True
        if first or self._queues:
            for q in self._queues:
                q.closed = True
                q.wake.set()
        writers = [w for w in self._writers if not w.done()]
        if not writers:
            self._count_left()
            return True
        done, pending = await asyncio.wait(writers, timeout=max(timeout, 0.0))
        if not pending:
            return True
        self._abort = True
        for w in pending:
            w.cancel()
        await asyncio.gather(*pending, return_exceptions=True)
        self._count_left()
        return False

    def _count_left(self) -> None:
        for q in self._queues:
            n = len(q.items)
            if n:
                q.items.clear()
                self._lost(n)


def _varint_len(n: int) -> int:
    return max(1, math.ceil(n.bit_length() / 7))


# --- outbound calls (outbound.go) ---------------------------------------------------

_process: Recorder | None = None


def process() -> Recorder | None:
    """The process's recorder: the one ``open_stream`` opened, so a client
    records an outbound call through it without plumbing; None when none is
    open (recording then does nothing)."""
    return _process


def set_process(rec: Recorder | None) -> Callable[[], None]:
    """Make ``rec`` the process's recorder; returns the restore (tests, and a
    tier that builds its Recorder itself)."""
    global _process
    prev, _process = _process, rec

    def restore() -> None:
        global _process
        _process = prev

    return restore


_OUTBOUND_KEY = object()


def _attr_str(v: Any) -> str:
    if isinstance(v, bool):
        return "true" if v else "false"
    if isinstance(v, float):
        return repr(v)
    return str(v)


class Outbound:
    """One outbound call in progress: ``start_outbound`` begins it, ``end``
    records it as one KIND_CLIENT event."""

    def __init__(self, rec: Recorder, peer: str, trace: Trace, name: str, method: str, url_template: str,
                 server_address: str, attrs: Mapping[str, Any] | None, chain: tuple[str, ...] = ()) -> None:
        self._rec = rec
        self.trace = trace
        #: What the call is made under (``chain_from_context``).
        self.chain = chain
        self.peer = peer
        self.name = name
        self.method = method
        self.url_template = url_template
        self.server_address = server_address
        self.attempts = 0
        self.http_status = 0
        self.attributes: dict[str, str] = {k: _attr_str(v) for k, v in (attrs or {}).items()}
        self.notes: list[tuple[str, int, dict[str, str]]] = []
        self._start_ns = time.time_ns()
        self._t0 = time.perf_counter_ns()
        self._ended = False

    def set_attempts(self, n: int) -> None:
        """How many attempts the call has taken so far."""
        self.attempts = max(int(n), 0)

    def set_http_status(self, code: int) -> None:
        """The HTTP status the last attempt was answered."""
        self.http_status = max(int(code), 0)

    def set_attrs(self, attrs: Mapping[str, Any]) -> None:
        """Further attributes of the call."""
        for k, v in attrs.items():
            self.attributes[k] = _attr_str(v)

    def note(self, name: str, attrs: Mapping[str, Any] | None = None) -> None:
        """Something that happened during the call (a retry, a renewed token)."""
        self.notes.append((name, time.time_ns(), {k: _attr_str(v) for k, v in (attrs or {}).items()}))

    def end(self, err: BaseException | None = None) -> None:
        """End the call with its outcome (None on success) and record it. Only
        the first end counts."""
        if self._ended:
            return
        self._ended = True
        rec = self._rec
        t = self.trace
        ev = rec._event_cls(
            kind=KIND_CLIENT,
            start_unix_nano=self._start_ns,
            duration_nanos=max(time.perf_counter_ns() - self._t0, 1),
            trace_id=t.trace_id,
            span_id=t.span_id,
            origin=rec.cfg.origin,
            chain=self.chain,
        )
        if not t.is_root:
            ev.parent_span_id = t.parent_span_id
        o = ev.outbound
        o.peer, o.name, o.method, o.url_template = self.peer, self.name, self.method, self.url_template
        o.server_address, o.attempts, o.http_status = self.server_address, self.attempts, self.http_status
        o.attributes.update(self.attributes)
        for name, at, attrs in self.notes:
            n = o.notes.add(name=name, time_unix_nano=at)
            n.attrs.update(attrs)
        if err is not None:
            if isinstance(err, GRPCError):
                ev.code, ev.error = err.status.value, err.message or ""
            else:
                ev.code, ev.error = Status.UNKNOWN.value, str(err)
        rec._record_outbound(ev)


def start_outbound(ctx: Context, peer: str, *, name: str = "", method: str = "", url_template: str = "",
                   server_address: str = "", attrs: Mapping[str, Any] | None = None) -> tuple[Context, Outbound | None]:
    """Begin an outbound call to ``peer`` (the client, or peer service, called):
    a CLIENT span, child of the call being served (``trace_from_context``) — a
    new root without one. The returned ctx carries it: its trace and
    ``traceparent`` on the outgoing metadata name the outbound call, so the
    callee continues it. ``Outbound.end`` records it into the process's
    recorder as one KIND_CLIENT event, its chain the ctx's
    (``chain_from_context``). Without an open recorder it returns
    ``ctx`` unchanged and None."""
    rec = _process
    if rec is None or rec._closed:
        return ctx, None
    parent = trace_from_context(ctx)
    if parent is not None:
        t = Trace(trace_id=parent.trace_id, span_id=_random_id(8), parent_span_id=parent.span_id, flags=parent.flags)
    else:
        t = new_trace(None)
    ob = Outbound(rec, peer, t, name or " ".join(x for x in (peer, method, url_template) if x), method,
                  url_template, server_address, attrs, chain_from_context(ctx))
    return _with_trace(ctx, t).with_value(_OUTBOUND_KEY, ob), ob


def outbound_from_context(ctx: Context) -> Outbound | None:
    """The outbound call ``ctx`` is in (``start_outbound``'s ctx); None outside one."""
    return ctx.value(_OUTBOUND_KEY)


# --- opening (stream.go) -------------------------------------------------------------


@dataclass
class _Shared:
    rec: Recorder
    publisher: Any
    refs: int = 1
    closed: bool = False


_shared: dict[str, _Shared] = {}


@dataclass
class Opened:
    """What ``open_stream`` returns: the recorder (None: records nothing) and
    the close the drain awaits."""

    recorder: Recorder | None
    close: Callable[[float], Awaitable[None]] = field(default=lambda _t: _noop())


async def _noop() -> None:
    return None


async def open_stream(service: str, *, nats_dsn: str = "", redis_dsn: str = "", domain: str = "",
                      env: Mapping[str, str] | None = None,
                      connect: Callable[[str, str, str], Awaitable[Any]] | None = None) -> Opened:
    """The tier's recorder: its Config from the environment, its sink the
    broker's ``w17-system`` stream (NATS — or the Service Bus a connection
    string in its place names — else Redis Streams). Off (``W17_SYSEVENTS=off``)
    or without a broker DSN it records nothing, said once in the log. A second
    open of the same broker and domain in the process shares the first one's
    recorder: one queue per process; the last close drains it."""
    cfg, on = config_from_env(service, env)
    if not on:
        log.info("system events: %s=off — %s records no calls", ENV_ENABLED, service)
        return Opened(None)
    key = f"{nats_dsn}\x00{redis_dsn}\x00{domain}"
    s = _shared.get(key)
    if s is not None:
        s.refs += 1
        return Opened(s.rec, _release(key, s))
    if not nats_dsn and not redis_dsn:
        log.info("system events: no broker DSN is set — %s records no calls", service)
        return Opened(None)
    publisher = await (connect or _connect)(nats_dsn, redis_dsn, domain)
    s = _Shared(Recorder(replace(cfg, origin=ORIGIN_BUSINESS), StreamSink(publisher)), publisher)
    _shared[key] = s
    if _process is None:
        set_process(s.rec)
    return Opened(s.rec, _release(key, s))


def _release(key: str, s: _Shared) -> Callable[[float], Awaitable[None]]:
    released = False

    async def close(timeout: float) -> None:
        nonlocal released
        if released:
            return
        released = True
        s.refs -= 1
        if s.refs > 0:
            return
        _shared.pop(key, None)
        if _process is s.rec:
            set_process(None)
        t0 = time.monotonic()
        if not await s.rec.close(timeout):
            log.warning("sysevents: %s: the drain ended before every queued event was written (%d dropped)",
                        s.rec.cfg.service, s.rec.stats().dropped)
        try:
            await asyncio.wait_for(s.publisher.close(), max(timeout - (time.monotonic() - t0), 0.001))
        except Exception as e:  # noqa: BLE001
            log.warning("sysevents: closing the broker connection: %s", e)

    return close


async def _connect(nats_dsn: str, redis_dsn: str, domain: str) -> Any:
    from . import events

    if nats_dsn:
        if events._is_service_bus_dsn(nats_dsn):
            return await events._ServiceBusPublisher.connect(nats_dsn, domain=domain, max_age=STREAM_MAX_AGE)
        return await events._NatsPublisher.connect(nats_dsn, domain=domain, max_age=STREAM_MAX_AGE)
    return await events._RedisPublisher.connect(redis_dsn, domain=domain, max_age=STREAM_MAX_AGE)
