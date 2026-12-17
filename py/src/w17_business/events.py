"""Events: the envelope, its context data, and the brokers — byte-compatible
with sdk/go/lib/eventbus and the generated Go emit helpers.

The envelope is the domain's events-lock message (``<pkg>.Event``): the event in
its ``payload`` oneof, ``metadata`` (50001) with the originating request's
metadata, ``labels`` (50002) with its broadcast labels. A Go subscriber decodes
what this module publishes exactly as it decodes a Go emit.

Brokers, as the Go adapters address them:

- NATS JetStream: stream ``<channel>`` over subjects ``<channel>.>`` (limits
  retention, discard old, max age 7 days, no count limit — created or updated
  on first use, as Go's ``ensureStream``), subject ``<channel>.<topic>``,
  payload the marshalled envelope, header ``W17-Domain: <domain>``;
- Redis Streams: ``XADD <channel> MINID ~ <now-7d>-0 * topic <topic> payload
  <envelope bytes> domain <domain>``;
- Azure Service Bus (a deploy target without NATS puts its connection string,
  ``Endpoint=sb://…``, in the NATS DSN's place — eventbus.ServiceBusBus):
  topic ``<channel>`` (duplicate detection on, a 10 minute window, messages
  kept 7 days — created on first use, except against the emulator), one
  message per event: body the marshalled envelope, subject ``<topic>``,
  application properties ``w17-topic: <topic>`` and ``W17-Domain: <domain>``.

A delayed emit (the manifest's ``delivery``) is held by the broker until its
due time, as Go's ``DispatchAt`` holds it (eventbus/delayed.go):

- NATS: a scheduled message in the channel's schedule stream
  ``_w17sched_<channel>`` (subjects ``_w17sched.<channel>.>``, work-queue
  retention, discard old, ``allow_msg_schedules``, ``allow_rollup_hdrs``),
  published to ``_w17sched.<channel>.at.<id>`` with ``Nats-Schedule: @at
  <due, whole seconds rounded up>`` and ``Nats-Schedule-Target:
  _w17sched.<channel>.fire.<topic>``;
- Redis: ``ZADD _w17:delayed:{<channel>} <due unix ms> "w17d1\n<id>\n<topic>\n
  <domain>\n<envelope bytes>"``;
- Service Bus: the same message, scheduled for the due time (the broker
  holds it; no forwarder).

This module only writes them. When one fires, a Go subscriber of the channel
forwards it to the channel's stream — a channel nobody subscribes to has
nobody to deliver to anyway.

The domain stamp is the manifest's domain (eventbus ``Domain`` option): two
domains that declare one channel name share its stream on one broker, and a
Go subscriber with a Domain settles a message stamped with another domain
unread. A publisher without a domain writes no stamp.

Emits are fire-and-forget: a failure is logged and reported, never raised into
the RPC, and bounded by the publish timeout (2s).
"""

from __future__ import annotations

import asyncio
import json
import logging
import secrets
import time
import unicodedata
from collections.abc import Callable
from typing import Any, Protocol

from google.protobuf.descriptor import FieldDescriptor
from google.protobuf.message import Message

from . import principal
from .context import Context, Metadata
from .descriptors import Pool
from .manifest import Delivery, Emit, Invalidate
from .observability import report_error

__all__ = [
    "Dispatcher",
    "metadata_from_context",
    "labels_from_context",
    "reserved_metadata_key",
    "is_credential_key",
    "validate_channel",
    "validate_topic",
    "EnvelopeBuilder",
    "Router",
    "invalidate_events",
    "fire",
    "dispatch_at",
    "due_ns",
    "check_delivery",
    "DelayUnsupportedError",
    "DEFAULT_STREAM_MAX_AGE",
    "DEFAULT_PUBLISH_TIMEOUT",
    "LABEL_KEY_PREFIX",
]

log = logging.getLogger("w17_business.events")

LABEL_KEY_PREFIX = principal.LABEL_KEY_PREFIX
DEFAULT_STREAM_MAX_AGE = 7 * 24 * 3600.0  # eventbus.DefaultStreamMaxAge
DEFAULT_PUBLISH_TIMEOUT = 2.0  # eventbus.DefaultPublishTimeout
MAX_CHANNEL_LEN = 200

# --- names (eventbus/names.go) ---------------------------------------------


class InvalidChannelError(ValueError):
    pass


class InvalidTopicError(ValueError):
    pass


def _name_char(c: str) -> bool:
    return ("a" <= c <= "z") or ("A" <= c <= "Z") or ("0" <= c <= "9") or c in "_-"


def validate_channel(name: str) -> None:
    if not name:
        raise InvalidChannelError("eventbus: invalid channel name: empty")
    if len(name.encode()) > MAX_CHANNEL_LEN:
        raise InvalidChannelError(f"eventbus: invalid channel name: {name!r} is longer than {MAX_CHANNEL_LEN} characters")
    for c in name:
        if not _name_char(c):
            raise InvalidChannelError(
                f"eventbus: invalid channel name: {name!r} contains {c!r} (allowed: letters, digits, '_' and '-')")
    low = name.lower()
    if low == "w17" or low.startswith("w17_"):
        raise InvalidChannelError(f"eventbus: invalid channel name: {name!r} is reserved for the platform")


def validate_topic(topic: str) -> None:
    if not topic:
        raise InvalidTopicError("eventbus: invalid topic: empty")
    for tok in topic.split("."):
        if not tok:
            raise InvalidTopicError(f"eventbus: invalid topic: {topic!r} has an empty segment")
        for c in tok:
            if c in "*>" or c.isspace() or unicodedata.category(c) == "Cc":
                raise InvalidTopicError(f"eventbus: invalid topic: {topic!r} contains {c!r}")


# --- context data (eventbus/eventctx.go) -------------------------------------

# w17-origins: the system events' chain (sysevents.ORIGINS_KEY), runtime
# plumbing, never an event's metadata.
_RESERVED = frozenset({"w17-tx-id", "w17-conn-id", "w17-origins"})
_CREDENTIAL_HEADERS = frozenset(
    # dpop: a DPoP proof (RFC 9449), sent next to ``authorization: DPoP
    # <token>`` — a signed JWS bound to this request.
    {"authorization", "proxy-authorization", "cookie", "set-cookie", "x-w17-credential", "dpop"}
)
_CREDENTIAL_SEGMENTS = frozenset(
    {
        "auth", "authorization", "apikey", "bearer", "cookie", "credential", "credentials",
        "jwt", "key", "otp", "pass", "passwd", "password", "pwd", "secret", "session",
        "signature", "token",
    }
)
_GRPC_GATEWAY_PREFIX = "grpcgateway-"


def is_credential_key(k: str) -> bool:
    """Whether a metadata key carries a request credential (eventbus.isCredentialKey)."""
    k = k.strip().lower().removeprefix(_GRPC_GATEWAY_PREFIX)
    if k in _CREDENTIAL_HEADERS:
        return True
    if principal.is_gateway_owned_key(k):
        return False
    segs = [s for s in _split_any(k, "-_.") if s]
    for i, seg in enumerate(segs):
        if seg in _CREDENTIAL_SEGMENTS:
            return True
        if seg == "api" and i + 1 < len(segs) and segs[i + 1] == "key":
            return True
    return False


def _split_any(s: str, seps: str) -> list[str]:
    out, cur = [], []
    for c in s:
        if c in seps:
            out.append("".join(cur))
            cur = []
        else:
            cur.append(c)
    out.append("".join(cur))
    return out


def transport_key(k: str) -> bool:
    """callmeta.TransportKey: a key of the hop's transport, not of the call
    (an HTTP/2 pseudo-header, ``content-type``, ``user-agent``, ``te``,
    ``host``, ``grpc-*``). Each gRPC library hands a server a different
    set of them, so an envelope that kept them differed by language and
    topology."""
    k = k.strip().lower()
    return k.startswith(":") or k.startswith("grpc-") or k in ("content-type", "user-agent", "te", "host")


def reserved_metadata_key(k: str) -> bool:
    """Stripped from an envelope: the transaction keys, the system events'
    chain (``w17-origins``), the transport's own keys and credentials."""
    return k.lower() in _RESERVED or transport_key(k) or is_credential_key(k)


def metadata_entry(k: str, vs: list[str]) -> str | None:
    """eventbus.MetadataEntry: the value key k carries in an envelope, None
    when it carries none — a reserved key, an empty scope or label (no scope
    at all), a blank host or audience; a gateway-owned key keeps its first
    value (the host and the audience trimmed, as their readers read them),
    any other its last non-blank one."""
    if not vs or reserved_metadata_key(k):
        return None
    if k in (principal.HOST_KEY, principal.AUDIENCE_KEY):
        return vs[0].strip() or None
    if principal.is_gateway_owned_key(k):
        if vs[0] == "" and (k.startswith(principal.SCOPE_KEY_PREFIX) or k.startswith(LABEL_KEY_PREFIX)):
            return None
        return vs[0]
    return _last_non_empty(vs)


def _context_md(ctx: Context) -> Metadata | None:
    # Incoming first, outgoing second, never a merge (eventbus.contextMD).
    if len(ctx.incoming) > 0:
        return ctx.incoming
    if len(ctx.outgoing) > 0:
        return ctx.outgoing
    return None


def metadata_from_context(ctx: Context) -> dict[str, str] | None:
    """eventbus.MetadataFromContext: the request's metadata flattened for
    ``Event.metadata`` — gateway-owned keys keep their FIRST value, every other
    key its LAST non-empty one; transaction keys and credentials are dropped."""
    md = _context_md(ctx)
    if md is None:
        return None
    flat: dict[str, str] = {}
    for k, vs in md.items():
        v = metadata_entry(k, vs)
        if v is not None:
            flat[k] = v
    return flat


def _last_non_empty(vs: list[str]) -> str:
    """The last value that is not blank, else the last value."""
    for v in reversed(vs):
        if v.strip():
            return v
    return vs[-1]


def labels_from_context(ctx: Context) -> dict[str, str] | None:
    """eventbus.LabelsFromContext: ``w17-label-*`` with the prefix stripped,
    first value; None when the event is unlabelled."""
    md = _context_md(ctx)
    if md is None:
        return None
    labels: dict[str, str] | None = None
    for k, vs in md.items():
        if not vs or len(k) <= len(LABEL_KEY_PREFIX) or not k.startswith(LABEL_KEY_PREFIX):
            continue
        if labels is None:
            labels = {}
        labels[k[len(LABEL_KEY_PREFIX):]] = vs[0]
    return labels


# --- the envelope ----------------------------------------------------------


class EnvelopeBuilder:
    """Builds one emit's envelope from (request, response), as the generated Go
    ``emit<Svc><Method>`` helper does.

    A payload binding reads a field path through the request or the response
    (Go's chained getters: an unset message on the way reads as its zero
    value) or takes a literal string. A proto3 ``optional`` target gets
    presence even for a zero value, as Go's ``proto.String(x)`` wrap gives it;
    a message target is copied only when the source message is set (Go assigns
    the pointer, nil included)."""

    def __init__(self, pool: Pool, emit: Emit) -> None:
        self.emit = emit
        self.envelope_cls = pool.message(emit.envelope)
        self.event_cls = pool.message(emit.event)
        env_d = self.envelope_cls.DESCRIPTOR
        if emit.envelope_field not in env_d.fields_by_name:
            raise ValueError(f"emit {emit.method}: envelope {emit.envelope} has no payload case {emit.envelope_field!r}")
        for name in ("metadata", "labels"):
            if name not in env_d.fields_by_name:
                raise ValueError(f"emit {emit.method}: envelope {emit.envelope} has no {name} map")
        ev_d = self.event_cls.DESCRIPTOR
        for b in emit.fields:
            if b.field not in ev_d.fields_by_name:
                raise ValueError(f"emit {emit.method}: event {emit.event} has no field {b.field!r}")

    def build(self, ctx: Context, req: Message, resp: Message) -> Message:
        ev = self.event_cls()
        for b in self.emit.fields:
            target = ev.DESCRIPTOR.fields_by_name[b.field]
            if b.source == "literal":
                _assign(ev, target, b.value, present=True)
                continue
            src = req if b.source == "request" else resp
            value, present = _walk(src, b.path)
            _assign(ev, target, value, present=present)
        env = self.envelope_cls()
        md = metadata_from_context(ctx)
        if md:
            env.metadata.update(md)
        labels = labels_from_context(ctx)
        if labels:
            env.labels.update(labels)
        getattr(env, self.emit.envelope_field).CopyFrom(ev)
        return env


def _walk(msg: Message, path: tuple[str, ...]) -> tuple[Any, bool]:
    cur: Any = msg
    present = True
    for i, seg in enumerate(path):
        fd = cur.DESCRIPTOR.fields_by_name.get(seg)
        if fd is None:
            raise ValueError(f"payload path {'.'.join(path)}: {cur.DESCRIPTOR.full_name} has no field {seg!r}")
        is_msg = fd.type == FieldDescriptor.TYPE_MESSAGE and not _is_repeated(fd)
        if is_msg and not cur.HasField(seg):
            present = False
        cur = getattr(cur, seg)
    return cur, present


_DURATION = "google.protobuf.Duration"
_TIMESTAMP = "google.protobuf.Timestamp"


def due_ns(delivery: Delivery | None, req: Message, resp: Message, now_ns: int | None = None) -> int | None:
    """When an emit with ``delivery`` is due, in unix nanoseconds; None to
    deliver at once (no delivery, an unset field). A time not after now is
    returned as it is: ``dispatch_at`` publishes it at once.

    The field is read as the payload bindings read theirs (``_walk``): an
    unset message on the way, or the Duration / Timestamp itself unset, is
    "no time"."""
    if delivery is None:
        return None
    now = time.time_ns() if now_ns is None else now_ns
    if not delivery.source:
        return now + delivery.delay_ms * 1_000_000
    src = req if delivery.source == "request" else resp
    value, present = _walk(src, delivery.path)
    want = _DURATION if delivery.kind == "delay" else _TIMESTAMP
    got = getattr(getattr(value, "DESCRIPTOR", None), "full_name", type(value).__name__)
    if got != want:
        raise ValueError(f"delivery path {'.'.join(delivery.path)}: a {got}, want a {want}")
    if not present:
        return None
    ns = value.seconds * 1_000_000_000 + value.nanos
    if delivery.kind == "delay":
        return now + ns
    return ns + delivery.offset_ms * 1_000_000


def check_delivery(pool: Pool, emit: Emit, input_type: str, output_type: str) -> None:
    """Refuse a delivery whose path does not name a Duration (``delay``) or
    Timestamp (``at``) field of the method's request or response — at boot,
    not on the first emit."""
    d = emit.delivery
    if d is None or not d.source:
        return
    typ = input_type if d.source == "request" else output_type
    if not typ:
        return
    desc = pool.message_descriptor(typ)
    fd = None
    for seg in d.path:
        if desc is None:
            raise ValueError(f"delivery path {'.'.join(d.path)}: {fd.full_name} is not a message")
        fd = desc.fields_by_name.get(seg)
        if fd is None:
            raise ValueError(f"delivery path {'.'.join(d.path)}: {desc.full_name} has no field {seg!r}")
        desc = None if _is_repeated(fd) else fd.message_type
    want = _DURATION if d.kind == "delay" else _TIMESTAMP
    if desc is None or desc.full_name != want:
        raise ValueError(f"delivery path {'.'.join(d.path)}: {fd.full_name} is not a {want}")


def _is_repeated(fd: FieldDescriptor) -> bool:
    # protobuf 6+ has is_repeated; older releases only label.
    rep = getattr(fd, "is_repeated", None)
    if rep is not None:
        return bool(rep)
    return fd.label == FieldDescriptor.LABEL_REPEATED


def _assign(ev: Message, fd: FieldDescriptor, value: Any, *, present: bool) -> None:
    if fd.message_type is not None and fd.message_type.GetOptions().map_entry:
        getattr(ev, fd.name).update(value)
        return
    if _is_repeated(fd):
        getattr(ev, fd.name).extend(value)
        return
    if fd.type == FieldDescriptor.TYPE_MESSAGE:
        if present:
            getattr(ev, fd.name).CopyFrom(value)
        return
    setattr(ev, fd.name, value)


# --- brokers ---------------------------------------------------------------


class Dispatcher(Protocol):
    async def dispatch(self, ctx: Context, channel: str, topic: str, envelope: Message) -> None: ...

    async def close(self) -> None: ...


class DelayUnsupportedError(RuntimeError):
    """eventbus.ErrDelayUnsupported: the dispatcher cannot hold an event."""

    def __init__(self) -> None:
        super().__init__("eventbus: this dispatcher cannot hold an event until a time (no dispatch_at)")


async def dispatch_at(d: Any, ctx: Context, channel: str, topic: str, envelope: Message, at_ns: int) -> None:
    """eventbus.DispatchAt: hand envelope to d for delivery at at_ns (unix
    nanoseconds). A time not after now dispatches at once; a dispatcher
    without ``dispatch_at`` raises DelayUnsupportedError rather than
    delivering the event early."""
    if at_ns <= time.time_ns():
        await d.dispatch(ctx, channel, topic, envelope)
        return
    fn = getattr(d, "dispatch_at", None)
    if fn is None:
        raise DelayUnsupportedError()
    await fn(ctx, channel, topic, envelope, at_ns)


def _delayed_id() -> str:
    # One delayed event's name: the dedup key of its forward (Go's
    # delayedID), so a forward repeated after a crash is written once.
    return secrets.token_hex(16)


class _MemoryPublisher:
    """Records dispatches in memory (tests, and a tier with no broker). A
    delayed event is recorded in ``delayed`` with its due time (unix ns) and
    never delivered: nothing here would deliver it at its time."""

    def __init__(self) -> None:
        self.published: list[tuple[str, str, bytes]] = []
        self.delayed: list[tuple[str, str, bytes, int]] = []

    async def dispatch(self, ctx: Context, channel: str, topic: str, envelope: Message) -> None:
        validate_channel(channel)
        validate_topic(topic)
        self.published.append((channel, topic, envelope.SerializeToString()))

    async def dispatch_at(self, ctx: Context, channel: str, topic: str, envelope: Message, at_ns: int) -> None:
        if at_ns <= time.time_ns():
            await self.dispatch(ctx, channel, topic, envelope)
            return
        validate_channel(channel)
        validate_topic(topic)
        self.delayed.append((channel, topic, envelope.SerializeToString(), at_ns))

    async def close(self) -> None:
        pass


#: eventbus.DomainHeader: the NATS header carrying the emitting domain.
DOMAIN_HEADER = "W17-Domain"
#: The Redis stream entry field carrying it.
REDIS_FIELD_DOMAIN = "domain"
#: eventbus.DelayedIDHeader: a delayed event's id, from its schedule to its
#: forward (where it becomes the publish's dedup id).
DELAYED_ID_HEADER = "W17-Delayed-Id"
#: Heads every member of the Redis delayed set (eventbus.redisDelayedVersion).
REDIS_DELAYED_VERSION = b"w17d1"


def nats_sched_stream(channel: str) -> str:
    return "_w17sched_" + channel


def redis_delayed_key(channel: str) -> str:
    # The braces are a cluster hash tag: the set shares the slot of the
    # channel's stream, which the Go mover's one script touches together.
    return "_w17:delayed:{" + channel + "}"


def redis_delayed_member(id_: str, topic: str, domain: str, payload: bytes) -> bytes:
    """eventbus.redisDelayedMember: the exact bytes a Go subscriber parses."""
    return b"\n".join((REDIS_DELAYED_VERSION, id_.encode(), topic.encode(), domain.encode(), payload))


def _schedule_at(at_ns: int) -> str:
    """``@at <RFC 3339 UTC>`` for the ``Nats-Schedule`` header. The broker's
    schedule has whole seconds: a fraction rounds UP, so the event never
    arrives before its time."""
    secs = -(-at_ns // 1_000_000_000)
    return "@at " + time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(secs))


#: JetStream API error code for "stream not found".
_JS_ERR_STREAM_NOT_FOUND = 10059


class NoMessageSchedulesError(RuntimeError):
    """The NATS server has no message schedules (JetStream before
    nats-server 2.12): it accepts the schedule stream, ignoring the setting it
    does not know, and keeps a scheduled publish as a message that never
    fires — so a delayed emit there is refused (Go's ErrNoMessageSchedules)."""


class _NatsPublisher:
    """Publishes to NATS JetStream as eventbus.NatsBus.Dispatch does."""

    def __init__(self, nc, js, *, publish_timeout: float = DEFAULT_PUBLISH_TIMEOUT,
                 max_age: float = DEFAULT_STREAM_MAX_AGE, max_msgs: int = -1,
                 domain: str = "") -> None:
        self._nc, self._js = nc, js
        self._headers = {DOMAIN_HEADER: domain} if domain else None
        self._timeout = self.publish_timeout = publish_timeout
        self._max_age, self._max_msgs = max_age, max_msgs
        self._domain = domain
        self._streams: set[str] = set()
        self._sched_streams: set[str] = set()

    @classmethod
    async def connect(cls, dsn: str, *, connect_wait: float = 30.0, **kw: Any) -> _NatsPublisher:
        """Connect, retrying an unreachable broker for connect_wait seconds
        (eventbus.DefaultConnectWait: a broker started in the same deploy)."""
        import nats

        if not (dsn.startswith("nats://") or dsn.startswith("tls://")):
            raise ValueError("NATS DSN must use nats:// or tls:// scheme")
        deadline = time.monotonic() + connect_wait
        while True:
            try:
                nc = await nats.connect(
                    dsn, allow_reconnect=True, max_reconnect_attempts=-1, connect_timeout=2,
                )
                break
            except Exception as e:  # noqa: BLE001
                if time.monotonic() >= deadline:
                    raise ConnectionError(f"nats connect: {e}") from e
                await asyncio.sleep(0.5)
        return cls(nc, nc.jetstream(), **kw)

    async def _ensure_stream(self, channel: str) -> None:
        if channel in self._streams:
            return
        from nats.js.api import DiscardPolicy, RetentionPolicy, StreamConfig
        from nats.js.errors import NotFoundError

        cfg = StreamConfig(
            name=channel,
            subjects=[channel + ".>"],
            retention=RetentionPolicy.LIMITS,
            discard=DiscardPolicy.OLD,
            max_age=self._max_age if self._max_age > 0 else None,
            max_msgs=self._max_msgs,
        )
        # CreateOrUpdateStream: update first, create when it does not exist.
        try:
            await self._js.update_stream(cfg)
        except NotFoundError:
            await self._js.add_stream(cfg)
        self._streams.add(channel)

    async def dispatch(self, ctx: Context, channel: str, topic: str, envelope: Message) -> None:
        validate_channel(channel)
        validate_topic(topic)
        if self._nc.is_closed:
            raise ConnectionError("eventbus nats: connection is closed")
        from nats.js.errors import NoStreamResponseError, NotFoundError

        raw = envelope.SerializeToString()
        subject = f"{channel}.{topic}"

        async def go() -> None:
            await self._ensure_stream(channel)
            try:
                await self._js.publish(subject, raw, timeout=self._timeout, headers=self._headers)
            except (NoStreamResponseError, NotFoundError):
                # The broker lost the stream (recreated without persistence):
                # forget it, re-create it, publish once more.
                self._streams.discard(channel)
                await self._ensure_stream(channel)
                await self._js.publish(subject, raw, timeout=self._timeout, headers=self._headers)

        await asyncio.wait_for(go(), self._timeout)

    async def _ensure_sched_stream(self, channel: str) -> None:
        """The channel's schedule stream, as Go's ensureSchedStream creates it
        (every SDK language creates it with this config): work-queue
        retention — a fired event is gone once forwarded, the scheduled
        message is purged when it fires — so no age or count limit.

        Sent as a raw JetStream API request rather than through StreamConfig:
        nats-py releases this SDK accepts may not know
        ``allow_msg_schedules``, and one that drops it would create a stream
        whose schedules never fire."""
        name = nats_sched_stream(channel)
        if name in self._sched_streams:
            return
        cfg = json.dumps({
            "name": name,
            "subjects": [f"_w17sched.{channel}.>"],
            "retention": "workqueue",
            "discard": "old",
            "allow_msg_schedules": True,
            "allow_rollup_hdrs": True,
        }).encode()
        prefix = getattr(self._js, "_prefix", None) or "$JS.API"
        # CreateOrUpdateStream: update first, create when it does not exist.
        resp = await self._js_api(f"{prefix}.STREAM.UPDATE.{name}", cfg)
        err = resp.get("error")
        if err and err.get("err_code") == _JS_ERR_STREAM_NOT_FOUND:
            resp = await self._js_api(f"{prefix}.STREAM.CREATE.{name}", cfg)
            err = resp.get("error")
        if err:
            raise RuntimeError(f"ensure schedule stream {name!r}: {err.get('description') or err}")
        # Read the setting back: a server before 2.12 answers without it, and
        # would keep every scheduled publish as a message that never fires.
        if not (resp.get("config") or {}).get("allow_msg_schedules"):
            raise NoMessageSchedulesError(
                f"delayed events on {channel!r}: the NATS server has no message schedules "
                "(nats-server 2.12 or later is needed for delayed events)")
        self._sched_streams.add(name)

    async def _js_api(self, subject: str, body: bytes) -> dict:
        msg = await self._nc.request(subject, body, timeout=self._timeout)
        try:
            out = json.loads(msg.data or b"{}")
        except ValueError as e:
            raise RuntimeError(f"{subject}: not a JetStream API response: {e}") from e
        return out if isinstance(out, dict) else {}

    async def dispatch_at(self, ctx: Context, channel: str, topic: str, envelope: Message, at_ns: int) -> None:
        """Schedule envelope for at_ns in the channel's schedule stream (Go's
        NatsBus.DispatchAt). A time not after now dispatches at once."""
        if at_ns <= time.time_ns():
            await self.dispatch(ctx, channel, topic, envelope)
            return
        validate_channel(channel)
        validate_topic(topic)
        if self._nc.is_closed:
            raise ConnectionError("eventbus nats: connection is closed")
        from nats.js.errors import NoStreamResponseError, NotFoundError

        raw = envelope.SerializeToString()
        id_ = _delayed_id()
        subject = f"_w17sched.{channel}.at.{id_}"
        headers = {
            "Nats-Schedule": _schedule_at(at_ns),
            "Nats-Schedule-Target": f"_w17sched.{channel}.fire.{topic}",
            DELAYED_ID_HEADER: id_,
        }
        if self._domain:
            headers[DOMAIN_HEADER] = self._domain

        async def go() -> None:
            # Through JetStream: the PubAck says the broker holds it (an
            # error in it raises).
            await self._ensure_sched_stream(channel)
            try:
                await self._js.publish(subject, raw, timeout=self._timeout, headers=headers)
            except (NoStreamResponseError, NotFoundError):
                # Lost with a broker restarted without persistence, as in
                # dispatch: re-create it and publish once more.
                self._sched_streams.discard(nats_sched_stream(channel))
                await self._ensure_sched_stream(channel)
                await self._js.publish(subject, raw, timeout=self._timeout, headers=headers)

        await asyncio.wait_for(go(), self._timeout)

    async def close(self) -> None:
        if not self._nc.is_closed:
            await self._nc.drain()


class _RedisPublisher:
    """Appends to Redis Streams as eventbus.RedisBus.Dispatch does."""

    def __init__(self, client, *, publish_timeout: float = DEFAULT_PUBLISH_TIMEOUT,
                 max_age: float = DEFAULT_STREAM_MAX_AGE, max_msgs: int = 0,
                 clock: Callable[[], float] = time.time, domain: str = "") -> None:
        self._client = client
        self._domain = domain
        self._timeout = self.publish_timeout = publish_timeout
        self._max_age, self._max_msgs = max_age, max_msgs
        self._clock = clock

    @classmethod
    async def connect(cls, dsn: str, **kw: Any) -> _RedisPublisher:
        """``redis://`` / ``rediss://``; ``cluster=true`` selects a cluster client
        (lib/redis)."""
        from urllib.parse import parse_qs, urlencode, urlsplit, urlunsplit

        u = urlsplit(dsn)
        if u.scheme not in ("redis", "rediss"):
            raise ValueError(f"redis DSN: scheme {u.scheme!r}, want redis or rediss")
        q = parse_qs(u.query, keep_blank_values=True)
        cluster = False
        if "cluster" in q:
            vals = q.pop("cluster")
            if len(vals) != 1 or vals[0].lower() not in ("1", "t", "true", "0", "f", "false"):
                raise ValueError("redis DSN: cluster=<bool> given more than once or not a bool")
            cluster = vals[0].lower() in ("1", "t", "true")
            if cluster and u.path not in ("", "/", "/0"):
                raise ValueError("redis DSN: a cluster has database 0 only")
            dsn = urlunsplit((u.scheme, u.netloc, "" if cluster else u.path, urlencode(q, doseq=True), u.fragment))
        if cluster:
            from redis.asyncio.cluster import RedisCluster

            client = RedisCluster.from_url(dsn)
        else:
            import redis.asyncio as aredis

            client = aredis.from_url(dsn)
        await asyncio.wait_for(client.ping(), 5.0)
        return cls(client, **kw)

    async def dispatch(self, ctx: Context, channel: str, topic: str, envelope: Message) -> None:
        validate_channel(channel)
        validate_topic(topic)
        raw = envelope.SerializeToString()
        kw: dict[str, Any] = {}
        if self._max_age > 0:
            kw["minid"] = f"{int((self._clock() - self._max_age) * 1000)}-0"
            kw["approximate"] = True
        elif self._max_msgs > 0:
            kw["maxlen"] = self._max_msgs
            kw["approximate"] = True

        async def go() -> None:
            fields: dict[str, Any] = {"topic": topic, "payload": raw}
            if self._domain:
                fields[REDIS_FIELD_DOMAIN] = self._domain
            await self._client.xadd(channel, fields, **kw)
            if self._max_age > 0 and self._max_msgs > 0:
                try:
                    await self._client.xtrim(channel, maxlen=self._max_msgs, approximate=True)
                except Exception:  # noqa: BLE001 — best effort, the next append trims again
                    pass

        await asyncio.wait_for(go(), self._timeout)

    async def dispatch_at(self, ctx: Context, channel: str, topic: str, envelope: Message, at_ns: int) -> None:
        """Add envelope to the channel's delayed set, scored by its due time
        in unix ms, rounded up (Go's RedisBus.DispatchAt: a subscriber moves
        a member once its score is not after now, so rounding down could
        deliver it early). One key, so a cluster client sends it as it is. A
        time not after now dispatches at once."""
        if at_ns <= time.time_ns():
            await self.dispatch(ctx, channel, topic, envelope)
            return
        validate_channel(channel)
        validate_topic(topic)
        member = redis_delayed_member(_delayed_id(), topic, self._domain, envelope.SerializeToString())
        await asyncio.wait_for(
            self._client.zadd(redis_delayed_key(channel), {member: -(-at_ns // 1_000_000)}), self._timeout)

    async def close(self) -> None:
        await self._client.aclose()


def _is_service_bus_dsn(dsn: str) -> bool:
    """eventbus.IsServiceBusDSN: whether dsn is an Azure Service Bus
    connection string (``Endpoint=sb://…;SharedAccessKeyName=…;SharedAccessKey=…``)."""
    return dsn.strip().lower().startswith("endpoint=sb://")


def _sb_emulator(dsn: str) -> bool:
    return "usedevelopmentemulator=true" in dsn.lower()


def _sb_redact(s: str) -> str:
    """Keeps a connection string's key out of an error (eventbus.sbRedact)."""
    i = s.lower().find("sharedaccesskey=")
    if i < 0:
        return s
    end = len(s)
    for c in '; "':
        j = s.find(c, i)
        if j >= 0:
            end = min(end, j)
    return s[:i] + "SharedAccessKey=REDACTED" + s[end:]


#: eventbus.sbPropTopic: the application property carrying the topic (a
#: subscriber filters on it).
SB_PROP_TOPIC = "w17-topic"
#: eventbus.sbPropDomain: the one carrying the emitting domain.
SB_PROP_DOMAIN = DOMAIN_HEADER
#: The topic's duplicate detection window (Go's ensureTopic).
SB_DUPLICATE_WINDOW = 10 * 60.0


class _ServiceBusPublisher:
    """Publishes to Azure Service Bus as eventbus.ServiceBusBus.Dispatch does:
    the channel is a topic, an event one message (the envelope as the body,
    the topic as the subject and the ``w17-topic`` property, the domain as
    ``W17-Domain``). A delayed event is a scheduled message.

    ``client`` is an ``azure.servicebus.aio.ServiceBusClient`` (or anything
    with its ``get_topic_sender``); ``admin`` a synchronous
    ``ServiceBusAdministrationClient`` — None when the entities are not ours
    to create (the emulator). Its calls are few (one per channel per process)
    and run in a thread: the async one would pull in aiohttp."""

    def __init__(self, client, admin=None, *, publish_timeout: float = DEFAULT_PUBLISH_TIMEOUT,
                 max_age: float = DEFAULT_STREAM_MAX_AGE, domain: str = "") -> None:
        self._client, self._admin = client, admin
        self._timeout = self.publish_timeout = publish_timeout
        self._max_age = max_age
        self._domain = domain
        self._senders: dict[str, Any] = {}
        self._topics: set[str] = set()
        self._closed = False

    @classmethod
    async def connect(cls, dsn: str, **kw: Any) -> _ServiceBusPublisher:
        """Open the clients; neither connects before the first emit."""
        from azure.servicebus.aio import ServiceBusClient
        from azure.servicebus.management import ServiceBusAdministrationClient

        if not _is_service_bus_dsn(dsn):
            raise ValueError("DSN is not a Service Bus connection string (Endpoint=sb://…)")
        dsn = dsn.strip()
        try:
            client = ServiceBusClient.from_connection_string(dsn)
            admin = None if _sb_emulator(dsn) else ServiceBusAdministrationClient.from_connection_string(dsn)
        except Exception as e:  # noqa: BLE001
            raise ValueError(f"service bus: {_sb_redact(str(e))}") from None
        return cls(client, admin, **kw)

    def _message(self, topic: str, raw: bytes):
        from azure.servicebus import ServiceBusMessage

        props: dict[str | bytes, Any] = {SB_PROP_TOPIC: topic}
        if self._domain:
            props[SB_PROP_DOMAIN] = self._domain
        msg = ServiceBusMessage(raw, subject=topic, application_properties=props)
        # No message id, as Go sends none: the constructor gives every message
        # a random one (its scheduled-time setter does). A scheduled message
        # gets one again from schedule_messages — the schedule request needs
        # it, and Go's client sets one there too.
        msg.message_id = None
        return msg

    async def _ensure_topic(self, channel: str) -> None:
        """Create the channel's topic once per process (one that exists is
        kept as it is), as Go's ensureTopic."""
        if self._admin is None or channel in self._topics:
            return
        from datetime import timedelta

        from azure.core.exceptions import ResourceExistsError, ResourceNotFoundError

        admin = self._admin
        max_age = self._max_age if self._max_age > 0 else DEFAULT_STREAM_MAX_AGE

        def ensure() -> None:
            try:
                admin.get_topic(channel)
                return
            except ResourceNotFoundError:
                pass
            try:
                admin.create_topic(
                    channel,
                    requires_duplicate_detection=True,
                    duplicate_detection_history_time_window=timedelta(seconds=SB_DUPLICATE_WINDOW),
                    default_message_time_to_live=timedelta(seconds=max_age),
                )
            except ResourceExistsError:
                pass

        try:
            await asyncio.to_thread(ensure)
        except Exception as e:  # noqa: BLE001
            raise RuntimeError(f"service bus topic {channel}: {e}") from e
        self._topics.add(channel)

    def _sender(self, channel: str):
        s = self._senders.get(channel)
        if s is None:
            s = self._senders[channel] = self._client.get_topic_sender(topic_name=channel)
        return s

    async def _send(self, channel: str, topic: str, envelope: Message, at_ns: int | None) -> None:
        validate_channel(channel)
        validate_topic(topic)
        if self._closed:
            raise ConnectionError("eventbus servicebus: publisher is closed")
        msg = self._message(topic, envelope.SerializeToString())

        async def go() -> None:
            await self._ensure_topic(channel)
            s = self._sender(channel)
            if at_ns is None:
                await s.send_messages(msg)
            else:
                from datetime import UTC, datetime, timedelta

                secs, ns = divmod(at_ns, 1_000_000_000)
                due = datetime.fromtimestamp(secs, UTC) + timedelta(microseconds=ns // 1000)
                await s.schedule_messages(msg, due)

        await asyncio.wait_for(go(), self._timeout)

    async def dispatch(self, ctx: Context, channel: str, topic: str, envelope: Message) -> None:
        await self._send(channel, topic, envelope, None)

    async def dispatch_at(self, ctx: Context, channel: str, topic: str, envelope: Message, at_ns: int) -> None:
        """Schedule envelope on the channel's topic for at_ns (Go's
        ServiceBusBus.DispatchAt): every subscription receives it then. A
        time not after now dispatches at once."""
        if at_ns <= time.time_ns():
            await self.dispatch(ctx, channel, topic, envelope)
            return
        await self._send(channel, topic, envelope, at_ns)

    async def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        senders, self._senders = list(self._senders.values()), {}
        for s in senders:
            try:
                await s.close()
            except Exception:  # noqa: BLE001 — closing anyway
                pass
        await self._client.close()
        if self._admin is not None:
            await asyncio.to_thread(self._admin.close)


class Router:
    """Go's eventbus ``Route``: a channel declared on Redis Streams goes to the
    Redis bus, every other channel to the NATS bus. When the bus a channel
    belongs to is not configured (its DSN is empty) the event is dropped —
    never sent to the other bus, because the subscriber reads each channel
    from its declared transport only."""

    def __init__(self, nats: Dispatcher | None = None, redis: Dispatcher | None = None,
                 redis_channels: tuple[str, ...] = ()) -> None:
        self.nats = nats
        self.redis = redis
        self.redis_channels = frozenset(redis_channels)

    def for_channel(self, channel: str) -> Dispatcher | None:
        return self.redis if channel in self.redis_channels else self.nats

    async def dispatch(self, ctx: Context, channel: str, topic: str, envelope: Message) -> None:
        d = self.for_channel(channel)
        if d is None:
            return
        await d.dispatch(ctx, channel, topic, envelope)

    async def dispatch_at(self, ctx: Context, channel: str, topic: str, envelope: Message, at_ns: int) -> None:
        d = self.for_channel(channel)
        if d is None:
            return
        await dispatch_at(d, ctx, channel, topic, envelope, at_ns)

    async def close(self) -> None:
        for d in (self.nats, self.redis):
            if d is not None:
                await d.close()


W17_INVALIDATE_TOPIC = "w17.invalidate"


def invalidate_events(pool: Pool, inv: Invalidate, ctx: Context) -> list[Message]:
    """eventbus.EmitInvalidate per entity: a bare ``w17.InvalidateEvent``
    (not wrapped in the envelope) with the request's labels and no ids."""
    cls = pool.message("w17.InvalidateEvent")
    labels = labels_from_context(ctx) or {}
    out = []
    for entity in inv.entities:
        ev = cls(group=inv.group, message=entity)
        ev.labels.update(labels)
        out.append(ev)
    return out


async def fire(dispatcher: Dispatcher | None, ctx: Context, channel: str, topic: str, envelope: Message,
               what: str = "", *, at_ns: int | None = None) -> None:
    """Publish fire-and-forget: a failure is reported, never raised (the RPC
    already succeeded). Runs detached from the request's cancellation.

    ``at_ns`` (unix nanoseconds) holds the event until then (``dispatch_at``);
    a dispatcher that cannot hold it reports the failure and drops the event
    rather than deliver it early."""
    if dispatcher is None:
        return
    # Go bounds each Dispatch by the adapter's PublishTimeout: the emit runs on
    # the committing path, and a broker that stopped answering must not hold
    # it (nor, here, the drain) indefinitely. Any dispatcher gets the bound.
    timeout = getattr(dispatcher, "publish_timeout", None) or DEFAULT_PUBLISH_TIMEOUT
    try:
        c = ctx.without_cancel()
        if at_ns is None:
            op = dispatcher.dispatch(c, channel, topic, envelope)
        else:
            op = dispatch_at(dispatcher, c, channel, topic, envelope, at_ns)
        await asyncio.wait_for(op, timeout)
    except Exception as e:  # noqa: BLE001
        report_error(ctx, RuntimeError(f"eventbus: emit {channel}/{topic}{' for ' + what if what else ''} failed: {e!r}"))
