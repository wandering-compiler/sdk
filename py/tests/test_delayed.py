"""Delayed emits: the manifest's ``delivery``, the due time, and what each
broker is handed — the bytes and names Go's eventbus DispatchAt writes
(eventbus/delayed.go, nats_delayed.go, redis_delayed.go)."""

import json
import re
import time

import pytest
from google.protobuf import descriptor_pb2, duration_pb2, empty_pb2, timestamp_pb2  # noqa: F401 — registers the WKTs

from w17_business import events
from w17_business.context import Context
from w17_business.descriptors import default_pool
from w17_business.manifest import Delivery, Emit, ManifestError, from_dict

from conftest import MANIFEST

# --- a request with a Timestamp and a Duration -------------------------------


@pytest.fixture(scope="session")
def booking_pool():
    fdp = descriptor_pb2.FileDescriptorProto(
        name="w17_delayed_test/booking.proto", package="delayedtest", syntax="proto3",
        dependency=["google/protobuf/timestamp.proto", "google/protobuf/duration.proto"],
    )
    F = descriptor_pb2.FieldDescriptorProto
    b = fdp.message_type.add(name="Booking")
    b.field.add(name="starts_at", number=1, type=F.TYPE_MESSAGE, label=F.LABEL_OPTIONAL,
                type_name=".google.protobuf.Timestamp")
    b.field.add(name="remind", number=2, type=F.TYPE_MESSAGE, label=F.LABEL_OPTIONAL,
                type_name=".google.protobuf.Duration")
    b.field.add(name="n", number=3, type=F.TYPE_INT64, label=F.LABEL_OPTIONAL)
    r = fdp.message_type.add(name="Req")
    r.field.add(name="booking", number=1, type=F.TYPE_MESSAGE, label=F.LABEL_OPTIONAL,
                type_name=".delayedtest.Booking")
    p = default_pool()
    if not p._has_file(fdp.name):
        p.raw.Add(fdp)
    return p


@pytest.fixture
def Req(booking_pool):
    return booking_pool.message("delayedtest.Req")


NOW = 1_800_000_000 * 10**9  # unix ns


def _ts(seconds, nanos=0):
    return {"seconds": seconds, "nanos": nanos}


def test_no_delivery_is_at_once(Req):
    assert events.due_ns(None, Req(), Req(), NOW) is None


def test_a_literal_delay(Req):
    d = Delivery(kind="delay", delay_ms=900_000)
    assert events.due_ns(d, Req(), Req(), NOW) == NOW + 900 * 10**9


def test_a_delay_read_from_a_duration_field(Req):
    d = Delivery(kind="delay", source="response", path=("booking", "remind"))
    resp = Req()
    resp.booking.remind.seconds, resp.booking.remind.nanos = 60, 5
    assert events.due_ns(d, Req(), resp, NOW) == NOW + 60 * 10**9 + 5
    # Unset — the Duration, or a message on the way — delivers at once.
    unset = Req()
    unset.booking.n = 1
    assert events.due_ns(d, Req(), unset, NOW) is None
    assert events.due_ns(d, Req(), Req(), NOW) is None


def test_a_time_read_from_a_timestamp_field_with_its_offset(Req):
    d = Delivery(kind="at", source="request", path=("booking", "starts_at"), offset_ms=-7_200_000)
    req = Req()
    req.booking.starts_at.seconds, req.booking.starts_at.nanos = 1_900_000_000, 250
    assert events.due_ns(d, req, Req(), NOW) == (1_900_000_000 - 7200) * 10**9 + 250
    assert events.due_ns(d, Req(), Req(), NOW) is None


def test_a_path_to_the_wrong_type_is_refused(Req, booking_pool):
    d = Delivery(kind="at", source="request", path=("booking", "remind"))
    with pytest.raises(ValueError, match="Timestamp"):
        events.due_ns(d, Req(), Req(), NOW)
    # ...and at boot, from the descriptors.
    emit = Emit(method="/x.S/M", event="e", envelope="v", envelope_field="f", channel="c", topic="t", delivery=d)
    with pytest.raises(ValueError, match="not a google.protobuf.Timestamp"):
        events.check_delivery(booking_pool, emit, "delayedtest.Req", "delayedtest.Req")
    bad = Emit(**{**emit.__dict__, "delivery": Delivery(kind="delay", source="request", path=("booking", "nope"))})
    with pytest.raises(ValueError, match="no field 'nope'"):
        events.check_delivery(booking_pool, bad, "delayedtest.Req", "delayedtest.Req")
    ok = Emit(**{**emit.__dict__, "delivery": Delivery(kind="at", source="request", path=("booking", "starts_at"))})
    events.check_delivery(booking_pool, ok, "delayedtest.Req", "delayedtest.Req")


# --- the manifest -------------------------------------------------------------


def _with_delivery(delivery):
    d = json.loads(MANIFEST.read_text())
    if delivery is not ...:
        d["events"]["emits"][0]["delivery"] = delivery
    return d


def test_manifest_without_delivery_delivers_at_once():
    assert from_dict(_with_delivery(...)).emits[0].delivery is None
    assert from_dict(_with_delivery(None)).emits[0].delivery is None


def test_manifest_reads_delivery():
    m = from_dict(_with_delivery({"kind": "delay", "delay_ms": 900000}))
    assert m.emits[0].delivery == Delivery(kind="delay", delay_ms=900000)
    m = from_dict(_with_delivery(
        {"kind": "at", "source": "request", "path": ["booking", "starts_at"], "offset_ms": -7200000}))
    assert m.emits[0].delivery == Delivery(
        kind="at", source="request", path=("booking", "starts_at"), offset_ms=-7200000)
    m = from_dict(_with_delivery({"kind": "delay", "source": "response", "path": ["remind"]}))
    assert m.emits[0].delivery == Delivery(kind="delay", source="response", path=("remind",))


@pytest.mark.parametrize("bad,match", [
    ({"kind": "later"}, "kind"),
    ({}, "kind"),
    ("15m", "must be an object"),
    ({"kind": "delay", "source": "literal", "path": ["x"]}, "source"),
    ({"kind": "at"}, "needs a source"),
    ({"kind": "at", "source": "request"}, "go together"),
    ({"kind": "delay", "delay_ms": 1.5}, "integer"),
    ({"kind": "delay", "delay_ms": "900000"}, "integer"),
    ({"kind": "delay", "delay_ms": 5, "offset_ms": 5}, "offset_ms"),
])
def test_manifest_refuses_a_bad_delivery(bad, match):
    with pytest.raises(ManifestError, match=match):
        from_dict(_with_delivery(bad))


# --- NATS ---------------------------------------------------------------------


class Reply:
    def __init__(self, body):
        self.data = json.dumps(body).encode()


class FakeNC:
    is_closed = False

    def __init__(self, exists=False, fail=None, legacy=False):
        self.requests = []
        self.exists = exists
        self.fail = fail
        # legacy: a nats-server before 2.12, which ignores the schedules
        # setting it does not know and answers a config without it.
        self.legacy = legacy

    async def request(self, subject, body, timeout=None):
        self.requests.append((subject, json.loads(body)))
        if self.fail:
            return Reply({"error": {"code": 500, "err_code": 1, "description": self.fail}})
        if ".STREAM.UPDATE." in subject and not self.exists:
            return Reply({"error": {"code": 404, "err_code": 10059, "description": "stream not found"}})
        self.exists = True
        cfg = json.loads(body)
        if self.legacy:
            cfg.pop("allow_msg_schedules", None)
        return Reply({"type": "io.nats.jetstream.api.v1.stream_create_response", "config": cfg})


class FakeJS:
    def __init__(self):
        self.published = []

    async def publish(self, subject, payload, timeout=None, headers=None):
        self.published.append((subject, payload, headers))


SCHED_CFG = {
    "name": "_w17sched_notes",
    "subjects": ["_w17sched.notes.>"],
    "retention": "workqueue",
    "discard": "old",
    "allow_msg_schedules": True,
    "allow_rollup_hdrs": True,
}


async def test_nats_schedules_what_go_schedules():
    nc, js = FakeNC(), FakeJS()
    pub = events._NatsPublisher(nc, js, domain="notes-domain")
    # A due time with a fraction of a second rounds UP: never early.
    at = (int(time.time()) + 3600) * 10**9 + 1
    env = empty_pb2.Empty()
    await pub.dispatch_at(Context(), "notes", "booking.remind", env, at)
    # The schedule stream: update first, create when it does not exist, with
    # exactly Go's config (and no age or count limit).
    assert nc.requests == [
        ("$JS.API.STREAM.UPDATE._w17sched_notes", SCHED_CFG),
        ("$JS.API.STREAM.CREATE._w17sched_notes", SCHED_CFG),
    ]
    [(subject, payload, headers)] = js.published
    m = re.fullmatch(r"_w17sched\.notes\.at\.([0-9a-f]{32})", subject)
    assert m, subject
    assert payload == env.SerializeToString()
    want_at = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(at // 10**9 + 1))
    assert headers == {
        "Nats-Schedule": "@at " + want_at,
        "Nats-Schedule-Target": "_w17sched.notes.fire.booking.remind",
        "W17-Delayed-Id": m.group(1),
        "W17-Domain": "notes-domain",
    }
    # Whole seconds stay as they are; the stream is ensured once.
    at2 = (int(time.time()) + 7200) * 10**9
    await events._NatsPublisher(FakeNC(exists=True), js).dispatch_at(Context(), "notes", "t", env, at2)
    assert js.published[1][2]["Nats-Schedule"] == "@at " + time.strftime(
        "%Y-%m-%dT%H:%M:%SZ", time.gmtime(at2 // 10**9))
    assert "W17-Domain" not in js.published[1][2]
    await pub.dispatch_at(Context(), "notes", "t", env, at2)
    assert len(nc.requests) == 2
    assert js.published[0][2]["W17-Delayed-Id"] != js.published[2][2]["W17-Delayed-Id"]


async def test_nats_existing_schedule_stream_is_updated_only():
    nc = FakeNC(exists=True)
    await events._NatsPublisher(nc, FakeJS()).dispatch_at(
        Context(), "notes", "t", empty_pb2.Empty(), time.time_ns() + 10**12)
    assert [s for s, _ in nc.requests] == ["$JS.API.STREAM.UPDATE._w17sched_notes"]


async def test_nats_a_stream_error_is_raised_and_nothing_published():
    js = FakeJS()
    pub = events._NatsPublisher(FakeNC(fail="insufficient resources"), js)
    with pytest.raises(RuntimeError, match="insufficient resources"):
        await pub.dispatch_at(Context(), "notes", "t", empty_pb2.Empty(), time.time_ns() + 10**12)
    assert js.published == []


async def test_nats_a_server_without_schedules_is_refused_and_nothing_published():
    # A server before 2.12 creates the stream without schedules and would keep
    # the scheduled message for ever: refused by name, nothing published.
    js = FakeJS()
    pub = events._NatsPublisher(FakeNC(legacy=True), js)
    with pytest.raises(events.NoMessageSchedulesError, match="2.12"):
        await pub.dispatch_at(Context(), "notes", "t", empty_pb2.Empty(), time.time_ns() + 10**12)
    assert js.published == []


class DispatchJS(FakeJS):
    streams = {}

    async def update_stream(self, cfg):
        self.streams[cfg.name] = cfg

    async def add_stream(self, cfg):
        self.streams[cfg.name] = cfg


async def test_a_past_due_time_dispatches_at_once():
    nc, js = FakeNC(), DispatchJS()
    await events._NatsPublisher(nc, js).dispatch_at(Context(), "notes", "t", empty_pb2.Empty(), time.time_ns() - 1)
    assert [p[0] for p in js.published] == ["notes.t"] and nc.requests == []
    mem = events._MemoryPublisher()
    await mem.dispatch_at(Context(), "notes", "t", empty_pb2.Empty(), 0)
    assert mem.published == [("notes", "t", b"")] and mem.delayed == []


async def test_delayed_names_are_validated():
    with pytest.raises(events.InvalidTopicError):
        await events._NatsPublisher(FakeNC(), FakeJS()).dispatch_at(
            Context(), "notes", "a.>", empty_pb2.Empty(), time.time_ns() + 10**12)


# --- Redis --------------------------------------------------------------------


class FakeRedis:
    def __init__(self):
        self.calls = []

    async def zadd(self, name, mapping, **kw):
        self.calls.append((name, mapping, kw))


async def test_redis_adds_what_go_adds():
    r = FakeRedis()
    env = timestamp_pb2.Timestamp(seconds=5)
    at = time.time_ns() + 3_600_000_000_123
    await events._RedisPublisher(r, domain="notes-domain").dispatch_at(Context(), "notes", "booking.remind", env, at)
    [(key, mapping, kw)] = r.calls
    assert key == "_w17:delayed:{notes}" and kw == {}
    [(member, score)] = mapping.items()
    assert score == -(-at // 1_000_000)  # rounded up: never moved before its time
    head, id_, topic, domain, payload = member.split(b"\n", 4)
    assert (head, topic, domain, payload) == (b"w17d1", b"booking.remind", b"notes-domain", env.SerializeToString())
    assert re.fullmatch(rb"[0-9a-f]{32}", id_)
    # No domain: an empty line, not a missing one. The payload is the raw
    # bytes, a newline in them included.
    r = FakeRedis()
    env = timestamp_pb2.Timestamp(seconds=10)
    assert env.SerializeToString() == b"\x08\n"
    await events._RedisPublisher(r).dispatch_at(Context(), "notes", "t", env, at)
    member = next(iter(r.calls[0][1]))
    id_ = member.split(b"\n")[1]
    assert member == b"w17d1\n" + id_ + b"\nt\n\n\x08\n"


# --- routing and fire ---------------------------------------------------------


class Rec:
    def __init__(self, delayed=True):
        self.got = []
        if delayed:
            self.dispatch_at = self._dispatch_at

    async def dispatch(self, ctx, channel, topic, env):
        self.got.append((channel, topic, None))

    async def _dispatch_at(self, ctx, channel, topic, env, at):
        self.got.append((channel, topic, at))

    async def close(self):
        pass


async def test_router_routes_dispatch_at():
    nats, redis = Rec(), Rec()
    r = events.Router(nats, redis, ("audit",))
    at = time.time_ns() + 10**12
    await r.dispatch_at(Context(), "audit", "t", empty_pb2.Empty(), at)
    await r.dispatch_at(Context(), "notes", "t", empty_pb2.Empty(), at)
    assert redis.got == [("audit", "t", at)] and nats.got == [("notes", "t", at)]
    # A bus that is off drops its channels' events, delayed ones too.
    await events.Router(nats, None, ("audit",)).dispatch_at(Context(), "audit", "t", empty_pb2.Empty(), at)
    assert nats.got == [("notes", "t", at)]


async def test_fire_holds_the_event_or_reports_it_never_early(monkeypatch):
    reported = []
    monkeypatch.setattr(events, "report_error", lambda ctx, e: reported.append(str(e)))
    at = time.time_ns() + 10**12
    rec = Rec()
    await events.fire(rec, Context(), "notes", "t", empty_pb2.Empty(), at_ns=at)
    assert rec.got == [("notes", "t", at)] and reported == []
    # A dispatcher that cannot hold an event: reported, not delivered.
    plain = Rec(delayed=False)
    await events.fire(plain, Context(), "notes", "t", empty_pb2.Empty(), at_ns=at)
    assert plain.got == []
    assert len(reported) == 1 and "cannot hold an event until a time" in reported[0]
    # Nor through a router in front of it.
    await events.fire(events.Router(plain), Context(), "notes", "t", empty_pb2.Empty(), at_ns=at)
    assert plain.got == [] and len(reported) == 2
    # at_ns None is today's path.
    await events.fire(plain, Context(), "notes", "t", empty_pb2.Empty())
    assert plain.got == [("notes", "t", None)]
