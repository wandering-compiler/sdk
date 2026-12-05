"""Azure Service Bus in the NATS DSN's place: the message the publisher sends
is the one Go's eventbus.ServiceBusBus sends (servicebus.go) — the envelope
as the body, the topic as the subject and ``w17-topic``, the domain as
``W17-Domain`` — and a Service Bus DSN selects it at boot."""

import asyncio
import os
import time
import uuid
from datetime import UTC, datetime, timedelta

import pytest
from google.protobuf import wrappers_pb2

from w17_business import events
from w17_business.context import Context
from w17_business.manifest import load
from w17_business.runtime import App

from conftest import MANIFEST

DSN = "Endpoint=sb://ns.servicebus.windows.net/;SharedAccessKeyName=send;SharedAccessKey=c2VjcmV0"
EMU_DSN = ("Endpoint=sb://localhost;SharedAccessKeyName=RootManageSharedAccessKey;"
           "SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;")


# --- DSN detection -----------------------------------------------------------


@pytest.mark.parametrize("dsn", [DSN, EMU_DSN, "  endpoint=SB://x/;SharedAccessKey=k", "ENDPOINT=sb://x"])
def test_a_service_bus_connection_string_is_detected(dsn):
    assert events._is_service_bus_dsn(dsn)


@pytest.mark.parametrize("dsn", [
    "nats://nats:4222", "tls://nats:4222", "redis://r:6379/0", "rediss://r:6380", "",
    "Endpoint=https://ns.servicebus.windows.net/", "sb://ns.servicebus.windows.net",
])
def test_other_dsns_are_not_service_bus(dsn):
    assert not events._is_service_bus_dsn(dsn)


def test_the_key_is_redacted_from_an_error():
    assert events._sb_redact(f"bad: {DSN}") == (
        "bad: Endpoint=sb://ns.servicebus.windows.net/;SharedAccessKeyName=send;SharedAccessKey=REDACTED")


# --- the message -------------------------------------------------------------


class FakeSender:
    def __init__(self, log, name):
        self.log, self.name = log, name
        self.closed = False

    async def send_messages(self, msg):
        self.log.append(("send", self.name, msg, None))

    async def schedule_messages(self, msg, due):
        self.log.append(("schedule", self.name, msg, due))
        return [1]

    async def close(self):
        self.closed = True


class FakeClient:
    def __init__(self):
        self.log = []
        self.senders = {}
        self.closed = False

    def get_topic_sender(self, topic_name):
        s = self.senders[topic_name] = FakeSender(self.log, topic_name)
        return s

    async def close(self):
        self.closed = True


class FakeAdmin:
    def __init__(self, existing=()):
        self.topics = {t: None for t in existing}
        self.calls = []
        self.closed = False

    def get_topic(self, name):
        from azure.core.exceptions import ResourceNotFoundError

        self.calls.append(("get", name))
        if name not in self.topics:
            raise ResourceNotFoundError("not found")
        return self.topics[name]

    def create_topic(self, name, **kw):
        self.calls.append(("create", name))
        self.topics[name] = kw

    def close(self):
        self.closed = True


def envelope(v="hello"):
    return wrappers_pb2.StringValue(value=v)


def body(msg) -> bytes:
    return b"".join(msg.body)


async def test_dispatch_sends_the_go_message():
    c = FakeClient()
    p = events._ServiceBusPublisher(c, domain="billing")
    await p.dispatch(Context(), "orders", "order.created", envelope())
    [(op, entity, msg, due)] = c.log
    assert (op, entity, due) == ("send", "orders", None)
    assert body(msg) == envelope().SerializeToString()
    assert msg.subject == "order.created"
    assert msg.application_properties == {"w17-topic": "order.created", "W17-Domain": "billing"}
    assert msg.message_id is None
    assert msg.session_id is None


async def test_a_publisher_without_a_domain_stamps_none():
    c = FakeClient()
    p = events._ServiceBusPublisher(c)
    await p.dispatch(Context(), "orders", "order.created", envelope())
    assert c.log[0][2].application_properties == {"w17-topic": "order.created"}


async def test_dispatch_at_schedules_for_the_due_time():
    c = FakeClient()
    p = events._ServiceBusPublisher(c, domain="billing")
    due = datetime.now(UTC).replace(microsecond=123456) + timedelta(hours=1)
    at_ns = int(due.timestamp()) * 10**9 + 123456789
    await events.dispatch_at(p, Context(), "orders", "order.remind", envelope(), at_ns)
    [(op, entity, msg, got)] = c.log
    assert (op, entity) == ("schedule", "orders")
    assert got == due.replace(microsecond=123456) and got.tzinfo is not None
    assert body(msg) == envelope().SerializeToString()
    assert msg.subject == "order.remind"
    assert msg.application_properties == {"w17-topic": "order.remind", "W17-Domain": "billing"}


async def test_dispatch_at_a_past_time_sends_at_once():
    c = FakeClient()
    p = events._ServiceBusPublisher(c)
    await p.dispatch_at(Context(), "orders", "order.remind", envelope(), time.time_ns() - 10**9)
    assert [e[0] for e in c.log] == ["send"]


async def test_the_router_sends_a_nats_channel_through_service_bus():
    c = FakeClient()
    r = events.Router(events._ServiceBusPublisher(c), None, ())
    await r.dispatch_at(Context(), "orders", "order.remind", envelope(), time.time_ns() + 3600 * 10**9)
    await r.dispatch(Context(), "orders", "order.created", envelope())
    assert [e[0] for e in c.log] == ["schedule", "send"]


@pytest.mark.parametrize("channel,topic", [("bad.channel", "t"), ("w17", "t"), ("orders", "a.*"), ("orders", "")])
async def test_bad_names_are_refused(channel, topic):
    c = FakeClient()
    p = events._ServiceBusPublisher(c)
    with pytest.raises(ValueError):
        await p.dispatch(Context(), channel, topic, envelope())
    assert c.log == []


async def test_the_topic_is_created_once_with_go_settings():
    c, a = FakeClient(), FakeAdmin()
    p = events._ServiceBusPublisher(c, a)
    await p.dispatch(Context(), "orders", "a", envelope())
    await p.dispatch(Context(), "orders", "b", envelope())
    assert a.calls == [("get", "orders"), ("create", "orders")]
    assert a.topics["orders"] == {
        "requires_duplicate_detection": True,
        "duplicate_detection_history_time_window": timedelta(minutes=10),
        "default_message_time_to_live": timedelta(days=7),
    }
    assert len(c.senders) == 1, "one sender per channel"


async def test_an_existing_topic_is_kept():
    c, a = FakeClient(), FakeAdmin(existing=("orders",))
    p = events._ServiceBusPublisher(c, a)
    await p.dispatch(Context(), "orders", "a", envelope())
    assert a.calls == [("get", "orders")]


async def test_a_topic_created_meanwhile_is_fine():
    from azure.core.exceptions import ResourceExistsError

    class Racing(FakeAdmin):
        def create_topic(self, name, **kw):
            raise ResourceExistsError("409")

    c = FakeClient()
    p = events._ServiceBusPublisher(c, Racing())
    await p.dispatch(Context(), "orders", "a", envelope())
    assert len(c.log) == 1


async def test_a_failed_send_is_reported_not_raised(monkeypatch):
    from w17_business import events as ev

    class Failing(FakeClient):
        def get_topic_sender(self, topic_name):
            s = super().get_topic_sender(topic_name)

            async def boom(msg):
                raise ConnectionError("down")

            s.send_messages = boom
            return s

    reported = []
    monkeypatch.setattr(ev, "report_error", lambda ctx, e: reported.append(str(e)))
    await events.fire(events._ServiceBusPublisher(Failing()), Context(), "orders", "a", envelope(), "M")
    assert reported and "emit orders/a for M failed" in reported[0]


async def test_a_hung_broker_is_bounded_by_the_publish_timeout():
    class Hung(FakeClient):
        def get_topic_sender(self, topic_name):
            s = super().get_topic_sender(topic_name)

            async def hang(msg):
                await asyncio.sleep(60)

            s.send_messages = hang
            return s

    p = events._ServiceBusPublisher(Hung(), publish_timeout=0.05)
    with pytest.raises(asyncio.TimeoutError):
        await p.dispatch(Context(), "orders", "a", envelope())


async def test_close_closes_everything_and_refuses_after():
    c, a = FakeClient(), FakeAdmin(existing=("orders",))
    p = events._ServiceBusPublisher(c, a)
    await p.dispatch(Context(), "orders", "a", envelope())
    await p.close()
    assert c.closed and a.closed and c.senders["orders"].closed
    with pytest.raises(ConnectionError):
        await p.dispatch(Context(), "orders", "a", envelope())


async def test_connect_skips_the_management_client_on_the_emulator():
    p = await events._ServiceBusPublisher.connect(EMU_DSN, domain="d")
    try:
        assert p._admin is None
    finally:
        await p.close()
    p = await events._ServiceBusPublisher.connect(DSN)
    try:
        assert p._admin is not None
    finally:
        await p.close()


# --- runtime selection -------------------------------------------------------


async def test_a_service_bus_dsn_in_the_nats_env_builds_the_service_bus_publisher(chdir_tmp):
    m = load(MANIFEST)
    nats_env = m.events.nats_dsn_env
    assert nats_env
    app = App(m, project_root=str(MANIFEST.parent), environ={nats_env: DSN})
    d = await app._bus()
    try:
        assert isinstance(d, events.Router)
        assert isinstance(d.nats, events._ServiceBusPublisher)
        assert d.nats._domain == m.domain
        assert d.nats._admin is not None
    finally:
        await d.close()


async def test_a_nats_dsn_still_builds_the_nats_publisher(chdir_tmp, monkeypatch):
    got = []

    async def fake_connect(dsn, **kw):
        got.append(dsn)
        return events._MemoryPublisher()

    monkeypatch.setattr(events._NatsPublisher, "connect", fake_connect)
    m = load(MANIFEST)
    app = App(m, project_root=str(MANIFEST.parent), environ={m.events.nats_dsn_env: "nats://nats:4222"})
    d = await app._bus()
    assert isinstance(d.nats, events._MemoryPublisher) and got == ["nats://nats:4222"]


# --- the emulator (optional) -------------------------------------------------

EMULATOR = os.environ.get("W17_TEST_SERVICEBUS_DSN", "")
needs_emulator = pytest.mark.skipif(not EMULATOR, reason="W17_TEST_SERVICEBUS_DSN is not set (the Service Bus emulator)")


async def _receive_mine(topic: str, sub: str, marker: str, wait: float):
    """Receive from the emulator's subscription until the message carrying
    marker arrives; leaves anyone else's to them (abandoned)."""
    from azure.servicebus.aio import ServiceBusClient

    async with ServiceBusClient.from_connection_string(EMULATOR) as c:
        async with c.get_subscription_receiver(topic_name=topic, subscription_name=sub) as r:
            deadline = time.monotonic() + wait
            while time.monotonic() < deadline:
                for m in await r.receive_messages(max_message_count=10, max_wait_time=2):
                    if body(m) == envelope(marker).SerializeToString():
                        await r.complete_message(m)
                        return m, time.monotonic()
                    await r.abandon_message(m)
    raise AssertionError(f"no message {marker!r} on {topic}/{sub}")


def _str(v):
    return v.decode() if isinstance(v, bytes) else v


@needs_emulator
async def test_emulator_publish_and_receive():
    p = await events._ServiceBusPublisher.connect(EMULATOR, domain="billing", publish_timeout=20)
    marker = "py-" + uuid.uuid4().hex
    try:
        await p.dispatch(Context(), "sb-basic", "order.created", envelope(marker))
    finally:
        await p.close()
    m, _ = await _receive_mine("sb-basic", "app-sb-basic", marker, 30)
    assert m.subject == "order.created"
    props = {_str(k): _str(v) for k, v in m.application_properties.items()}
    assert props["w17-topic"] == "order.created"
    assert props["W17-Domain"] == "billing"


@needs_emulator
async def test_emulator_dispatch_at_holds_until_due():
    p = await events._ServiceBusPublisher.connect(EMULATOR, publish_timeout=20)
    marker = "py-" + uuid.uuid4().hex
    due = time.time() + 4
    try:
        await p.dispatch_at(Context(), "sb-delayed", "order.remind", envelope(marker), int(due * 1e9))
    finally:
        await p.close()
    m, _ = await _receive_mine("sb-delayed", "app-sb-delayed", marker, 40)
    assert time.time() >= due - 0.5, "delivered before its time"
    assert m.subject == "order.remind"
    props = {_str(k): _str(v) for k, v in m.application_properties.items()}
    assert props["w17-topic"] == "order.remind"
    assert "W17-Domain" not in props
