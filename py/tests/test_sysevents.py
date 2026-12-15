"""System events: the recorder's queue, batches, overload, trace and drain, and
a served tier recording its calls (go/lib/sysevents is the reference)."""

import asyncio
import json
import logging
import time

import pytest
from grpclib.const import Status
from grpclib.exceptions import GRPCError

from w17_business import redact, sysevents
from w17_business.context import Context
from w17_business.manifest import ManifestError, from_dict
from w17_business.sysevents import (
    Config,
    MemorySink,
    Recorder,
    Trace,
    config_from_env,
    new_trace,
    parse_go_duration,
    parse_traceparent,
    type_id,
)

from conftest import MANIFEST
from test_server import stack  # noqa: F401 — the served tier fixture

# The vectors go/lib/sysevents' TestTypeID_Vectors pins (and the TypeScript
# and Rust recorders' tests).
TYPE_IDS = {
    "": 0xCBF29CE484222325,
    "/conformance.v1.NoteService/CreateNote": 0x177F9AE8D08CCA94,
    "/conformance.v1.NoteService/Relay": 0x7E4513EEBBA3E01D,
    "/acme.v1.Orders/Watch": 0xD78293085625080E,
    "/pkg.Service/Method": 0x895D02C6DE72E5CB,
    "/ünï.Cödé/Méthod": 0x343BDE597951B854,
}

@pytest.fixture(autouse=True)
def plans(monkeypatch):
    """The process's redaction plans, as the runtime registers them: the
    suite manifest's (WhoamiResponse.token_repr left out)."""
    s = redact.Set(from_dict(json.loads(MANIFEST.read_text())).redaction_plans)
    monkeypatch.setattr(redact, "DEFAULT", s)
    return s


TP = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
PATH = "/conformance.v1.NoteService/CreateNote"


def test_type_id_matches_go():
    for name, want in TYPE_IDS.items():
        assert type_id(name) == want, name


def test_parse_traceparent():
    t = parse_traceparent(TP)
    assert t is not None and t.trace_id.hex() == "4bf92f3577b34da6a3ce929d0e0e4736"
    assert t.span_id.hex() == "00f067aa0ba902b7" and t.flags == 1
    for bad in (
        "",
        TP.upper(),  # W3C ids are lower-case hex
        "ff" + TP[2:],  # the invalid version
        "00-00000000000000000000000000000000-00f067aa0ba902b7-01",
        "00-4bf92f3577b34da6a3ce929d0e0e4736-0000000000000000-01",
        TP + "-extra",  # version 00 has no more fields
        TP[:-1],
        TP.replace("-", "_", 1),
    ):
        assert parse_traceparent(bad) is None, bad
    # A later version may append fields.
    assert parse_traceparent("01" + TP[2:] + "-what-ever") is not None
    assert parse_traceparent("01" + TP[2:] + "x") is None


def test_new_trace_continues_or_starts_one():
    t = new_trace(TP)
    assert t.trace_id.hex() == "4bf92f3577b34da6a3ce929d0e0e4736"
    assert t.parent_span_id.hex() == "00f067aa0ba902b7" and not t.is_root
    assert t.span_id != t.parent_span_id and any(t.span_id)
    assert t.traceparent() == f"00-{t.trace_id.hex()}-{t.span_id.hex()}-01"
    root = new_trace(None)
    assert root.is_root and any(root.trace_id) and root.flags == 1
    assert new_trace("garbage").is_root
    assert new_trace(None).trace_id != root.trace_id


def test_parse_go_duration():
    ns = 1
    us, ms, s = 1000 * ns, 1_000_000 * ns, 1_000_000_000 * ns
    for text, want in {
        "1s": s, "250ms": 250 * ms, "1m30s": 90 * s, "1.5s": 1500 * ms, ".5s": 500 * ms, "5.s": 5 * s,
        "300us": 300 * us, "300µs": 300 * us, "2h": 7200 * s, "0": 0, "-1s": -s, "+2ms": 2 * ms, "1h1m1s1ms": 3661001 * ms,
    }.items():
        assert parse_go_duration(text) == want, text
    for bad in ("", "1", "s", "1x", "1 s", ".s", "-", "1s2"):
        assert parse_go_duration(bad) is None, bad


def test_config_from_env(caplog):
    cfg, on = config_from_env("svc", {})
    assert on and cfg.service == "svc" and cfg.overload == "" and cfg.hard_max == 0
    d = cfg.with_defaults()
    assert (d.hard_max, d.start_throttle, d.queues, d.overload) == (65536, 32768, 1, "drop")
    assert (d.slow_wait, d.batch_bytes, d.batch_wait, d.retry_min, d.retry_max) == (0.05, 256 << 10, 1.0, 0.1, 10.0)
    assert d.instance
    cfg, on = config_from_env("svc", {
        "W17_SYSEVENTS": " OFF ", "W17_SYSEVENTS_OVERLOAD": "slow", "W17_SYSEVENTS_HARD_MAX": "100",
        "W17_SYSEVENTS_START_THROTTLE": "500", "W17_SYSEVENTS_BATCH_BYTES": "1024",
        "W17_SYSEVENTS_BATCH_WAIT": "250ms", "W17_SYSEVENTS_QUEUES": "4"})
    assert not on
    d = cfg.with_defaults()
    assert (d.overload, d.hard_max, d.start_throttle, d.batch_bytes, d.batch_wait, d.queues) == ("slow", 100, 100, 1024, 0.25, 4)
    caplog.clear()
    cfg, on = config_from_env("svc", {
        "W17_SYSEVENTS": "maybe", "W17_SYSEVENTS_OVERLOAD": "fast", "W17_SYSEVENTS_HARD_MAX": "-3",
        "W17_SYSEVENTS_BATCH_WAIT": "soon", "W17_SYSEVENTS_QUEUES": "two"})
    assert on and cfg.overload == "" and cfg.hard_max == 0 and cfg.batch_wait == 0 and cfg.queues == 0
    text = caplog.text
    for name in ("W17_SYSEVENTS=", "W17_SYSEVENTS_OVERLOAD", "W17_SYSEVENTS_HARD_MAX", "W17_SYSEVENTS_BATCH_WAIT",
                 "W17_SYSEVENTS_QUEUES"):
        assert name in text, name
    assert Config(queues=10, hard_max=4, retry_min=2, retry_max=1).with_defaults().queues == 4
    assert Config(retry_min=2, retry_max=1).with_defaults().retry_max == 2


def _ctx(**md):
    base = {"x-w17-scope-org_id": "o-1", "authorization": "Bearer nope", "w17-tx-id": "tx-1", "x-custom": "c"}
    base.update(md)
    return Context(incoming=base)


async def _record(rec, pool, path=PATH, ctx=None, code=0, message="", text="hi"):
    started = await rec.start(path, ctx or _ctx())
    assert started is not None
    p, hctx = started
    p.req = pool.message("conformance.v1.CreateNoteRequest")(text=text)
    if code == 0:
        p.resp = pool.message("conformance.v1.Note")(id=7, text=text)
    rec.finish(p, code, message)
    return p, hctx


def _events(sink):
    return [e for b in sink.batches for e in b.events]


async def _until(cond, timeout=3.0):
    end = time.monotonic() + timeout
    while not cond():
        if time.monotonic() > end:
            raise AssertionError("timed out")
        await asyncio.sleep(0.01)


async def test_one_unary_call_is_one_event(pool):
    sink = MemorySink()
    rec = Recorder(Config(service="notes-business", instance="i-1", batch_wait=0.05), sink)
    before = time.time_ns()
    p, hctx = await _record(rec, pool, ctx=_ctx(traceparent=TP))
    await _until(lambda: _events(sink))
    b = sink.batches[0]
    assert (b.service, b.instance, b.dropped) == ("notes-business", "i-1", 0)
    ev = b.events[0]
    assert ev.type_id == TYPE_IDS[PATH] and ev.kind == sysevents.KIND_UNARY and ev.origin == "business"
    assert ev.code == 0 and ev.error == ""
    assert pool.message("conformance.v1.CreateNoteRequest").FromString(ev.request).text == "hi"
    assert pool.message("conformance.v1.Note").FromString(ev.response).id == 7
    assert before <= ev.start_unix_nano <= time.time_ns() and ev.duration_nanos > 0
    assert ev.trace_id.hex() == "4bf92f3577b34da6a3ce929d0e0e4736" and ev.parent_span_id.hex() == "00f067aa0ba902b7"
    assert ev.span_id == p.trace.span_id
    # The envelope's filter: no credential, no transaction key.
    assert dict(ev.metadata) == {"x-w17-scope-org_id": "o-1", "x-custom": "c", "traceparent": TP}
    # The handler's ctx: the trace, and traceparent for its own calls.
    assert sysevents.trace_from_context(hctx) == p.trace
    assert hctx.outgoing.first("traceparent") == p.trace.traceparent()
    assert await rec.close(1.0)
    s = rec.stats()
    assert (s.enqueued, s.batches, s.written, s.dropped) == (1, 1, 1, 0)


async def test_a_failed_call_carries_its_status_and_no_response(pool):
    sink = MemorySink()
    rec = Recorder(Config(service="s", batch_wait=0.01), sink)
    await _record(rec, pool, ctx=Context(), code=Status.FAILED_PRECONDITION.value, message="NoteService.Refuse: no")
    await rec.close(1.0)
    ev = _events(sink)[0]
    assert ev.code == 9 and ev.error == "NoteService.Refuse: no" and ev.response == b"" and ev.request
    assert len(ev.parent_span_id) == 0 and len(ev.metadata) == 0


async def test_bodies_are_redacted_and_an_unplanned_type_is_not_written(pool, monkeypatch):
    monkeypatch.setattr(redact, "DEFAULT", redact.Set({"conformance.v1.WhoamiResponse": [9]}))
    sink = MemorySink()
    rec = Recorder(Config(service="s", batch_wait=0.01), sink)
    p, _ = await rec.start("/conformance.v1.NoteService/Whoami", Context())
    # A request of a type without a plan: nothing; a response through its plan.
    p.req = pool.message("conformance.v1.CreateNoteRequest")(text="unplanned-SECRET")
    p.resp = pool.message("conformance.v1.WhoamiResponse")(user_id="u-1", token_repr="token-SECRET")
    rec.finish(p, 0, "")
    await rec.close(1.0)
    ev = _events(sink)[0]
    assert ev.request == b""
    assert pool.message("conformance.v1.WhoamiResponse").FromString(ev.response) == \
        pool.message("conformance.v1.WhoamiResponse")(user_id="u-1")
    written = b"".join(b.SerializeToString() for b in sink.batches)
    assert b"SECRET" not in written


async def test_batches_close_by_size_and_by_time(pool):
    sink = MemorySink()
    # Every event is well past 10 bytes: one event per batch.
    rec = Recorder(Config(service="s", batch_bytes=10, batch_wait=60), sink)
    for i in range(3):
        await _record(rec, pool, text=f"t{i}")
    await _until(lambda: len(sink.batches) == 3)
    assert [len(b.events) for b in sink.batches] == [1, 1, 1]
    await rec.close(1.0)

    sink = MemorySink()
    rec = Recorder(Config(service="s", batch_wait=0.2), sink)
    t0 = time.monotonic()
    for i in range(5):
        await _record(rec, pool, text=f"t{i}")
    await _until(lambda: sink.batches)
    assert time.monotonic() - t0 >= 0.15, "the batch waits for BatchWait after its first event"
    assert [e.request for e in sink.batches[0].events] == [
        pool.message("conformance.v1.CreateNoteRequest")(text=f"t{i}").SerializeToString() for i in range(5)]
    await rec.close(1.0)


class Gate:
    """A sink that holds every write until opened."""

    def __init__(self):
        self.open = asyncio.Event()
        self.batches = []

    async def write(self, batch):
        await self.open.wait()
        self.batches.append(batch)


async def test_overload_drop_counts_on_the_next_batch(pool):
    gate = Gate()
    rec = Recorder(Config(service="s", hard_max=2, start_throttle=2, batch_bytes=1, batch_wait=60), gate)
    # The writer takes the first event and blocks writing it; two more fill
    # the queue; the rest are dropped.
    await _record(rec, pool)
    await asyncio.sleep(0.05)
    for _ in range(5):
        await _record(rec, pool)
    assert rec.stats().dropped == 3 and rec.stats().enqueued == 3
    gate.open.set()
    await rec.close(2.0)
    assert [b.dropped for b in gate.batches] == [0, 3, 0]
    assert rec.stats().written == 3


async def test_drop_samples_between_start_and_hard_max(pool, monkeypatch):
    gate = Gate()
    rec = Recorder(Config(service="s", hard_max=10, start_throttle=2, batch_bytes=1, batch_wait=60), gate)
    await _record(rec, pool)
    await asyncio.sleep(0.05)
    monkeypatch.setattr(sysevents.random, "random", lambda: 0.99)  # above every probability: dropped
    await _record(rec, pool)
    await _record(rec, pool)
    await _record(rec, pool)  # depth 2 == start: probability (10-2)/(10-2), kept
    assert rec.stats().dropped == 0
    await _record(rec, pool)  # depth 3: probability 7/8, and the draw is above it
    assert rec.stats().dropped == 1
    monkeypatch.setattr(sysevents.random, "random", lambda: 0.0)
    await _record(rec, pool)
    assert rec.stats().dropped == 1
    gate.open.set()
    await rec.close(2.0)


async def test_overload_slow_refuses_before_the_handler(pool):
    gate = Gate()
    rec = Recorder(Config(service="s", hard_max=1, start_throttle=1, overload="slow", slow_wait=0.05,
                          batch_bytes=1, batch_wait=60), gate)
    await _record(rec, pool)
    await asyncio.sleep(0.05)  # the writer holds it: the queue is empty again
    started = await rec.start(PATH, _ctx())  # takes the one slot before its handler
    assert started is not None
    t0 = time.monotonic()
    with pytest.raises(GRPCError) as ei:
        await rec.start(PATH, _ctx())
    assert ei.value.status == Status.RESOURCE_EXHAUSTED
    assert ei.value.message == "the server is overloaded: try again later"
    assert 0.04 <= time.monotonic() - t0 < 1.0
    assert rec.stats().dropped == 1
    # A caller whose deadline ends the wait answers that.
    with pytest.raises(GRPCError) as ei:
        await rec.start(PATH, _ctx().with_timeout(0.0))
    assert ei.value.status == Status.DEADLINE_EXCEEDED
    rec.finish(started[0], 0, "")
    gate.open.set()
    await rec.close(2.0)
    assert rec.stats().written == 2


async def test_slow_waits_for_room(pool):
    gate = Gate()
    rec = Recorder(Config(service="s", hard_max=1, start_throttle=1, overload="slow", slow_wait=1.0,
                          batch_bytes=1, batch_wait=60), gate)
    first = await rec.start(PATH, _ctx())
    assert first is not None
    waiter = asyncio.ensure_future(rec.start(PATH, _ctx()))
    await asyncio.sleep(0.05)
    assert not waiter.done()
    rec.finish(first[0], 0, "")  # queued; the writer takes it and frees the slot
    second = await asyncio.wait_for(waiter, 1.0)
    assert second is not None
    rec.finish(second[0], 0, "")
    gate.open.set()
    await rec.close(2.0)
    assert rec.stats().dropped == 0 and rec.stats().written == 2


async def test_close_drains_and_a_stuck_sink_is_abandoned(pool):
    sink = MemorySink()
    rec = Recorder(Config(service="s", batch_wait=60), sink)
    for _ in range(4):
        await _record(rec, pool)
    assert await rec.close(1.0)
    assert len(_events(sink)) == 4
    # Closed: a call only calls through.
    assert await rec.start(PATH, _ctx()) is None

    class Stuck:
        async def write(self, batch):
            raise ConnectionError("broker down")

    rec = Recorder(Config(service="s", batch_wait=0.01, retry_min=0.01, retry_max=0.02), Stuck())
    for _ in range(3):
        await _record(rec, pool)
    await asyncio.sleep(0.1)
    assert not await rec.close(0.1)
    s = rec.stats()
    assert s.dropped == 3 and s.write_failures >= 1 and s.written == 0


async def test_queues_split_by_type_id(pool):
    sink = MemorySink()
    rec = Recorder(Config(service="s", queues=2, batch_wait=0.01), sink)
    await _record(rec, pool, path="/a.B/C")
    await _record(rec, pool, path="/a.B/D")
    await rec.close(1.0)
    assert sorted(e.type_id for e in _events(sink)) == sorted([type_id("/a.B/C"), type_id("/a.B/D")])
    assert len(rec._writers) == 2


async def test_open_stream_is_off_without_a_dsn_or_when_disabled(caplog):
    caplog.set_level(logging.INFO, "w17_business.sysevents")
    o = await sysevents.open_stream("svc", env={})
    assert o.recorder is None and "no broker DSN" in caplog.text
    o = await sysevents.open_stream("svc", nats_dsn="nats://x:1", env={"W17_SYSEVENTS": "off"})
    assert o.recorder is None and "W17_SYSEVENTS=off" in caplog.text


async def test_open_stream_shares_one_recorder_per_broker():
    closed = []

    class Pub:
        async def dispatch(self, ctx, channel, topic, envelope):
            closed.append((channel, topic))

        async def close(self):
            closed.append("closed")

    async def connect(nats, redis, domain):
        assert (nats, redis, domain) == ("nats://b:4222", "", "notes")
        return Pub()

    a = await sysevents.open_stream("notes-business", nats_dsn="nats://b:4222", domain="notes", env={}, connect=connect)
    b = await sysevents.open_stream("other", nats_dsn="nats://b:4222", domain="notes", env={}, connect=connect)
    assert a.recorder is b.recorder and a.recorder.cfg.origin == "business"
    started = await a.recorder.start(PATH, Context())
    a.recorder.finish(started[0], 0, "")
    await a.close(1.0)
    assert "closed" not in closed, "the first close leaves the shared recorder to the last"
    await b.close(1.0)
    assert closed == [("w17-system", "sysevents.notes-business"), "closed"]


def test_manifest_system_events_section():
    d = json.loads(MANIFEST.read_text())
    m = from_dict(d)
    assert m.system_events is None and m.system_events_service == "notes-business"
    m = from_dict({**d, "system_events": {"service": "notes", "future": 1}})
    assert m.system_events_service == "notes"
    assert from_dict({**d, "system_events": None}).system_events_service == "notes-business"
    assert from_dict({**d, "system_events": {}}).system_events_service == "notes-business"
    with pytest.raises(ManifestError, match="system_events.service"):
        from_dict({**d, "system_events": {"service": 3}})


# --- a served tier ----------------------------------------------------------------


async def test_a_served_tier_records_unary_and_streaming_calls(stack, msg, pool):
    from w17_business.client import ServiceClient

    sink = MemorySink()
    rec = Recorder(Config(service="notes-business", batch_wait=0.02), sink)
    stack.registry.sysevents = rec
    try:
        ctx = Context(outgoing={"traceparent": TP, "x-w17-scope-org_id": "o-1", "authorization": "Bearer x"})
        resp = await stack.client.Inspect(ctx, msg("InspectRequest")())
        with pytest.raises(GRPCError):
            await stack.client.Refuse(Context(), msg("RefuseRequest")())
        client = ServiceClient(stack.bconn, "conformance.v1.NoteService", pool)

        async def reqs():
            for t in ("a", "b", "c"):
                yield msg("CreateNoteRequest")(text=t)

        got = [n.text async for n in client.Relay(Context(), reqs())]
        assert got == ["a", "b", "c"]
        await _until(lambda: len(_events(sink)) >= 3)
    finally:
        stack.registry.sysevents = None
        await rec.close(1.0)
    by = {e.type_id: e for e in _events(sink)}
    ins = by[type_id("/conformance.v1.NoteService/Inspect")]
    assert ins.kind == sysevents.KIND_UNARY and ins.code == 0
    assert ins.trace_id.hex() == "4bf92f3577b34da6a3ce929d0e0e4736"
    assert ins.parent_span_id.hex() == "00f067aa0ba902b7"
    assert msg("InspectResponse").FromString(ins.response) == resp
    assert "authorization" not in ins.metadata and ins.metadata["x-w17-scope-org_id"] == "o-1"
    # Storage saw the call's span as its parent.
    sent = {h.key: tuple(h.values) for h in resp.headers}["traceparent"]
    assert sent == (Trace(ins.trace_id, ins.span_id, b"", 1).traceparent(),)
    ref = by[type_id("/conformance.v1.NoteService/Refuse")]
    assert ref.code == Status.FAILED_PRECONDITION.value and ref.error.startswith("NoteService.Refuse: ")
    assert ref.response == b"" and len(ref.parent_span_id) == 0
    rel = by[type_id("/conformance.v1.NoteService/Relay")]
    assert rel.kind == sysevents.KIND_STREAM and (rel.messages_in, rel.messages_out) == (3, 3)
    assert rel.request == b"" and rel.response == b"" and rel.code == 0


async def test_a_call_cut_off_by_its_deadline_records_it(stack, msg):
    sink = MemorySink()
    rec = Recorder(Config(service="s", batch_wait=0.02), sink)
    stack.registry.sysevents = rec
    try:
        with pytest.raises(GRPCError):
            await stack.client.Sleep(Context().with_timeout(0.1), msg("SleepRequest")(ms=2000))
        await _until(lambda: _events(sink))
    finally:
        stack.registry.sysevents = None
        await rec.close(1.0)
    ev = _events(sink)[0]
    # The server's own deadline (grpc-timeout) and the client's cancel at the
    # same moment race: either ends the call, and the event records which.
    assert ev.code in (Status.DEADLINE_EXCEEDED.value, Status.CANCELLED.value), ev
    if ev.code == Status.DEADLINE_EXCEEDED.value:
        assert ev.error == "context deadline exceeded"


# --- metrics snapshots and outbound calls (round 2d) -------------------------------


def _kind(sink, kind):
    return [e for e in _events(sink) if e.kind == kind]


def test_config_from_env_metrics_and_build(caplog):
    cfg, _ = config_from_env("s", {})
    assert cfg.metrics_interval == sysevents.DEFAULT_METRICS_INTERVAL == 15.0
    assert (cfg.environment, cfg.service_version) == ("", "")
    cfg, _ = config_from_env("s", {"W17_SYSEVENTS_METRICS_INTERVAL": "250ms", "W17_ENV": " staging ",
                                   "W17_SERVICE_VERSION": "v1.2.3"})
    assert cfg.metrics_interval == 0.25 and (cfg.environment, cfg.service_version) == ("staging", "v1.2.3")
    for off in ("off", "0", "false", "no"):
        assert config_from_env("s", {"W17_SYSEVENTS_METRICS_INTERVAL": off})[0].metrics_interval == 0
    caplog.set_level(logging.WARNING, "w17_business.sysevents")
    assert config_from_env("s", {"W17_SYSEVENTS_METRICS_INTERVAL": "soon"})[0].metrics_interval == 15.0
    assert "W17_SYSEVENTS_METRICS_INTERVAL" in caplog.text
    # Config itself has no metrics loop unless asked (Go's zero value).
    assert Config().with_defaults().metrics_interval == 0


async def test_metrics_every_interval_and_at_close(pool):
    from w17_business import metrics

    reg = metrics.Registry()
    sink = MemorySink()
    rec = Recorder(Config(service="metrics-svc", batch_wait=0.01, metrics_interval=0.05, metrics=reg,
                          environment="prod", service_version="v9"), sink)
    rec.start_background()
    await _record(rec, pool)
    await _until(lambda: len(_kind(sink, sysevents.KIND_METRICS)) >= 2)
    n = len(_kind(sink, sysevents.KIND_METRICS))
    assert await rec.close(1.0)
    snaps = _kind(sink, sysevents.KIND_METRICS)
    assert len(snaps) > n, "one more snapshot at close"
    last = snaps[-1]
    assert last.origin == "business" and last.type_id == 0 and last.start_unix_nano > 0
    assert last.metrics.start_unix_nano == reg.start_unix_nano
    by = {(s.name, tuple(sorted(s.attributes.items()))): s for s in last.metrics.series}
    key = (("service", "metrics-svc"),)
    assert by[("w17.sysevents.enqueued", key)].int_value >= 2
    assert by[("w17.sysevents.enqueued", key)].unit == "{event}"
    assert ("w17.sysevents.batches", key) in by
    assert all((b.environment, b.service_version) == ("prod", "v9") for b in sink.batches)


async def test_metrics_are_not_dropped_by_overload(pool, monkeypatch):
    gate = Gate()
    rec = Recorder(Config(service="s", hard_max=4, start_throttle=1, batch_bytes=1, batch_wait=60,
                          metrics_interval=3600), gate)
    rec.start_background()
    await _record(rec, pool)
    await asyncio.sleep(0.02)  # the writer holds it at the gate
    await _record(rec, pool)  # depth 0: admitted
    await _record(rec, pool)  # depth 1, the throttle's start: kept; the band is now past it
    monkeypatch.setattr(sysevents.random, "random", lambda: 0.999)
    await _record(rec, pool)  # sampled out
    assert rec.stats().dropped == 1
    assert rec._record_metrics(), "a snapshot takes a free slot whatever the overload rule says"
    gate.open.set()
    assert await rec.close(2.0)
    assert [e.kind for b in gate.batches for e in b.events].count(sysevents.KIND_METRICS) == 2
    assert rec.stats().written == 5


async def test_outbound_is_a_child_of_the_call_and_carries_its_trace(pool):
    sink = MemorySink()
    rec = Recorder(Config(service="s", batch_wait=0.01), sink)
    restore = sysevents.set_process(rec)
    try:
        p, hctx = await _record(rec, pool, ctx=_ctx(traceparent=TP))
        octx, ob = sysevents.start_outbound(hctx, "quotes", method="GET", url_template="/q/{id}",
                                            server_address="api.example", attrs={"n": 2})
        assert ob is not None and sysevents.outbound_from_context(octx) is ob
        t = sysevents.trace_from_context(octx)
        assert t.trace_id == p.trace.trace_id and t.parent_span_id == p.trace.span_id and t.span_id != p.trace.span_id
        assert octx.outgoing.first("traceparent") == t.traceparent()
        ob.set_attempts(2)
        ob.set_http_status(503)
        ob.note("egress.retry", {"attempt": 1})
        ob.set_attrs({"ok": True})
        ob.end(GRPCError(Status.UNAVAILABLE, "upstream 503"))
        ob.end(None)  # only the first end counts
        await _until(lambda: _kind(sink, sysevents.KIND_CLIENT))
    finally:
        restore()
    await rec.close(1.0)
    [ev] = _kind(sink, sysevents.KIND_CLIENT)
    assert ev.trace_id == p.trace.trace_id and ev.parent_span_id == p.trace.span_id and ev.span_id == t.span_id
    assert ev.code == Status.UNAVAILABLE.value and ev.error == "upstream 503" and ev.origin == "business"
    o = ev.outbound
    assert (o.peer, o.method, o.url_template, o.server_address, o.name) == (
        "quotes", "GET", "/q/{id}", "api.example", "quotes GET /q/{id}")
    assert (o.attempts, o.http_status) == (2, 503)
    assert dict(o.attributes) == {"n": "2", "ok": "true"}
    assert [(n.name, dict(n.attrs)) for n in o.notes] == [("egress.retry", {"attempt": "1"})]
    assert ev.duration_nanos > 0 and ev.start_unix_nano > 0


async def test_outbound_root_and_without_a_recorder():
    ctx = Context()
    restore = sysevents.set_process(None)
    try:
        assert sysevents.start_outbound(ctx, "x") == (ctx, None)
        sink = MemorySink()
        rec = Recorder(Config(service="s", batch_wait=0.01), sink)
        sysevents.set_process(rec)
        octx, ob = sysevents.start_outbound(ctx, "x")
        assert sysevents.trace_from_context(octx).is_root
        ob.end()
        await rec.close(1.0)
        [ev] = _kind(sink, sysevents.KIND_CLIENT)
        assert len(ev.parent_span_id) == 0 and ev.code == 0 and ev.outbound.name == "x"
        # Closed: nothing more is recorded.
        assert sysevents.start_outbound(ctx, "x") == (ctx, None)
    finally:
        restore()


# --- chain (go/lib/sysevents/chain_test.go) -----------------------------------------


async def test_chain_inner_node_records_and_extends(pool):
    # A call made under ["rest"] records it and passes ["rest", "business"]
    # on; its outbound calls are made under the same.
    sink = MemorySink()
    rec = Recorder(Config(service="orders", batch_wait=0.01), sink)
    restore = sysevents.set_process(rec)
    try:
        p, hctx = await _record(rec, pool, ctx=_ctx(**{"w17-origins": "rest"}))
        assert p.chain == ("rest",)
        assert hctx.outgoing.get_all(sysevents.ORIGINS_KEY) == ("rest,business",)
        assert sysevents.chain_from_context(hctx) == ("rest", "business")
        _, ob = sysevents.start_outbound(hctx, "payments", method="POST")
        ob.end()
        await _until(lambda: _kind(sink, sysevents.KIND_CLIENT) and _kind(sink, sysevents.KIND_UNARY))
    finally:
        restore()
    await rec.close(1.0)
    [server] = _kind(sink, sysevents.KIND_UNARY)
    [client] = _kind(sink, sysevents.KIND_CLIENT)
    assert list(server.chain) == ["rest"]
    assert list(client.chain) == ["rest", "business"]
    # Never an event's metadata.
    assert "w17-origins" not in server.metadata


async def test_chain_replaces_an_outgoing_value_and_starts_without_one(pool):
    sink = MemorySink()
    rec = Recorder(Config(service="s", batch_wait=0.01), sink)
    ctx = Context(incoming={"w17-origins": "rest"}, outgoing={"w17-origins": "stale"})
    _, hctx = await _record(rec, pool, ctx=ctx)
    assert hctx.outgoing.get_all("w17-origins") == ("rest,business",)
    # Called with no chain: the event's is empty, the handler's calls carry
    # the recorder's origin.
    p, hctx = await _record(rec, pool, ctx=Context())
    assert p.chain == () and sysevents.chain_from_context(hctx) == ("business",)
    assert hctx.outgoing.first("w17-origins") == "business"
    await rec.close(1.0)
    assert [list(e.chain) for e in _kind(sink, sysevents.KIND_UNARY)] == [["rest"], []]
    # Outside a recorded call there is none.
    assert sysevents.chain_from_context(Context()) == ()


@pytest.mark.parametrize(
    ("value", "want"),
    [
        ("", ()),
        ("rest", ("rest",)),
        ("rest,business", ("rest", "business")),
        ("rest,Bad,storage", ("rest",)),
        ("rest,,storage", ("rest",)),
        ("rest, business", ("rest",)),
        ("a," * 40, ("a",) * sysevents.MAX_CHAIN),
        ("r" + "x" * 32, ()),
    ],
)
def test_chain_incoming_is_bounded(value, want):
    assert sysevents._incoming_chain(Context(incoming={"w17-origins": value}).incoming) == want


def test_chain_first_value_wins_and_a_full_chain_is_not_extended():
    md = Context(incoming=[("w17-origins", "rest"), ("w17-origins", "storage")]).incoming
    assert sysevents._incoming_chain(md) == ("rest",)
    full = ("a",) * sysevents.MAX_CHAIN
    assert sysevents._under(full, "b") == full
    assert sysevents._under(("rest",), "Not-a-token") == ("rest",)
