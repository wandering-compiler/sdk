"""The load reporter: the shared vectors (testdata/loadstat, which Go's
go/lib/loadstat/vectors_test.go reads too), the sampler, the reporter loop,
the boot's start, and live against a real NATS (W17_TEST_NATS_DSN)."""

from __future__ import annotations

import asyncio
import json
import logging
import os
from pathlib import Path

import pytest

from w17_business import loadstat

VECTORS = json.loads((Path(__file__).resolve().parents[2] / "testdata" / "loadstat" / "vectors.json").read_text())


def _sample(d: dict) -> loadstat.Sample:
    return loadstat.Sample(
        service=d["service"], instance=d["instance"], cpu=d["cpu"], memory=d["memory"], disk=d["disk"],
        at_ns=d["at_unix_nano"], connections=d.get("connections", 0.0), active=d.get("active", 0.0),
        replica_lag_s=d.get("replica_lag_s", 0.0))


def test_constants():
    assert VECTORS["env"] == loadstat.ENV_DSN
    assert VECTORS["bucket"] == loadstat.BUCKET
    assert VECTORS["ttl_seconds"] == loadstat.DEFAULT_TTL
    assert VECTORS["interval_seconds"] == loadstat.DEFAULT_INTERVAL
    assert VECTORS["replica_lag_saturated_seconds"] == loadstat.REPLICA_LAG_SATURATED
    assert VECTORS["stream"] == loadstat.STREAM_CONFIG


@pytest.mark.parametrize("case", VECTORS["samples"], ids=lambda c: c["name"])
def test_sample_vectors(case):
    s = _sample(case["sample"])
    assert s.to_json().decode() == case["json"]
    assert loadstat.key(s) == case["key"]
    assert s.pressure() == case["pressure"]
    back = loadstat.Sample.from_json(s.to_json())
    assert back == s


@pytest.mark.parametrize("case", VECTORS["decode"], ids=lambda c: c["name"])
def test_decode_vectors(case):
    got = loadstat.Sample.from_json(case["json"])
    assert got == _sample(case["sample"])
    assert got.pressure() == case["pressure"]


@pytest.mark.parametrize("case", VECTORS["sampler"], ids=lambda c: c["name"])
def test_sampler_vectors(case, tmp_path):
    def write(files):
        for name, body in files.items():
            (tmp_path / name).write_text(body)

    s = loadstat.Sampler(root=str(tmp_path), disk_path=str(tmp_path))
    t0 = 1000 * 10**9
    at = t0
    if "first" in case:
        write(case["first"])
        s.sample(t0)
        at = t0 + case["elapsed_ns"]
    write(case["files"])
    got = s.sample(at)
    if "cpu" in case:
        want = case["cpu"]
    elif "cpu_cpus" in case:
        want = min(case["cpu_cpus"] / loadstat.host_cpus(), 1.0)
    else:
        want = -1
    assert got.cpu == pytest.approx(want, abs=1e-12)
    assert got.memory == pytest.approx(case["memory"], abs=1e-12)
    assert 0 <= got.disk <= 1
    assert got.at_ns == at


def test_sampler_missing_disk_path(tmp_path):
    assert loadstat.Sampler(root=str(tmp_path), disk_path=str(tmp_path / "none")).sample().disk == -1


def test_go_floats():
    for x, want in [(1e21, "1e+21"), (1.5e-7, "1.5e-7"), (1e20, "100000000000000000000"), (-0.0, "-0"),
                    (123.456, "123.456"), (0.000001, "0.000001"), (-2.5e-9, "-2.5e-9")]:
        assert loadstat._go_float(x) == want
    with pytest.raises(ValueError):
        loadstat._go_float(float("nan"))


class FakeStore:
    def __init__(self, fail: int = 0) -> None:
        self.puts: list[loadstat.Sample] = []
        self.fail = fail
        self.closed = False

    async def put(self, s):
        if self.fail:
            self.fail -= 1
            raise ConnectionError("down")
        self.puts.append(s)

    async def close(self):
        self.closed = True


async def test_report_puts_and_logs_a_streak_once(tmp_path, caplog):
    store, stop = FakeStore(fail=3), asyncio.Event()
    caplog.set_level(logging.INFO, logger="w17_business.loadstat")
    task = asyncio.create_task(loadstat.report(store, "shop-business", "h1", loadstat.Sampler(root=str(tmp_path)),
                                               0.02, stop))
    for _ in range(200):
        if len(store.puts) >= 2:
            break
        await asyncio.sleep(0.01)
    stop.set()
    await asyncio.wait_for(task, 1)
    assert len(store.puts) >= 2
    assert all(s.service == "shop-business" and s.instance == "h1" for s in store.puts)
    msgs = [r.getMessage() for r in caplog.records]
    assert sum("is not reported: down" in m for m in msgs) == 1
    assert sum("is reported again" in m for m in msgs) == 1


async def test_start_without_dsn():
    assert loadstat.start("shop-business", {}) is None
    assert loadstat.start("shop-business", {loadstat.ENV_DSN: "  "}) is None
    assert loadstat.start("", {loadstat.ENV_DSN: "nats://127.0.0.1:1"}) is None


@pytest.mark.parametrize("dsn", ["cloudwatch://eu-west-1?namespace=W17/Load/prod", "not a dsn"])
async def test_start_unlinked_scheme_gives_up(dsn, caplog):
    caplog.set_level(logging.INFO, logger="w17_business.loadstat")
    r = loadstat.start("shop-business", {loadstat.ENV_DSN: dsn})
    assert r is not None
    await asyncio.wait_for(asyncio.shield(r._task), 2)
    await r.stop()
    assert any("the load is not reported" in rec.getMessage() for rec in caplog.records)


async def test_start_retries_until_stopped(caplog, monkeypatch):
    monkeypatch.setattr(loadstat, "CONNECT_WAIT", 0.1)
    caplog.set_level(logging.INFO, logger="w17_business.loadstat")
    r = loadstat.start("shop-business", {loadstat.ENV_DSN: "nats://127.0.0.1:1"})
    await asyncio.sleep(0.3)
    assert not r._task.done()
    await asyncio.wait_for(r.stop(), 3)
    assert r._task.done()
    assert sum("retrying" in rec.getMessage() for rec in caplog.records) == 1


@pytest.mark.skipif(not os.environ.get("W17_TEST_NATS_DSN"), reason="W17_TEST_NATS_DSN not set")
async def test_live_report_into_the_bucket():
    import nats

    dsn = os.environ["W17_TEST_NATS_DSN"]
    service = "py-loadstat-test"
    r = loadstat.start(service, {loadstat.ENV_DSN: dsn}, interval=0.2)
    nc = await nats.connect(dsn)
    try:
        kv = None
        got = None
        for _ in range(100):
            try:
                kv = kv or await nc.jetstream().key_value(loadstat.BUCKET)
                e = await kv.get(loadstat.key(loadstat.Sample(service=service, instance=r.instance)))
                got = loadstat.Sample.from_json(e.value)
                break
            except Exception:  # noqa: BLE001
                await asyncio.sleep(0.1)
        assert got is not None, "no sample in the bucket"
        assert got.service == service and got.instance == r.instance
        assert -1 <= got.memory <= 1 and 0 <= got.disk <= 1
    finally:
        await r.stop()
        await nc.close()
