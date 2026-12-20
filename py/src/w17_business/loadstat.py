"""The tier's load, readable by every other w17 service (Go's ``lib/loadstat``).

Every second the tier samples its container's CPU, memory and disk use and
puts the sample in the NATS JetStream key-value bucket ``w17_load`` under
``<service>.<instance>``, where entries live 10 s: the bucket always holds
the live instances' current load and nothing of the gone ones. The Go
binaries' views read it, and the adaptive limits that call a service back off
when its pressure (the busiest of its CPU and memory shares) is saturated.

The runtime starts the reporter at boot when ``W17_LOAD_DSN`` names the store
(``nats://`` or ``tls://``, the stack's NATS on swarm), under the bundle's
name, the instance being the host name (the container's). Unset or empty:
nothing is reported. Every other scheme is a cloud provider's metric service
(``cloudwatch://``, ``gcm://``, ``azmon://``) that only the Go binaries link;
the tier logs that its load is not reported there and runs on.

The encoding, the key, the pressure and the cgroup shares are the shared
vectors' (``testdata/loadstat`` of the SDK repository), byte for byte what Go
writes. A Go business handler gets no view of the other services' load, so
neither does this SDK: there is only the reporter.
"""

from __future__ import annotations

import asyncio
import calendar
import decimal
import json
import logging
import math
import os
import re
import socket
import time
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any, Protocol
from urllib.parse import urlsplit

log = logging.getLogger(__name__)

ENV_DSN = "W17_LOAD_DSN"
"""The store the reporter writes to (a NATS URL); empty: no reports."""

BUCKET = "w17_load"
"""The NATS key-value bucket of the samples."""

DEFAULT_TTL = 10.0
"""Seconds a sample lives: an instance that stopped reporting is gone after it."""

DEFAULT_INTERVAL = 1.0
"""Seconds between two reports."""

REPLICA_LAG_SATURATED = 10.0
"""The replay lag (seconds) a database replica's pressure counts as full."""

STREAM_CONFIG: dict[str, Any] = {
    # What nats.go's CreateOrUpdateKeyValue makes of loadstat's bucket
    # (history 1, TTL 10 s, memory storage), so a bucket this tier creates
    # first is the one the Go binaries open and update unchanged.
    "name": "KV_" + BUCKET,
    "description": "w17: the load of every live instance (loadstat)",
    "subjects": ["$KV." + BUCKET + ".>"],
    "retention": "limits",
    "max_consumers": -1,
    "max_msgs": -1,
    "max_bytes": -1,
    "max_age": int(DEFAULT_TTL * 1e9),
    "max_msgs_per_subject": 1,
    "max_msg_size": -1,
    "discard": "new",
    "storage": "memory",
    "num_replicas": 1,
    "duplicate_window": int(DEFAULT_TTL * 1e9),
    "allow_rollup_hdrs": True,
    "deny_delete": True,
    "allow_direct": True,
}

# JetStream's "stream name already in use": the bucket exists (another
# binary made it), which is all the reporter needs.
_JS_ERR_STREAM_NAME_IN_USE = 10058

_KNOWN_SCHEMES = ("nats", "tls")

CONNECT_WAIT = 2.5
"""Seconds one attempt to reach the broker may take (the client's own
connect timeout and a margin) before the opener pauses and tries again."""


def _clamp(v: float) -> float:
    return 0.0 if v < 0 else 1.0 if v > 1 else v


@dataclass
class Sample:
    """One instance's load at one moment. Every share is a fraction in
    [0, 1]; a negative one is unknown (no cgroup limit to measure against).

    ``connections``, ``active`` and ``replica_lag_s`` are a database's sample
    (a Go storage binary reports its Postgres on swarm); 0 is "not a database
    sample" and is left out of the JSON."""

    service: str = ""
    instance: str = ""
    cpu: float = -1.0
    memory: float = -1.0
    disk: float = -1.0
    at_ns: int = 0
    connections: float = 0.0
    active: float = 0.0
    replica_lag_s: float = 0.0

    def pressure(self) -> float:
        """The busiest known share of CPU, memory, a database's connections
        and its replica lag (over REPLICA_LAG_SATURATED); -1 when none is
        known. Disk is reported but not counted: in a container it is the
        host's root filesystem."""
        p = max(-1.0, self.cpu, self.memory)
        if self.connections > 0 and self.connections > p:
            p = self.connections
        if self.replica_lag_s > 0:
            p = max(p, _clamp(self.replica_lag_s / REPLICA_LAG_SATURATED))
        return p

    def to_json(self) -> bytes:
        """The sample as Go's ``json.Marshal`` writes it, byte for byte."""
        parts = [
            '"service":' + _go_string(self.service),
            '"instance":' + _go_string(self.instance),
            '"cpu":' + _go_float(self.cpu),
            '"memory":' + _go_float(self.memory),
            '"disk":' + _go_float(self.disk),
            '"at":"' + _rfc3339_nano(self.at_ns) + '"',
        ]
        for name, v in (("connections", self.connections), ("active", self.active),
                        ("replica_lag_s", self.replica_lag_s)):
            if v != 0:
                parts.append(f'"{name}":' + _go_float(v))
        return ("{" + ",".join(parts) + "}").encode()

    @classmethod
    def from_json(cls, data: bytes | str) -> Sample:
        """A sample another binary wrote (unknown fields ignored)."""
        d = json.loads(data)
        if not isinstance(d, dict):
            raise ValueError("loadstat: a sample is a JSON object")

        def num(k: str) -> float:
            v = d.get(k, 0)
            if isinstance(v, bool) or not isinstance(v, (int, float)):
                raise ValueError(f"loadstat: sample field {k} is not a number")
            return float(v)

        return cls(
            service=str(d.get("service", "")), instance=str(d.get("instance", "")),
            cpu=num("cpu"), memory=num("memory"), disk=num("disk"),
            at_ns=_parse_rfc3339(d["at"]) if "at" in d else 0,
            connections=num("connections"), active=num("active"), replica_lag_s=num("replica_lag_s"),
        )


_KEY_UNSAFE = re.compile(r"[^-_=a-zA-Z0-9]")


def key(s: Sample) -> str:
    """``<service>.<instance>``, each part reduced to what a key allows (one
    ``_`` per other character)."""
    return _KEY_UNSAFE.sub("_", s.service) + "." + _KEY_UNSAFE.sub("_", s.instance)


# --- Go's JSON ---------------------------------------------------------------


def _go_float(x: float) -> str:
    """A float64 as encoding/json writes it: the shortest digits, positional
    unless the magnitude is below 1e-6 or from 1e21, an exponent then
    (``5e-7``, ``1e+21``)."""
    if math.isnan(x) or math.isinf(x):
        raise ValueError(f"loadstat: unsupported value {x!r}")
    if x == 0:
        return "-0" if math.copysign(1.0, x) < 0 else "0"
    r = repr(float(x))
    a = abs(x)
    if a < 1e-6 or a >= 1e21:
        mant, _, exp = r.partition("e")
        if mant.endswith(".0"):
            mant = mant[:-2]
        sign, digits = exp[0], exp[1:].lstrip("0") or "0"
        return f"{mant}e{sign}{digits}"
    s = format(decimal.Decimal(r), "f")
    if "." in s:
        s = s.rstrip("0").rstrip(".")
    return s


_GO_ESCAPES = {"<": "\\u003c", ">": "\\u003e", "&": "\\u0026", chr(0x2028): "\\u2028", chr(0x2029): "\\u2029"}


def _go_string(s: str) -> str:
    """A string as encoding/json writes it: HTML characters and the JavaScript
    line separators escaped."""
    out = json.dumps(s, ensure_ascii=False)
    for c, e in _GO_ESCAPES.items():
        out = out.replace(c, e)
    return out


def _rfc3339_nano(ns: int) -> str:
    """time.RFC3339Nano in UTC: the fraction's trailing zeros dropped."""
    sec, frac = divmod(ns, 1_000_000_000)
    out = time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(sec))
    if frac:
        out += "." + f"{frac:09d}".rstrip("0")
    return out + "Z"


_RFC3339 = re.compile(r"^(\d{4})-(\d\d)-(\d\d)[Tt](\d\d):(\d\d):(\d\d)(?:\.(\d{1,9}))?(?:([Zz])|([+-])(\d\d):(\d\d))$")


def _parse_rfc3339(s: Any) -> int:
    m = _RFC3339.match(s) if isinstance(s, str) else None
    if m is None:
        raise ValueError(f"loadstat: sample time {s!r} is not RFC 3339")
    y, mo, d, h, mi, se = (int(m.group(i)) for i in range(1, 7))
    sec = calendar.timegm((y, mo, d, h, mi, se, 0, 0, 0))
    if m.group(9):
        off = (int(m.group(10)) * 60 + int(m.group(11))) * 60
        sec -= off if m.group(9) == "+" else -off
    frac = int((m.group(7) or "0").ljust(9, "0"))
    return sec * 1_000_000_000 + frac


# --- the sampler -------------------------------------------------------------


def _read_int(path: str) -> int | None:
    """A cgroup file holding one integer; "max" (no limit) is None."""
    try:
        with open(path) as f:
            v = f.read().strip()
    except OSError:
        return None
    if v == "max":
        return None
    try:
        return int(v)
    except ValueError:
        return None


def _cpu_usage_ns(root: str) -> int | None:
    """The cgroup's total CPU time (cpu.stat usage_usec), in nanoseconds."""
    try:
        with open(root + "/cpu.stat") as f:
            lines = f.read().splitlines()
    except OSError:
        return None
    for line in lines:
        k, sep, v = line.partition(" ")
        if sep and k == "usage_usec":
            try:
                return int(v.strip()) * 1000
            except ValueError:
                return None
    return None


def host_cpus() -> int:
    """The CPUs this process may run on (Go's runtime.NumCPU)."""
    try:
        return len(os.sched_getaffinity(0)) or 1
    except (AttributeError, OSError):
        return os.cpu_count() or 1


def _cpu_capacity(root: str) -> float:
    """How many CPUs the cgroup may use: its quota (cpu.max "<quota>
    <period>"), else the CPUs the process may run on."""
    try:
        with open(root + "/cpu.max") as f:
            fields = f.read().split()
        if len(fields) == 2 and fields[0] != "max":
            q, p = float(fields[0]), float(fields[1])
            if q > 0 and p > 0:
                return q / p
    except (OSError, ValueError):
        pass
    return float(host_cpus())


class Sampler:
    """Measures this process's container: CPU against its cgroup quota (or
    the host's CPUs), memory against its cgroup limit, disk use of one
    path's filesystem. The first sample reports CPU unknown: a share needs
    two readings."""

    def __init__(self, root: str = "/sys/fs/cgroup", disk_path: str = "/") -> None:
        self.root = root
        self.disk_path = disk_path
        self._last_usage = 0
        self._last_at: int | None = None

    def sample(self, now_ns: int | None = None) -> Sample:
        """Measure now (``now_ns``: the sample's time and the CPU share's
        clock; default the wall clock for the one, the monotonic for the
        other)."""
        at = time.time_ns() if now_ns is None else now_ns
        clock = time.monotonic_ns() if now_ns is None else now_ns
        out = Sample(at_ns=at)
        usage = _cpu_usage_ns(self.root)
        if usage is not None:
            if self._last_at is not None:
                elapsed = clock - self._last_at
                if elapsed > 0:
                    out.cpu = _clamp((usage - self._last_usage) / elapsed / _cpu_capacity(self.root))
            self._last_usage, self._last_at = usage, clock
        cur = _read_int(self.root + "/memory.current")
        if cur is not None:
            limit = _read_int(self.root + "/memory.max")
            if limit is not None and limit > 0:
                out.memory = _clamp(cur / limit)
        try:
            st = os.statvfs(self.disk_path)
            if st.f_blocks > 0:
                out.disk = _clamp((st.f_blocks - st.f_bfree) / st.f_blocks)
        except OSError:
            pass
        return out


# --- the store ---------------------------------------------------------------


class Store(Protocol):
    async def put(self, s: Sample) -> None: ...

    async def close(self) -> None: ...


class StoreDSNError(ValueError):
    """A DSN no store of this SDK accepts: not retried."""


class NatsStore:
    """The JetStream key-value bucket: one key per instance, its latest
    sample the value."""

    def __init__(self, nc: Any) -> None:
        self._nc = nc
        self._js = nc.jetstream()
        self._ensure = False

    @classmethod
    async def open(cls, dsn: str, *, timeout: float = 5.0) -> NatsStore:
        """Connect to dsn and create the bucket when it is missing."""
        import nats

        async def quiet(e: Exception) -> None:
            # A broker that is down shows as a failed put (logged once per
            # streak by report), not as a traceback per reconnect attempt.
            log.debug("loadstat: nats: %s", _errtext(e))

        # The client retries a first connection for ever when reconnects are
        # unlimited: bounded here, so the opener's own pause and its one log
        # line apply (Go's nats.Connect fails at once).
        nc = await asyncio.wait_for(
            nats.connect(dsn, name="w17-loadstat", allow_reconnect=True, max_reconnect_attempts=-1,
                         connect_timeout=2, error_cb=quiet),
            CONNECT_WAIT)
        store = cls(nc)
        try:
            await store.ensure_bucket(timeout)
        except BaseException:
            await nc.close()
            raise
        return store

    async def ensure_bucket(self, timeout: float = 5.0) -> None:
        msg = await self._nc.request("$JS.API.STREAM.CREATE." + STREAM_CONFIG["name"],
                                     json.dumps(STREAM_CONFIG).encode(), timeout=timeout)
        resp = json.loads(msg.data)
        err = resp.get("error") if isinstance(resp, dict) else None
        if err and err.get("err_code") != _JS_ERR_STREAM_NAME_IN_USE:
            raise RuntimeError(f"loadstat: bucket {BUCKET}: {err.get('description') or err}")

    async def put(self, s: Sample) -> None:
        """Store s under its instance's key. After a failed put the bucket is
        made again first: a NATS restarted loses its memory streams."""
        if self._ensure:
            await self.ensure_bucket()
            self._ensure = False
        try:
            await self._js.publish(f"$KV.{BUCKET}.{key(s)}", s.to_json())
        except BaseException:
            self._ensure = True
            raise

    async def close(self) -> None:
        try:
            await self._nc.close()
        except Exception:  # noqa: BLE001
            pass


async def open_store(dsn: str) -> Store:
    """The store dsn names: ``nats://`` (or ``tls://``) the JetStream bucket.
    A DSN of another scheme, or none, raises StoreDSNError."""
    scheme = urlsplit(dsn.strip()).scheme.lower()
    if not scheme:
        raise StoreDSNError(f"loadstat: {ENV_DSN} is not a store DSN (scheme://…)")
    if scheme not in _KNOWN_SCHEMES:
        raise StoreDSNError(f"loadstat: {ENV_DSN} scheme {scheme!r} is not linked into this binary "
                            f"(known: {', '.join(_KNOWN_SCHEMES)}); a cloud provider's metric service "
                            "is reported to by the Go binaries only")
    return await NatsStore.open(dsn.strip())


# --- the reporter ------------------------------------------------------------


def _errtext(e: BaseException) -> str:
    return str(e) or type(e).__name__


async def report(store: Store, service: str, instance: str, sampler: Sampler | None = None,
                 interval: float = DEFAULT_INTERVAL, stop: asyncio.Event | None = None) -> None:
    """Sample every interval and put the sample in store until stop is set
    (or the task is cancelled). A failed put is logged once per streak, not
    per tick."""
    if interval <= 0:
        interval = DEFAULT_INTERVAL
    sampler = sampler or Sampler()
    stop = stop or asyncio.Event()
    loop = asyncio.get_running_loop()
    failing = False
    next_at = loop.time()
    while True:
        s = sampler.sample()
        s.service, s.instance = service, instance
        err: Exception | None = None
        try:
            await asyncio.wait_for(store.put(s), interval)
        except Exception as e:  # noqa: BLE001
            err = e
        if err is not None and not failing and not stop.is_set():
            log.warning("loadstat: %s/%s: the load is not reported: %s", service, instance, _errtext(err))
            failing = True
        elif err is None and failing:
            log.info("loadstat: %s/%s: the load is reported again", service, instance)
            failing = False
        next_at += interval
        now = loop.time()
        if next_at < now:  # a slow put: the missed ticks are dropped, as a Go ticker drops them
            next_at = now
        try:
            await asyncio.wait_for(stop.wait(), next_at - now)
            return
        except TimeoutError:
            pass


async def _open_retrying(service: str, dsn: str, stop: asyncio.Event) -> Store | None:
    """Open dsn's store, retrying with a growing pause (1 s to 30 s) until it
    opens or stop is set (None then). A DSN no store accepts is not retried."""
    pause, logged = 1.0, False
    while True:
        try:
            store = await open_store(dsn)
            if logged:
                log.info("loadstat: %s: the load is reported", service)
            return store
        except StoreDSNError as e:
            log.warning("loadstat: %s: the load is not reported: %s", service, e)
            return None
        except Exception as e:  # noqa: BLE001
            if not logged:
                log.warning("loadstat: %s: the load is not reported yet (retrying): %s", service, _errtext(e))
                logged = True
        try:
            await asyncio.wait_for(stop.wait(), pause)
            return None
        except TimeoutError:
            pass
        pause = min(pause * 2, 30.0)


def instance_name() -> str:
    """The host name: the container's, on every target (Go's os.Hostname)."""
    try:
        with open("/proc/sys/kernel/hostname") as f:
            if name := f.read().strip():
                return name
    except OSError:
        pass
    return socket.gethostname()


class Reporter:
    """The running reporter; ``stop`` ends it and closes its store."""

    def __init__(self, service: str, dsn: str, instance: str, interval: float) -> None:
        self.service, self.instance = service, instance
        self._stop = asyncio.Event()
        self._task = asyncio.get_running_loop().create_task(self._run(dsn, interval), name="w17-loadstat")

    async def _run(self, dsn: str, interval: float) -> None:
        store = await _open_retrying(self.service, dsn, self._stop)
        if store is None:
            return
        try:
            await report(store, self.service, self.instance, Sampler(), interval, self._stop)
        finally:
            await store.close()

    async def stop(self, timeout: float = 2.0) -> None:
        self._stop.set()
        try:
            await asyncio.wait_for(asyncio.shield(self._task), timeout)
        except TimeoutError:
            self._task.cancel()
            try:
                await self._task
            except BaseException:  # noqa: BLE001
                pass
        except BaseException:  # noqa: BLE001
            pass


def start(service: str, environ: Mapping[str, str] | None = None, *,
          interval: float = DEFAULT_INTERVAL) -> Reporter | None:
    """Report this process's load as service when ``W17_LOAD_DSN`` names a
    store (Go's ``loadstat.Start``); None, and nothing started, without one.
    Called from a running event loop."""
    env = os.environ if environ is None else environ
    dsn = (env.get(ENV_DSN) or "").strip()
    if not dsn or not service:
        return None
    return Reporter(service, dsn, instance_name(), interval)
