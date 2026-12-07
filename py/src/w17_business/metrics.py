"""In-process metrics: counters, histograms and gauges, with no telemetry SDK.

The Python counterpart of sdk/go's ``go/lib/metrics``. The SDK records into
the process registry ``DEFAULT``; the system-event recorder turns a
``Registry.snapshot()`` into one ``KIND_METRICS`` event every
``W17_SYSEVENTS_METRICS_INTERVAL`` (and once more at the drain), and the
domain's telemetry subscriber exports what the snapshots say (OTLP,
Prometheus). Values are cumulative since the registry started: a lost or
repeated snapshot does not corrupt a total.

A tier generated before w17 0.3 still exports through OpenTelemetry: its
observability setup mirrors every measurement onto the OTel meter through
``Registry.set_mirror``; this module never imports OpenTelemetry.

The tier runs on one event loop, so an instrument is a plain dict of series:
no lock is taken on the request path.
"""

from __future__ import annotations

import bisect
import math
import time
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field
from typing import Any, Protocol

__all__ = [
    "DEFAULT",
    "DEFAULT_BOUNDS",
    "DURATION_BOUNDS",
    "KIND_COUNTER",
    "KIND_HISTOGRAM",
    "KIND_GAUGE",
    "Desc",
    "Mirror",
    "Registry",
    "Counter",
    "Histogram",
    "Gauge",
    "Series",
    "HistogramData",
]

#: Bounds a histogram is created with when none are given: OpenTelemetry's
#: default explicit bucket boundaries (Go: metrics.DefaultBounds).
DEFAULT_BOUNDS: tuple[float, ...] = (0, 5, 10, 25, 50, 75, 100, 250, 500, 750, 1000, 2500, 5000, 7500, 10000)

#: Bucket boundaries for durations in seconds, 5 ms … 10 s (Go: metrics.DurationBounds).
DURATION_BOUNDS: tuple[float, ...] = (0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.25, 0.5, 0.75, 1, 2.5, 5, 7.5, 10)

# w17.sysevents.MetricKind
KIND_COUNTER = 1
KIND_HISTOGRAM = 2
KIND_GAUGE = 3

Attrs = Mapping[str, str]


@dataclass(frozen=True)
class Desc:
    """An instrument's description. ``scope`` is the instrumentation scope a
    mirror records it under; ``integer`` marks a histogram of whole numbers."""

    name: str
    unit: str
    description: str
    kind: int
    scope: str = ""
    bounds: tuple[float, ...] = ()
    integer: bool = False


class Mirror(Protocol):
    """Takes every measurement as it is made, besides the registry (an
    OpenTelemetry bridge). Each method is called once per instrument and
    returns the function that records its measurements; None records nothing."""

    def counter(self, d: Desc) -> Callable[[int, Attrs], None] | None: ...

    def histogram(self, d: Desc) -> Callable[[float, Attrs], None] | None: ...

    def gauge(self, d: Desc) -> Callable[[int, Attrs], None] | None: ...


@dataclass
class HistogramData:
    bounds: tuple[float, ...]
    bucket_counts: list[int]
    sum: float
    count: int


@dataclass
class Series:
    """One instrument at one attribute set, as a snapshot reports it."""

    name: str
    unit: str
    description: str
    kind: int
    attributes: dict[str, str]
    int_value: int = 0
    histogram: HistogramData | None = None


@dataclass
class Snapshot:
    """Every series' cumulative value at ``time_unix_nano`` since ``start_unix_nano``."""

    start_unix_nano: int
    time_unix_nano: int
    series: list[Series] = field(default_factory=list)

    def to_proto(self, cls: Any) -> Any:
        """The snapshot as ``w17.sysevents.MetricsSnapshot`` (``cls`` is its message class)."""
        return self.fill(cls())

    def fill(self, m: Any) -> Any:
        """Fill the ``w17.sysevents.MetricsSnapshot`` message ``m``; returns it."""
        m.start_unix_nano = self.start_unix_nano
        m.time_unix_nano = self.time_unix_nano
        for s in self.series:
            ps = m.series.add(name=s.name, unit=s.unit, description=s.description, kind=s.kind)
            ps.attributes.update(s.attributes)
            if s.histogram is not None:
                h = s.histogram
                ps.histogram.bounds.extend(h.bounds)
                ps.histogram.bucket_counts.extend(h.bucket_counts)
                ps.histogram.sum = h.sum
                ps.histogram.count = h.count
            else:
                ps.int_value = s.int_value
        return m


def _key(attrs: Attrs | None) -> tuple[tuple[str, str], ...]:
    if not attrs:
        return ()
    return tuple(sorted((str(k), str(v)) for k, v in attrs.items()))


class _Instrument:
    def __init__(self, d: Desc) -> None:
        self.desc = d
        self._mirror: Callable[..., None] | None = None

    def _set_mirror(self, m: Mirror | None) -> None:
        raise NotImplementedError

    def _series(self) -> Iterable[Series]:
        raise NotImplementedError


class BoundCounter:
    """A Counter at one attribute set."""

    __slots__ = ("_c", "attrs", "value")

    def __init__(self, c: Counter, attrs: dict[str, str]) -> None:
        self._c = c
        self.attrs = attrs
        self.value = 0

    def add(self, n: int) -> None:
        """Add ``n`` (≥ 0; a negative ``n`` is ignored)."""
        if n < 0:
            return
        self.value += n
        if self._c._mirror is not None:
            self._c._mirror(n, self.attrs)


class Counter(_Instrument):
    """A monotonic sum."""

    def __init__(self, d: Desc) -> None:
        super().__init__(d)
        self._by: dict[tuple, BoundCounter] = {}

    def bind(self, attrs: Attrs | None = None) -> BoundCounter:
        k = _key(attrs)
        b = self._by.get(k)
        if b is None:
            b = self._by[k] = BoundCounter(self, dict(k))
        return b

    def add(self, n: int, attrs: Attrs | None = None) -> None:
        self.bind(attrs).add(n)

    def _set_mirror(self, m: Mirror | None) -> None:
        self._mirror = m.counter(self.desc) if m is not None else None

    def _series(self) -> Iterable[Series]:
        d = self.desc
        for b in list(self._by.values()):
            yield Series(d.name, d.unit, d.description, KIND_COUNTER, dict(b.attrs), int_value=b.value)


class BoundHistogram:
    """A Histogram at one attribute set."""

    __slots__ = ("_h", "attrs", "buckets", "sum")

    def __init__(self, h: Histogram, attrs: dict[str, str]) -> None:
        self._h = h
        self.attrs = attrs
        self.buckets = [0] * (len(h.desc.bounds) + 1)
        self.sum = 0.0

    @property
    def count(self) -> int:
        return sum(self.buckets)

    def record(self, v: float) -> None:
        """Record ``v``; NaN is ignored. A value lands in the first bucket
        whose upper bound is ≥ it (Prometheus' and OTel's "le" buckets)."""
        if math.isnan(v):
            return
        self.buckets[bisect.bisect_left(self._h.desc.bounds, v)] += 1
        self.sum += v
        if self._h._mirror is not None:
            self._h._mirror(v, self.attrs)


class Histogram(_Instrument):
    """A distribution over explicit buckets."""

    def __init__(self, d: Desc) -> None:
        super().__init__(d)
        self._by: dict[tuple, BoundHistogram] = {}

    def bind(self, attrs: Attrs | None = None) -> BoundHistogram:
        k = _key(attrs)
        b = self._by.get(k)
        if b is None:
            b = self._by[k] = BoundHistogram(self, dict(k))
        return b

    def record(self, v: float, attrs: Attrs | None = None) -> None:
        self.bind(attrs).record(v)

    def _set_mirror(self, m: Mirror | None) -> None:
        self._mirror = m.histogram(self.desc) if m is not None else None

    def _series(self) -> Iterable[Series]:
        d = self.desc
        for b in list(self._by.values()):
            counts = list(b.buckets)
            yield Series(d.name, d.unit, d.description, KIND_HISTOGRAM, dict(b.attrs),
                         histogram=HistogramData(d.bounds, counts, b.sum, sum(counts)))


class BoundGauge:
    """A Gauge at one attribute set."""

    __slots__ = ("_g", "attrs", "value")

    def __init__(self, g: Gauge, attrs: dict[str, str]) -> None:
        self._g = g
        self.attrs = attrs
        self.value = 0

    def set(self, v: int) -> None:
        self.value = v
        if self._g._mirror is not None:
            self._g._mirror(v, self.attrs)


class Gauge(_Instrument):
    """The last value set."""

    def __init__(self, d: Desc) -> None:
        super().__init__(d)
        self._by: dict[tuple, BoundGauge] = {}

    def bind(self, attrs: Attrs | None = None) -> BoundGauge:
        k = _key(attrs)
        b = self._by.get(k)
        if b is None:
            b = self._by[k] = BoundGauge(self, dict(k))
        return b

    def set(self, v: int, attrs: Attrs | None = None) -> None:
        self.bind(attrs).set(v)

    def _set_mirror(self, m: Mirror | None) -> None:
        self._mirror = m.gauge(self.desc) if m is not None else None

    def _series(self) -> Iterable[Series]:
        d = self.desc
        for b in list(self._by.values()):
            yield Series(d.name, d.unit, d.description, KIND_GAUGE, dict(b.attrs), int_value=b.value)


class Registry:
    """A set of instruments, started now."""

    def __init__(self) -> None:
        self.start_unix_nano = time.time_ns()
        self._insts: list[_Instrument] = []
        self._by_name: dict[str, _Instrument] = {}
        self._mirror: Mirror | None = None

    def set_mirror(self, m: Mirror | None) -> None:
        """Make ``m`` take every measurement from now on, of every instrument,
        existing or created later; None stops mirroring."""
        self._mirror = m
        for i in self._insts:
            i._set_mirror(m)

    def _register(self, cls: type, d: Desc) -> Any:
        i = self._by_name.get(d.name)
        if i is not None:
            if type(i) is cls:
                return i
            # Another kind under the name: a fresh, unregistered instrument
            # (kept, never reported), so a clash never breaks a tier.
            return cls(d)
        i = cls(d)
        self._by_name[d.name] = i
        self._insts.append(i)
        if self._mirror is not None:
            i._set_mirror(self._mirror)
        return i

    def counter(self, name: str, unit: str, description: str, *, scope: str = "") -> Counter:
        """The monotonic counter ``name``, created on first use."""
        return self._register(Counter, Desc(name, unit, description, KIND_COUNTER, scope=scope))

    def histogram(self, name: str, unit: str, description: str, bounds: Iterable[float] | None = None, *,
                  scope: str = "", integer: bool = False) -> Histogram:
        """The histogram ``name``, created on first use with ``bounds`` (None →
        ``DEFAULT_BOUNDS``; ascending)."""
        b = tuple(float(x) for x in bounds) if bounds else DEFAULT_BOUNDS
        return self._register(Histogram, Desc(name, unit, description, KIND_HISTOGRAM, scope=scope, bounds=b,
                                              integer=integer))

    def gauge(self, name: str, unit: str, description: str, *, scope: str = "") -> Gauge:
        """The gauge ``name``, created on first use: the last value set per series."""
        return self._register(Gauge, Desc(name, unit, description, KIND_GAUGE, scope=scope))

    def snapshot(self) -> Snapshot:
        """Every series' cumulative value now."""
        s = Snapshot(self.start_unix_nano, time.time_ns())
        for i in list(self._insts):
            s.series.extend(i._series())
        return s


#: The process registry.
DEFAULT = Registry()
