"""The in-process metrics registry (go/lib/metrics is the reference)."""

import math

from w17_business import metrics
from w17_business.descriptors import default_pool


def _series(r, name, attrs):
    for s in r.snapshot().series:
        if s.name == name and s.attributes == attrs:
            return s
    raise AssertionError(f"no series {name}{attrs}")


def test_counter_sums_per_attribute_set_whatever_their_order():
    r = metrics.Registry()
    c = r.counter("w17.test.calls", "{call}", "Calls.")
    bound = c.bind({"route": "a"})
    for _ in range(10):
        bound.add(1)
        c.add(2, {"route": "b", "method": "GET"})
        c.add(1, {"method": "GET", "route": "b"})
    assert _series(r, "w17.test.calls", {"route": "a"}).int_value == 10
    assert _series(r, "w17.test.calls", {"route": "b", "method": "GET"}).int_value == 30
    c.add(-5, {"route": "a"})
    assert bound.value == 10, "a negative add is ignored"


def test_histogram_buckets_sum_count():
    r = metrics.Registry()
    h = r.histogram("w17.test.wait", "s", "Wait.", [0.1, 1, 10])
    for v in (0.05, 0.1, 0.5, 1, 5, 10, 11, math.nan):
        h.record(v, {"k": "v"})
    s = _series(r, "w17.test.wait", {"k": "v"})
    assert (s.kind, s.unit, s.description) == (metrics.KIND_HISTOGRAM, "s", "Wait.")
    # le 0.1: 0.05, 0.1; le 1: 0.5, 1; le 10: 5, 10; +Inf: 11; NaN ignored.
    assert s.histogram.bucket_counts == [2, 2, 2, 1] and s.histogram.count == 7
    assert s.histogram.sum == 0.05 + 0.1 + 0.5 + 1 + 5 + 10 + 11
    assert r.histogram("w17.test.default", "", "").desc.bounds == metrics.DEFAULT_BOUNDS
    assert metrics.DURATION_BOUNDS == (0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.25, 0.5, 0.75, 1, 2.5, 5, 7.5, 10)


def test_gauge_last_value_wins():
    r = metrics.Registry()
    g = r.gauge("w17.test.depth", "{item}", "Depth.")
    g.set(5)
    g.set(3)
    assert _series(r, "w17.test.depth", {}).int_value == 3


def test_same_name_is_the_same_instrument_and_a_clash_is_not_reported():
    r = metrics.Registry()
    a = r.counter("x", "", "")
    assert r.counter("x", "", "") is a
    g = r.gauge("x", "", "")  # another kind under the name: kept, never reported
    g.set(9)
    a.add(1)
    assert [(s.kind, s.int_value) for s in r.snapshot().series] == [(metrics.KIND_COUNTER, 1)]


def test_snapshot_is_cumulative_and_encodes_as_the_proto():
    r = metrics.Registry()
    c = r.counter("w17.test.n", "{n}", "N.")
    h = r.histogram("w17.test.h", "s", "H.", metrics.DURATION_BOUNDS)
    c.add(2, {"service": "s"})
    first = r.snapshot()
    c.add(3, {"service": "s"})
    h.record(0.2)
    second = r.snapshot()
    assert first.start_unix_nano == second.start_unix_nano == r.start_unix_nano
    assert second.time_unix_nano >= first.time_unix_nano
    pb = second.to_proto(default_pool().message("w17.sysevents.MetricsSnapshot"))
    by = {s.name: s for s in pb.series}
    assert by["w17.test.n"].int_value == 5 and dict(by["w17.test.n"].attributes) == {"service": "s"}
    assert by["w17.test.n"].kind == metrics.KIND_COUNTER and by["w17.test.n"].unit == "{n}"
    hd = by["w17.test.h"].histogram
    assert list(hd.bounds) == list(metrics.DURATION_BOUNDS) and hd.count == 1 and hd.sum == 0.2
    assert list(hd.bucket_counts)[6] == 1 and len(hd.bucket_counts) == len(metrics.DURATION_BOUNDS) + 1


def test_mirror_takes_every_measurement_of_existing_and_later_instruments():
    r = metrics.Registry()
    seen = []

    class M:
        def counter(self, d):
            return lambda n, a: seen.append((d.name, d.scope, n, dict(a)))

        def histogram(self, d):
            return lambda v, a: seen.append((d.name, d.scope, v, dict(a)))

        def gauge(self, d):
            return None

    c = r.counter("c", "", "", scope="sc")
    r.set_mirror(M())
    c.add(1, {"k": "v"})
    r.histogram("h", "", "").record(0.5)
    r.gauge("g", "", "").set(1)
    assert seen == [("c", "sc", 1, {"k": "v"}), ("h", "", 0.5, {})]
    r.set_mirror(None)
    c.add(1)
    assert len(seen) == 2
