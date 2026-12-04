"""Where telemetry goes: w17's own W17_OTEL_ENDPOINT or the standard
OTEL_EXPORTER_OTLP_* a cloud's agent injects, and traces plus pushed metrics
over OTLP/HTTP end to end."""

import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

from w17_business import observability
from w17_business.observability import OTLPSink, resolve_otlp, signal_off


@pytest.mark.parametrize(
    "env, want",
    [
        ({}, OTLPSink()),
        # The branded endpoint wins over anything standard.
        (
            {"W17_OTEL_ENDPOINT": "otel:4317", "OTEL_EXPORTER_OTLP_ENDPOINT": "https://cloud:4318"},
            OTLPSink(endpoint="otel:4317"),
        ),
        # A host:port standard endpoint is the branded shape, as it always was.
        ({"OTEL_EXPORTER_OTLP_ENDPOINT": "collector:4317"}, OTLPSink(endpoint="collector:4317")),
        # A URL is the standard shape; the protocol defaults to http/protobuf.
        ({"OTEL_EXPORTER_OTLP_ENDPOINT": "https://cloud:4318"}, OTLPSink(protocol="http/protobuf")),
        (
            {"OTEL_EXPORTER_OTLP_ENDPOINT": "http://cloud:4318", "OTEL_EXPORTER_OTLP_PROTOCOL": "http/protobuf"},
            OTLPSink(protocol="http/protobuf"),
        ),
        (
            {"OTEL_EXPORTER_OTLP_ENDPOINT": "https://cloud:4317", "OTEL_EXPORTER_OTLP_PROTOCOL": "grpc"},
            OTLPSink(protocol="grpc"),
        ),
        # A per-signal endpoint alone is the standard shape too.
        ({"OTEL_EXPORTER_OTLP_TRACES_ENDPOINT": "https://cloud/v1/traces"}, OTLPSink(protocol="http/protobuf")),
        ({"OTEL_EXPORTER_OTLP_METRICS_ENDPOINT": "cloud:4317"}, OTLPSink(protocol="http/protobuf")),
        # A protocol without an endpoint sends nothing.
        ({"OTEL_EXPORTER_OTLP_PROTOCOL": "grpc"}, OTLPSink()),
    ],
)
def test_resolve_otlp(env, want):
    got = resolve_otlp(env)
    assert got == want
    assert got.on == bool(want.endpoint or want.protocol)


def test_resolve_otlp_refuses_http_json():
    with pytest.raises(ValueError, match=r"OTEL_EXPORTER_OTLP_PROTOCOL='http/json'.*grpc.*http/protobuf"):
        resolve_otlp({"OTEL_EXPORTER_OTLP_ENDPOINT": "https://cloud:4318", "OTEL_EXPORTER_OTLP_PROTOCOL": "http/json"})
    with pytest.raises(ValueError, match="http/json"):
        observability.init("svc", environ={"OTEL_EXPORTER_OTLP_ENDPOINT": "https://cloud:4318", "OTEL_EXPORTER_OTLP_PROTOCOL": "http/json"})


def test_signal_off():
    assert signal_off({"OTEL_METRICS_EXPORTER": " None "}, "METRICS")
    assert not signal_off({"OTEL_METRICS_EXPORTER": "otlp"}, "METRICS")
    assert not signal_off({}, "TRACES")


class _Collector:
    """A local HTTP server standing in for an OTLP/HTTP collector."""

    def __init__(self):
        self.posts: list[tuple[str, dict[str, str]]] = []
        posts = self.posts

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                self.rfile.read(int(self.headers.get("Content-Length") or 0))
                posts.append((self.path, {k.lower(): v for k, v in self.headers.items()}))
                self.send_response(200)
                self.send_header("Content-Type", "application/x-protobuf")
                self.send_header("Content-Length", "0")
                self.end_headers()

            def log_message(self, *args):
                pass

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    @property
    def url(self):
        return f"http://127.0.0.1:{self.server.server_address[1]}"

    def close(self):
        self.server.shutdown()
        self.server.server_close()

    def paths(self):
        return [p for p, _ in self.posts]


@pytest.fixture
def collector(monkeypatch):
    # The standard shape's exporters read the process environment.
    import os

    for k in list(os.environ):
        if k.startswith("OTEL_") or k.startswith("W17_OTEL"):
            monkeypatch.delenv(k)
    c = _Collector()
    monkeypatch.setenv("OTEL_EXPORTER_OTLP_ENDPOINT", c.url)
    monkeypatch.setenv("OTEL_EXPORTER_OTLP_PROTOCOL", "http/protobuf")
    monkeypatch.setenv("OTEL_EXPORTER_OTLP_HEADERS", "x-cloud-key=k1")
    # Long enough that only the shutdown's flush exports.
    monkeypatch.setenv("OTEL_METRIC_EXPORT_INTERVAL", "600000")
    try:
        yield c
    finally:
        c.close()


def _span_and_count(obs):
    with observability.tracer().start_as_current_span("op"):
        pass
    mp = observability._state["meter_provider"]
    if obs.metrics:
        mp.get_meter("test").create_counter("ops").add(1)
    else:
        assert mp is None


def test_standard_otlp_http_pushes_traces_and_metrics_with_headers(collector):
    obs = observability.init("svc")
    assert obs.otel and obs.metrics
    _span_and_count(obs)
    obs.shutdown(timeout=0.1)
    paths = collector.paths()
    assert "/v1/traces" in paths and "/v1/metrics" in paths, paths
    for path, headers in collector.posts:
        assert headers.get("x-cloud-key") == "k1", (path, headers)


def test_metrics_exporter_none_pushes_only_traces(collector, monkeypatch):
    monkeypatch.setenv("OTEL_METRICS_EXPORTER", "none")
    obs = observability.init("svc")
    assert obs.otel and not obs.metrics
    _span_and_count(obs)
    obs.shutdown(timeout=0.1)
    paths = collector.paths()
    assert "/v1/traces" in paths and "/v1/metrics" not in paths, paths
