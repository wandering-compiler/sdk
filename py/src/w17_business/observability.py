"""Sentry and OpenTelemetry, configured as Go's ``core/observx`` configures them.

- ``W17_SENTRY_DSN`` turns Sentry on (traces sampled at 0.2, server name = the
  service, release = ``W17_SERVICE_VERSION``, environment = ``W17_ENV``).
- Where telemetry goes is one of two shapes (Go's ``observx/otlp.go``):

  * w17's own: ``W17_OTEL_ENDPOINT`` (or an ``OTEL_EXPORTER_OTLP_ENDPOINT``
    with no scheme), ``host:port`` of an OTLP/gRPC collector. Its transport
    security is ``W17_OTEL_TLS`` — on|true|1|yes / off|false|0|no; empty
    follows the internal mesh (``W17_INTERNAL_TLS``), with its CA and client
    pair.
  * the standard one: an ``OTEL_EXPORTER_OTLP_ENDPOINT`` that is a URL, or a
    per-signal ``OTEL_EXPORTER_OTLP_{TRACES,METRICS,LOGS}_ENDPOINT``. This is
    what a cloud's agent injects (Azure Container Apps' managed OpenTelemetry
    agent, say) and what a collector sidecar is given, so it has to work as
    the standard says. The protocol is ``OTEL_EXPORTER_OTLP_PROTOCOL``:
    ``http/protobuf`` (the standard's default) or ``grpc``; anything else
    refuses the boot. The exporters are built with no endpoint or
    credentials, so OpenTelemetry reads the rest itself from the process
    environment — the endpoints (per-signal ones as given, the base one with
    ``/v1/<signal>`` appended over HTTP), ``OTEL_EXPORTER_OTLP_HEADERS`` (a
    cloud's key travels there), certificates, plaintext for ``http://``.
    ``W17_OTEL_TLS`` does not apply.

  Either way two signals use it: traces, and metrics pushed by a periodic
  reader every ``OTEL_METRIC_EXPORT_INTERVAL`` ms (the library reads it; 60 s)
  through the global meter provider — a cloud's backend has no ``/metrics`` to
  scrape, so a metric is only seen there when it is pushed.
  ``OTEL_TRACES_EXPORTER=none`` or ``OTEL_METRICS_EXPORTER=none`` switches one
  signal off. ``OTEL_SERVICE_NAME`` overrides the service name.
- W3C trace context (``traceparent``/``tracestate``) and baggage are the
  propagators, installed only when traces are exported — as in Go, where the
  global propagator stays the no-op one otherwise.

A tier generated at w17 0.3 or later (``Manifest.contract_03``) is booted
with ``init(..., otel=False)``: Sentry only. No OpenTelemetry module is even
imported — no tracer or meter provider, no propagator, no exporter; the
``OTEL_*`` / ``W17_OTEL_*`` variables are ignored (said once); the trace
context is the system events' (``sysevents``: ``traceparent`` in, out and on
each companion call), and the SDK's metrics reach the domain's telemetry as
``KIND_METRICS`` snapshots of ``metrics.DEFAULT``. A tier generated before 0.3
keeps OpenTelemetry as it was, and its metrics registry is mirrored onto the
meter provider (the ``w17.sysevents.*`` counters are pushed as before).

``report_error`` is ``observx.ReportError``: Sentry when on, the log always.
"""
from __future__ import annotations

import logging
import os
import re
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from typing import Any

from . import tlsconfig
from .context import Context

__all__ = [
    "Observability",
    "init",
    "resolve_otlp",
    "signal_off",
    "OTLPSink",
    "report_error",
    "extract_trace",
    "inject_trace",
    "scrub_event",
]

log = logging.getLogger("w17_business")

_state: dict[str, Any] = {"sentry": False, "otel": False, "tracer": None, "provider": None, "meter_provider": None}

# Values of OTEL_EXPORTER_OTLP_PROTOCOL.
PROTOCOL_GRPC = "grpc"
PROTOCOL_HTTP = "http/protobuf"

_STANDARD_ENDPOINTS = (
    "OTEL_EXPORTER_OTLP_ENDPOINT",
    "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT",
    "OTEL_EXPORTER_OTLP_METRICS_ENDPOINT",
    "OTEL_EXPORTER_OTLP_LOGS_ENDPOINT",
)

# Request headers that carry a credential by definition, and the name segments
# that flag one — the same lists lib/eventbus strips from an event's metadata,
# applied here to what Sentry would otherwise keep from a failing request.
_SCRUB_PLACEHOLDER = "[scrubbed]"


def report_error(ctx: Context | None, err: BaseException | str) -> None:
    """Report an error an operator must see, without failing anything.

    Mirrors observx.ReportError: to Sentry when it is on, and to the log
    always (Go falls through to log.Printf without Sentry)."""
    text = err if isinstance(err, str) else f"{type(err).__name__}: {err}"
    log.error("error: %s", text)
    if _state["sentry"]:
        import sentry_sdk

        if isinstance(err, BaseException):
            sentry_sdk.capture_exception(err)
        else:
            sentry_sdk.capture_message(err, level="error")


def _truthy(v: str) -> bool:
    return v.strip().lower() in ("on", "true", "1", "yes")


def _falsy(v: str) -> bool:
    return v.strip().lower() in ("off", "false", "0", "no")


@dataclass(frozen=True)
class OTLPSink:
    """The resolved telemetry destination: ``endpoint`` for w17's own shape
    (``host:port``, OTLP/gRPC), ``protocol`` for the standard one (grpc |
    http/protobuf, everything else read by the exporters); both empty = no
    export."""

    endpoint: str = ""
    protocol: str = ""

    @property
    def on(self) -> bool:
        return bool(self.endpoint or self.protocol)


def resolve_otlp(env: Mapping[str, str]) -> OTLPSink:
    """Pick the sink from the environment (Go's ``resolveOTLP``).

    Raises ValueError for an ``OTEL_EXPORTER_OTLP_PROTOCOL`` other than grpc
    or http/protobuf (``http/json`` included: no exporter here speaks it)."""
    branded = env.get("W17_OTEL_ENDPOINT", "").strip()
    if branded:
        return OTLPSink(endpoint=branded)
    std = False
    for k in _STANDARD_ENDPOINTS:
        v = env.get(k, "").strip()
        if not v:
            continue
        std = True
        if k == "OTEL_EXPORTER_OTLP_ENDPOINT" and "://" not in v:
            # host:port — the shape W17_OTEL_ENDPOINT has, read as it always was.
            return OTLPSink(endpoint=v)
    if not std:
        return OTLPSink()
    p = env.get("OTEL_EXPORTER_OTLP_PROTOCOL", "").strip()
    if p in ("", PROTOCOL_HTTP):
        return OTLPSink(protocol=PROTOCOL_HTTP)
    if p == PROTOCOL_GRPC:
        return OTLPSink(protocol=PROTOCOL_GRPC)
    raise ValueError(f"OTEL_EXPORTER_OTLP_PROTOCOL={p!r} is not supported ({PROTOCOL_GRPC}, {PROTOCOL_HTTP})")


def signal_off(env: Mapping[str, str], signal: str) -> bool:
    """Whether ``OTEL_<SIGNAL>_EXPORTER=none`` switches a signal off."""
    return env.get(f"OTEL_{signal}_EXPORTER", "").strip().lower() == "none"


class Observability:
    """What ``init`` turned on; ``shutdown`` flushes and stops it.

    ``otel`` is trace export (and with it the propagators); ``metrics`` is
    the pushed meter provider."""

    def __init__(self, sentry: bool, otel: bool, metrics: bool = False) -> None:
        self.sentry = sentry
        self.otel = otel
        self.metrics = metrics

    def shutdown(self, timeout: float = 5.0) -> None:
        if self.sentry:
            import sentry_sdk

            sentry_sdk.flush(timeout=timeout)
        # The tracer provider first, then the meter provider: shutdown flushes
        # what each still holds (the periodic reader exports once more).
        for key in ("provider", "meter_provider"):
            provider = _state.get(key)
            if provider is not None:
                try:
                    provider.shutdown()
                except Exception as e:  # noqa: BLE001
                    log.warning("otel shutdown (%s): %s", key, e)
                _state[key] = None
        _state["sentry"] = _state["otel"] = False
        _state["tracer"] = None
        if _state.get("mirror"):
            from . import metrics as _metrics

            _metrics.DEFAULT.set_mirror(None)
            _state["mirror"] = False


def scrub_event(event: dict, scrub_fields: Iterable[str] = ()) -> dict:
    """Redact credentials and the given field names from a Sentry event.

    The request headers a credential rides in are dropped whatever the
    project declares; ``scrub_fields`` (the secret config keys, by default)
    are redacted wherever they appear as a key in request data or frame
    locals, or as ``name=value`` inside a string (a repr of a message)."""
    from .events import is_credential_key

    fields = frozenset(scrub_fields)
    patterns = [
        re.compile(rf"(?i)['\"]?\b{re.escape(f)}\b['\"]?\s*[=:]\s*('[^']*'|\"[^\"]*\"|[^\s,)\]}}]+)")
        for f in fields
    ]

    def scrub(v: Any) -> Any:
        if isinstance(v, dict):
            for k in list(v):
                if k in fields or (isinstance(k, str) and is_credential_key(k)):
                    v[k] = _SCRUB_PLACEHOLDER
                else:
                    v[k] = scrub(v[k])
            return v
        if isinstance(v, list):
            return [scrub(x) for x in v]
        if isinstance(v, str):
            for p in patterns:
                v = p.sub(lambda m: m.group(0).replace(m.group(1), _SCRUB_PLACEHOLDER), v)
            return v
        return v

    req = event.get("request")
    if isinstance(req, dict):
        for key in ("headers", "data", "cookies"):
            if key in req:
                req[key] = scrub(req[key])
    for container in ("exception", "threads"):
        values = (event.get(container) or {}).get("values") or []
        for value in values:
            if not isinstance(value, dict):
                continue
            # The error's own text: a repr of a request or a config dump
            # carries `name=value` as readily as the frames do.
            if isinstance(value.get("value"), str):
                value["value"] = scrub(value["value"])
            frames = (value.get("stacktrace") or {}).get("frames") or []
            for fr in frames:
                if isinstance(fr.get("vars"), dict):
                    fr["vars"] = scrub(fr["vars"])
    if isinstance(event.get("message"), str):
        event["message"] = scrub(event["message"])
    entry = event.get("logentry")
    if isinstance(entry, dict):
        for key in ("message", "formatted"):
            if isinstance(entry.get(key), str):
                entry[key] = scrub(entry[key])
        if isinstance(entry.get("params"), list):
            entry["params"] = scrub(entry["params"])
    return event


def init(service_name: str, *, scrub_fields: Iterable[str] = (), environ: dict[str, str] | None = None,
         otel: bool = True) -> Observability:
    """Turn Sentry and OpenTelemetry on per the environment.

    ``otel=False`` (a tier generated at w17 0.3 or later) leaves
    OpenTelemetry out entirely: nothing of it is imported or installed, and its
    variables are not read (a set one is said once to be ignored).

    A bad value (an unknown ``W17_OTEL_TLS`` or ``OTEL_EXPORTER_OTLP_PROTOCOL``)
    raises: as in Go, the only valid recovery from a bad telemetry config is to
    fix it and restart."""
    env = os.environ if environ is None else environ
    if otel:
        # Where telemetry goes, resolved first: a bad protocol refuses the boot
        # before anything is installed.
        sink = resolve_otlp(env)
    else:
        sink = OTLPSink()
        set_vars = [k for k in ("W17_OTEL_ENDPOINT", *_STANDARD_ENDPOINTS) if env.get(k, "").strip()]
        if set_vars:
            log.info("observability: %s ignored — a tier generated at w17 0.3 exports no OpenTelemetry; "
                     "its traces and metrics are the system events the domain's telemetry subscriber exports",
                     ", ".join(set_vars))
    service_name = env.get("OTEL_SERVICE_NAME") or service_name
    version = env.get("W17_SERVICE_VERSION", "")
    environment = env.get("W17_ENV", "")
    sentry_on = False
    otel_on = False
    metrics_pushed = False

    dsn = env.get("W17_SENTRY_DSN", "")
    if dsn:
        import sentry_sdk

        fields = tuple(scrub_fields)
        sentry_sdk.init(
            dsn=dsn,
            server_name=service_name,
            release=version or None,
            environment=environment or None,
            traces_sample_rate=0.2,
            # Go's Sentry client sends no request bodies or IPs by default;
            # keep the Python one equally quiet.
            send_default_pii=False,
            # Go's events carry no stack-frame variables; a Python frame's
            # locals hold requests, configs and secrets — send none.
            include_local_variables=False,
            before_send=lambda event, hint: scrub_event(event, fields),
        )
        sentry_on = True

    traces = sink.on and not signal_off(env, "TRACES")
    metrics_on = sink.on and not signal_off(env, "METRICS")
    if traces or metrics_on:
        from opentelemetry.sdk.resources import Resource

        resource = Resource.create(
            {
                "service.name": service_name,
                "service.version": version,
                "deployment.environment.name": environment,
            }
        )
        span_exporter, metric_exporter = _exporters(sink, env, traces=traces, metrics=metrics_on)

        if span_exporter is not None:
            from opentelemetry import propagate, trace
            from opentelemetry.baggage.propagation import W3CBaggagePropagator
            from opentelemetry.propagators.composite import CompositePropagator
            from opentelemetry.sdk.trace import TracerProvider
            from opentelemetry.sdk.trace.export import BatchSpanProcessor
            from opentelemetry.sdk.trace.sampling import ParentBased, TraceIdRatioBased
            from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator

            provider = TracerProvider(resource=resource, sampler=ParentBased(TraceIdRatioBased(1.0)))
            provider.add_span_processor(BatchSpanProcessor(span_exporter))
            trace.set_tracer_provider(provider)
            propagate.set_global_textmap(
                CompositePropagator([TraceContextTextMapPropagator(), W3CBaggagePropagator()])
            )
            _state["provider"] = provider
            # From this provider, not the global one: the global is set once
            # per process in Python, and a re-init must trace into its own.
            _state["tracer"] = provider.get_tracer("w17_business")
            otel_on = True

        if metric_exporter is not None:
            from opentelemetry import metrics
            from opentelemetry.sdk.metrics import MeterProvider
            from opentelemetry.sdk.metrics.export import PeriodicExportingMetricReader

            # The interval is OTEL_METRIC_EXPORT_INTERVAL, read by the reader.
            meter_provider = MeterProvider(resource=resource, metric_readers=[PeriodicExportingMetricReader(metric_exporter)])
            metrics.set_meter_provider(meter_provider)
            _state["meter_provider"] = meter_provider
            metrics_pushed = True
            # The SDK's in-process metrics (metrics.DEFAULT: w17.sysevents.*)
            # are pushed through this provider too, as they were before the
            # registry existed.
            from . import metrics as _metrics

            _metrics.DEFAULT.set_mirror(_OTelMirror(meter_provider))
            _state["mirror"] = True

    _state["sentry"], _state["otel"] = sentry_on, otel_on
    return Observability(sentry_on, otel_on, metrics_pushed)


class _OTelMirror:
    """metrics.Mirror onto an OpenTelemetry meter provider: each instrument
    recorded under its scope, with the same name, unit and description."""

    def __init__(self, provider: Any) -> None:
        self._provider = provider

    def _meter(self, d: Any) -> Any:
        return self._provider.get_meter(d.scope or "w17_business")

    def counter(self, d: Any):
        c = self._meter(d).create_counter(d.name, unit=d.unit, description=d.description)
        return lambda n, attrs: c.add(n, dict(attrs))

    def histogram(self, d: Any):
        m = self._meter(d)
        try:
            h = m.create_histogram(d.name, unit=d.unit, description=d.description,
                                   explicit_bucket_boundaries_advisory=list(d.bounds))
        except TypeError:  # an API without bucket advice
            h = m.create_histogram(d.name, unit=d.unit, description=d.description)
        return lambda v, attrs: h.record(v, dict(attrs))

    def gauge(self, d: Any):
        create = getattr(self._meter(d), "create_gauge", None)
        if create is None:
            return None
        g = create(d.name, unit=d.unit, description=d.description)
        return lambda v, attrs: g.set(v, dict(attrs))


def _exporters(sink: OTLPSink, env: Mapping[str, str], *, traces: bool, metrics: bool):
    """The span and metric exporters for a sink (None for a signal that is off).

    The standard shape passes no endpoint, headers or credentials: the
    OpenTelemetry exporters read OTEL_EXPORTER_OTLP_* from the process
    environment themselves (``os.environ``, not ``env``)."""
    span = metric = None
    if sink.protocol == PROTOCOL_HTTP:
        if traces:
            from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter as HTTPSpanExporter

            span = HTTPSpanExporter()
        if metrics:
            from opentelemetry.exporter.otlp.proto.http.metric_exporter import OTLPMetricExporter as HTTPMetricExporter

            metric = HTTPMetricExporter()
        return span, metric
    if sink.protocol == PROTOCOL_GRPC:
        if traces:
            from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter as GRPCSpanExporter

            span = GRPCSpanExporter()
        if metrics:
            from opentelemetry.exporter.otlp.proto.grpc.metric_exporter import OTLPMetricExporter as GRPCMetricExporter

            metric = GRPCMetricExporter()
        return span, metric

    # w17's own shape: host:port over OTLP/gRPC, TLS from W17_OTEL_TLS or the mesh.
    otel_tls = env.get("W17_OTEL_TLS", "")
    if otel_tls and not (_truthy(otel_tls) or _falsy(otel_tls)):
        raise ValueError(f"W17_OTEL_TLS={otel_tls!r} is not a recognised value (on|true|1|yes, off|false|0|no)")
    mesh = env.get(tlsconfig.ENV_INTERNAL_TLS, "")
    tlsconfig.check(mesh)
    secure = _truthy(otel_tls) if otel_tls else tlsconfig.dial_tls(mesh)
    if otel_tls and _falsy(otel_tls) and tlsconfig.dial_tls(mesh):
        log.warning("observability: W17_OTEL_TLS=%s exports telemetry in plaintext while %s is on", otel_tls, tlsconfig.ENV_INTERNAL_TLS)
    creds = tlsconfig.otlp_credentials(env) if secure else None
    if traces:
        from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter

        span = OTLPSpanExporter(endpoint=sink.endpoint, insecure=not secure, credentials=creds)
    if metrics:
        from opentelemetry.exporter.otlp.proto.grpc.metric_exporter import OTLPMetricExporter

        metric = OTLPMetricExporter(endpoint=sink.endpoint, insecure=not secure, credentials=creds)
    return span, metric


def tracer():
    """The SDK's tracer, or None when OTel export is off."""
    return _state["tracer"]


def extract_trace(ctx: Context):
    """The OTel context the incoming metadata names (traceparent), or None."""
    if not _state["otel"]:
        return None
    from opentelemetry import propagate

    carrier = {k: v[0] for k, v in ctx.incoming.items() if v}
    return propagate.extract(carrier)


def inject_trace(pairs: list[tuple[str, str]]) -> list[tuple[str, str]]:
    """Add the current span's trace context to outgoing metadata pairs."""
    if not _state["otel"]:
        return pairs
    from opentelemetry import propagate

    carrier: dict[str, str] = {}
    propagate.inject(carrier)
    if not carrier:
        return pairs
    keep = [(k, v) for k, v in pairs if k not in carrier]
    return keep + list(carrier.items())
