"""Sentry and the error reports, as Go's ``core/observx/obscore``.

``W17_SENTRY_DSN`` turns Sentry on (traces sampled at 0.2, server name = the
service, release = ``W17_SERVICE_VERSION``, environment = ``W17_ENV``);
``OTEL_SERVICE_NAME`` overrides the service name.

There is no OpenTelemetry here: the trace context is the system events'
(``sysevents``: ``traceparent`` in, out and on each companion call), and the
SDK's metrics reach the domain's telemetry as ``KIND_METRICS`` snapshots of
``metrics.DEFAULT``. The ``OTEL_EXPORTER_OTLP_*`` / ``W17_OTEL_ENDPOINT``
variables are ignored (said once at boot).

``report_error`` is ``obscore.ReportError``: Sentry when on, the log always.
"""
from __future__ import annotations

import logging
import os
import re
from collections.abc import Iterable
from typing import Any

from .context import Context

__all__ = [
    "Observability",
    "init",
    "report_error",
    "scrub_event",
]

log = logging.getLogger("w17_business")

_state: dict[str, Any] = {"sentry": False}

# Destinations of an OpenTelemetry export, which this runtime does not make.
_OTLP_ENDPOINTS = (
    "W17_OTEL_ENDPOINT",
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

    Mirrors obscore.ReportError: to Sentry when it is on, and to the log
    always (Go falls through to log.Printf without Sentry)."""
    text = err if isinstance(err, str) else f"{type(err).__name__}: {err}"
    log.error("error: %s", text)
    if _state["sentry"]:
        import sentry_sdk

        if isinstance(err, BaseException):
            sentry_sdk.capture_exception(err)
        else:
            sentry_sdk.capture_message(err, level="error")


class Observability:
    """What ``init`` turned on; ``shutdown`` flushes and stops it."""

    def __init__(self, sentry: bool) -> None:
        self.sentry = sentry

    def shutdown(self, timeout: float = 5.0) -> None:
        if self.sentry:
            import sentry_sdk

            sentry_sdk.flush(timeout=timeout)
        _state["sentry"] = False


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


def init(service_name: str, *, scrub_fields: Iterable[str] = (), environ: dict[str, str] | None = None) -> Observability:
    """Turn Sentry on per the environment."""
    env = os.environ if environ is None else environ
    set_vars = [k for k in _OTLP_ENDPOINTS if env.get(k, "").strip()]
    if set_vars:
        log.info("observability: %s ignored — the tier exports no OpenTelemetry itself; its traces and metrics "
                 "are the system events the domain's telemetry subscriber exports", ", ".join(set_vars))
    service_name = env.get("OTEL_SERVICE_NAME") or service_name
    version = env.get("W17_SERVICE_VERSION", "")
    environment = env.get("W17_ENV", "")
    sentry_on = False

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

    _state["sentry"] = sentry_on
    return Observability(sentry_on)
