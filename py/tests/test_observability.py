"""The tier exports no OpenTelemetry itself: none is installed with it, and the
variables that would point an export somewhere are ignored, said once."""

import logging
import tomllib
from pathlib import Path

import pytest

from w17_business import observability


@pytest.mark.parametrize("var", ["W17_OTEL_ENDPOINT", "OTEL_EXPORTER_OTLP_ENDPOINT", "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT"])
def test_an_otlp_destination_is_ignored_and_said(var, caplog):
    with caplog.at_level(logging.INFO, logger="w17_business"):
        obs = observability.init("svc", environ={var: "127.0.0.1:1", "OTEL_EXPORTER_OTLP_PROTOCOL": "http/json"})
    assert not obs.sentry
    said = [r.getMessage() for r in caplog.records if "ignored" in r.getMessage()]
    assert len(said) == 1 and var in said[0], said


def test_nothing_is_said_without_one(caplog):
    with caplog.at_level(logging.INFO, logger="w17_business"):
        observability.init("svc", environ={})
    assert not [r for r in caplog.records if "ignored" in r.getMessage()]


def test_the_package_depends_on_no_opentelemetry():
    deps = tomllib.loads((Path(__file__).parents[1] / "pyproject.toml").read_text())["project"]["dependencies"]
    assert deps and not [d for d in deps if "opentelemetry" in d or "prometheus" in d]


def test_the_runtime_loads_no_opentelemetry():
    import subprocess
    import sys

    code = """
import sys
from w17_business import observability, sysevents, metrics, runtime, client, server
observability.init("svc", environ={"W17_OTEL_ENDPOINT": "127.0.0.1:1"})
loaded = sorted(m for m in sys.modules if m.startswith("opentelemetry"))
assert not loaded, loaded
print("ok")
"""
    out = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, timeout=60)
    assert out.returncode == 0 and out.stdout.strip() == "ok", out.stderr
