// A tier generated at w17 0.3 loads no OpenTelemetry: init({ otel: false })
// imports none of its packages, whatever OTEL_* says, and installs nothing —
// the SDK's traces and metrics are the system events'. Every OpenTelemetry
// package is mocked here to record that it was loaded.

import { describe, expect, it, vi } from "vitest";

const { loaded, otel } = vi.hoisted(() => {
  const loaded: string[] = [];
  const otel = (name: string) => () => {
    loaded.push(name);
    return {};
  };
  return { loaded, otel };
});
vi.mock("@opentelemetry/api", otel("@opentelemetry/api"));
vi.mock("@opentelemetry/core", otel("@opentelemetry/core"));
vi.mock("@opentelemetry/resources", otel("@opentelemetry/resources"));
vi.mock("@opentelemetry/sdk-trace", otel("@opentelemetry/sdk-trace"));
vi.mock("@opentelemetry/sdk-metrics", otel("@opentelemetry/sdk-metrics"));
vi.mock("@opentelemetry/exporter-trace-otlp-grpc", otel("@opentelemetry/exporter-trace-otlp-grpc"));
vi.mock("@opentelemetry/exporter-trace-otlp-proto", otel("@opentelemetry/exporter-trace-otlp-proto"));
vi.mock("@opentelemetry/exporter-metrics-otlp-grpc", otel("@opentelemetry/exporter-metrics-otlp-grpc"));
vi.mock("@opentelemetry/exporter-metrics-otlp-proto", otel("@opentelemetry/exporter-metrics-otlp-proto"));

describe("a 0.3 tier", () => {
  it("loads no OpenTelemetry package", async () => {
    const observability = await import("../src/observability.ts");
    await import("../src/runtime.ts");
    await import("../src/sysevents.ts");
    await import("../src/client.ts");
    await import("../src/server.ts");
    const obs = await observability.init("svc", {
      environ: { W17_OTEL_ENDPOINT: "127.0.0.1:1", OTEL_EXPORTER_OTLP_ENDPOINT: "https://x", OTEL_EXPORTER_OTLP_PROTOCOL: "http/json" },
      otel: false,
    });
    expect(obs.otel).toBe(false);
    expect(observability.tracer()).toBeUndefined();
    expect(observability.otelApi()).toBeUndefined();
    expect(loaded).toEqual([]);
    await obs.shutdown();
  });

  it("the same init without otel: false does load it (the mocks see it)", async () => {
    const observability = await import("../src/observability.ts");
    await observability.init("svc", { environ: { W17_OTEL_ENDPOINT: "127.0.0.1:1", W17_OTEL_TLS: "off" } }).catch(() => undefined);
    expect(loaded).toContain("@opentelemetry/api");
  });
});
