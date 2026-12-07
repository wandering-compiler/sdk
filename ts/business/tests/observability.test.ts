import { createServer, type Server } from "node:http";
import type { AddressInfo } from "node:net";
import { afterEach, describe, expect, it, vi } from "vitest";
import * as w17metrics from "../src/metrics.ts";
import * as observability from "../src/observability.ts";

// --- Where telemetry goes: w17's own shape or the standard OTLP variables -----

describe("resolveOTLP", () => {
  const cases: [string, Record<string, string>, observability.OtlpSink | RegExp][] = [
    ["nothing", {}, { endpoint: "", protocol: "" }],
    [
      "branded wins",
      { W17_OTEL_ENDPOINT: "collector:4317", OTEL_EXPORTER_OTLP_ENDPOINT: "https://x" },
      { endpoint: "collector:4317", protocol: "" },
    ],
    ["host:port standard is the branded shape", { OTEL_EXPORTER_OTLP_ENDPOINT: "fallback:4317" }, { endpoint: "fallback:4317", protocol: "" }],
    ["url defaults to http/protobuf", { OTEL_EXPORTER_OTLP_ENDPOINT: "https://otlp.example" }, { endpoint: "", protocol: "http/protobuf" }],
    [
      "url with grpc",
      { OTEL_EXPORTER_OTLP_ENDPOINT: "http://localhost:4317", OTEL_EXPORTER_OTLP_PROTOCOL: "grpc" },
      { endpoint: "", protocol: "grpc" },
    ],
    ["a per-signal endpoint alone", { OTEL_EXPORTER_OTLP_TRACES_ENDPOINT: "https://t.example/v1/traces" }, { endpoint: "", protocol: "http/protobuf" }],
    ["json refused", { OTEL_EXPORTER_OTLP_ENDPOINT: "https://x", OTEL_EXPORTER_OTLP_PROTOCOL: "http/json" }, /"http\/json" is not supported \(grpc, http\/protobuf\)/],
  ];
  for (const [name, env, want] of cases) {
    it(name, () => {
      if (want instanceof RegExp) expect(() => observability.resolveOTLP(env)).toThrow(want);
      else expect(observability.resolveOTLP(env)).toEqual(want);
    });
  }

  it("an unsupported protocol refuses init", async () => {
    await expect(
      observability.init("svc", { environ: { OTEL_EXPORTER_OTLP_ENDPOINT: "https://x", OTEL_EXPORTER_OTLP_PROTOCOL: "http/json" } }),
    ).rejects.toThrow(/OTEL_EXPORTER_OTLP_PROTOCOL/);
  });

  it("OTEL_<SIGNAL>_EXPORTER=none, any case, switches one signal off", () => {
    expect(observability.signalOff({ OTEL_METRICS_EXPORTER: " NONE " }, "METRICS")).toBe(true);
    expect(observability.signalOff({ OTEL_METRICS_EXPORTER: "otlp" }, "METRICS")).toBe(false);
    expect(observability.signalOff({}, "TRACES")).toBe(false);
  });
});

// --- End to end over OTLP/HTTP --------------------------------------------------

/** An OTLP/HTTP collector stand-in: which paths were posted, with which key. */
async function receiver(): Promise<{ server: Server; url: string; posts: Map<string, string[]> }> {
  const posts = new Map<string, string[]>();
  const server = createServer((req, res) => {
    req.resume();
    req.on("end", () => {
      if (req.method === "POST") {
        const path = req.url ?? "";
        posts.set(path, [...(posts.get(path) ?? []), String(req.headers["x-cloud-key"] ?? "")]);
      }
      res.writeHead(200, { "content-type": "application/x-protobuf" });
      res.end();
    });
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  return { server, url: `http://127.0.0.1:${(server.address() as AddressInfo).port}`, posts };
}

describe("standard OTLP export", () => {
  afterEach(() => {
    vi.unstubAllEnvs();
  });

  // The OpenTelemetry exporters read the standard variables from
  // process.env themselves, so the test sets them there.
  async function run(extra: Record<string, string>): Promise<Map<string, string[]>> {
    const r = await receiver();
    try {
      vi.stubEnv("OTEL_EXPORTER_OTLP_ENDPOINT", r.url);
      vi.stubEnv("OTEL_EXPORTER_OTLP_PROTOCOL", "http/protobuf");
      vi.stubEnv("OTEL_EXPORTER_OTLP_HEADERS", "x-cloud-key=k1");
      vi.stubEnv("OTEL_METRIC_EXPORT_INTERVAL", "600000"); // only the shutdown's flush exports
      for (const [k, v] of Object.entries(extra)) vi.stubEnv(k, v);
      const obs = await observability.init("svc");
      expect(obs.otel).toBe(true);
      const api = await import("@opentelemetry/api");
      api.metrics.getMeter("test").createCounter("w17_test_total").add(1);
      // The SDK's own registry is mirrored onto the meter provider while
      // metrics are pushed (a tier generated before 0.3).
      expect(w17metrics.DEFAULT.mirror !== undefined).toBe(!extra.OTEL_METRICS_EXPORTER);
      w17metrics.DEFAULT.counter("w17.test.mirrored", "{n}", "Mirrored.").add(1, { service: "svc" });
      observability.tracer()?.startSpan("x").end();
      await obs.shutdown();
      expect(w17metrics.DEFAULT.mirror).toBeUndefined();
      return r.posts;
    } finally {
      await new Promise<void>((resolve) => r.server.close(() => resolve()));
    }
  }

  it("traces and metrics reach /v1/traces and /v1/metrics with the headers", async () => {
    const posts = await run({});
    expect(posts.get("/v1/traces")?.length).toBeGreaterThan(0);
    expect(posts.get("/v1/metrics")?.length).toBeGreaterThan(0);
    for (const keys of posts.values()) for (const k of keys) expect(k).toBe("k1");
  });

  it("OTEL_METRICS_EXPORTER=none keeps traces and pushes no metrics", async () => {
    const posts = await run({ OTEL_METRICS_EXPORTER: "none" });
    expect(posts.get("/v1/traces")?.length).toBeGreaterThan(0);
    expect(posts.has("/v1/metrics")).toBe(false);
  });
});
