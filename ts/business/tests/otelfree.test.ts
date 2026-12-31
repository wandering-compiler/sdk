// The SDK exports no OpenTelemetry: no source file imports it, the package does
// not depend on it, and a variable that would point an export somewhere is
// ignored, said once at boot.

import { readFileSync, readdirSync } from "node:fs";
import { join } from "node:path";
import { afterEach, describe, expect, it, vi } from "vitest";

import * as observability from "../src/observability.ts";

const ROOT = join(import.meta.dirname, "..");

afterEach(() => vi.restoreAllMocks());

describe("no OpenTelemetry", () => {
  it("is neither a dependency nor imported", () => {
    const pkg = JSON.parse(readFileSync(join(ROOT, "package.json"), "utf8")) as Record<string, Record<string, string>>;
    const deps = Object.keys({ ...pkg.dependencies, ...pkg.devDependencies });
    expect(deps.length).toBeGreaterThan(0);
    expect(deps.filter((d) => d.startsWith("@opentelemetry/"))).toEqual([]);
    const files = readdirSync(join(ROOT, "src"), { recursive: true, encoding: "utf8" }).filter((f) => f.endsWith(".ts"));
    expect(files.length).toBeGreaterThan(0);
    expect(files.filter((f) => readFileSync(join(ROOT, "src", f), "utf8").includes("@opentelemetry/"))).toEqual([]);
  });

  it.each(["W17_OTEL_ENDPOINT", "OTEL_EXPORTER_OTLP_ENDPOINT", "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT"])(
    "%s is ignored and said once",
    async (name) => {
      const said = vi.spyOn(console, "log").mockImplementation(() => undefined);
      const obs = await observability.init("svc", { environ: { [name]: "127.0.0.1:1", OTEL_EXPORTER_OTLP_PROTOCOL: "http/json" } });
      expect(obs.sentry).toBe(false);
      const lines = said.mock.calls.map((c) => String(c[0])).filter((l) => l.includes("ignored"));
      expect(lines).toHaveLength(1);
      expect(lines[0]).toContain(name);
      await obs.shutdown();
    },
  );

  it("says nothing without one", async () => {
    const said = vi.spyOn(console, "log").mockImplementation(() => undefined);
    await observability.init("svc", { environ: {} });
    expect(said).not.toHaveBeenCalled();
  });
});
