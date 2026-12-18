// The load reporter: the shared vectors (testdata/loadstat, which Go's
// go/lib/loadstat/vectors_test.go reads too), the sampler, the reporter loop,
// the boot's start, and live against a real NATS (W17_TEST_NATS_DSN).

import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { afterEach, describe, expect, it, vi } from "vitest";

import * as loadstat from "../src/loadstat.js";
import { logger } from "../src/observability.js";

const TESTDATA = process.env.W17_SDK_TESTDATA || resolve(import.meta.dirname, "../../../testdata");

interface VSample {
  service: string;
  instance: string;
  cpu: number;
  memory: number;
  disk: number;
  at_unix_nano: string;
  connections?: number;
  active?: number;
  replica_lag_s?: number;
}

interface Vectors {
  env: string;
  bucket: string;
  ttl_seconds: number;
  interval_seconds: number;
  replica_lag_saturated_seconds: number;
  stream: Record<string, unknown>;
  samples: { name: string; sample: VSample; json: string; key: string; pressure: number }[];
  decode: { name: string; json: string; sample: VSample; pressure: number }[];
  sampler: {
    name: string;
    first?: Record<string, string>;
    files: Record<string, string>;
    elapsed_ns?: number;
    cpu?: number;
    cpu_cpus?: number;
    memory: number;
  }[];
}

// The nanosecond times exceed a double's integers: read as strings.
const V = JSON.parse(
  readFileSync(join(TESTDATA, "loadstat", "vectors.json"), "utf8").replace(/"at_unix_nano": (\d+)/g, '"at_unix_nano": "$1"'),
) as Vectors;

function sample(v: VSample): loadstat.Sample {
  const s: loadstat.Sample = {
    service: v.service,
    instance: v.instance,
    cpu: v.cpu,
    memory: v.memory,
    disk: v.disk,
    atNs: BigInt(v.at_unix_nano),
  };
  if (v.connections) s.connections = v.connections;
  if (v.active) s.active = v.active;
  if (v.replica_lag_s) s.replicaLagS = v.replica_lag_s;
  return s;
}

afterEach(() => vi.restoreAllMocks());

describe("vectors", () => {
  it("constants and the bucket's stream", () => {
    expect(V.env).toBe(loadstat.ENV_DSN);
    expect(V.bucket).toBe(loadstat.BUCKET);
    expect(V.ttl_seconds * 1000).toBe(loadstat.DEFAULT_TTL_MS);
    expect(V.interval_seconds * 1000).toBe(loadstat.DEFAULT_INTERVAL_MS);
    expect(V.replica_lag_saturated_seconds).toBe(loadstat.REPLICA_LAG_SATURATED_S);
    expect(JSON.parse(JSON.stringify(loadstat.STREAM_CONFIG))).toEqual(V.stream);
  });

  for (const c of V.samples) {
    it(`sample: ${c.name}`, () => {
      const s = sample(c.sample);
      expect(loadstat.encode(s)).toBe(c.json);
      expect(loadstat.key(s)).toBe(c.key);
      expect(loadstat.pressure(s)).toBe(c.pressure);
      expect(loadstat.decode(loadstat.encode(s))).toEqual(s);
    });
  }

  for (const c of V.decode) {
    it(`decode: ${c.name}`, () => {
      const got = loadstat.decode(c.json);
      expect(got).toEqual(sample(c.sample));
      expect(loadstat.pressure(got)).toBe(c.pressure);
    });
  }

  for (const c of V.sampler) {
    it(`sampler: ${c.name}`, () => {
      const root = mkdtempSync(join(tmpdir(), "loadstat-"));
      try {
        const write = (files: Record<string, string>) => {
          for (const [name, body] of Object.entries(files)) writeFileSync(join(root, name), body);
        };
        const s = new loadstat.Sampler({ root, diskPath: root });
        const t0 = 1000n * 1_000_000_000n;
        let at = t0;
        if (c.first !== undefined) {
          write(c.first);
          s.sample(t0);
          at = t0 + BigInt(c.elapsed_ns ?? 0);
        }
        write(c.files);
        const got = s.sample(at);
        const want = c.cpu ?? (c.cpu_cpus !== undefined ? Math.min(c.cpu_cpus / loadstat.hostCpus(), 1) : -1);
        expect(got.cpu).toBeCloseTo(want, 12);
        expect(got.memory).toBeCloseTo(c.memory, 12);
        expect(got.disk).toBeGreaterThanOrEqual(0);
        expect(got.disk).toBeLessThanOrEqual(1);
        expect(got.atNs).toBe(at);
      } finally {
        rmSync(root, { recursive: true, force: true });
      }
    });
  }
});

it("goFloat writes Go's forms", () => {
  expect(loadstat.goFloat(1e21)).toBe("1e+21");
  expect(loadstat.goFloat(1.5e-7)).toBe("1.5e-7");
  expect(loadstat.goFloat(1e20)).toBe("100000000000000000000");
  expect(loadstat.goFloat(-0)).toBe("-0");
  expect(loadstat.goFloat(0.000001)).toBe("0.000001");
  expect(() => loadstat.goFloat(NaN)).toThrow(RangeError);
});

it("a disk path that does not exist is unknown", () => {
  expect(new loadstat.Sampler({ root: "/nonexistent", diskPath: "/nonexistent/x" }).sample().disk).toBe(-1);
});

class FakeStore implements loadstat.Store {
  puts: loadstat.Sample[] = [];
  fail: number;
  constructor(fail = 0) {
    this.fail = fail;
  }
  put(s: loadstat.Sample): Promise<void> {
    if (this.fail > 0) {
      this.fail--;
      return Promise.reject(new Error("down"));
    }
    this.puts.push(s);
    return Promise.resolve();
  }
  close(): Promise<void> {
    return Promise.resolve();
  }
}

it("report puts samples and logs a failing streak once", async () => {
  const warn = vi.spyOn(logger, "warn").mockImplementation(() => undefined);
  const info = vi.spyOn(logger, "info").mockImplementation(() => undefined);
  const store = new FakeStore(3);
  const ac = new AbortController();
  const done = loadstat.report(store, "shop-business", "h1", ac.signal, new loadstat.Sampler({ root: "/nonexistent" }), 20);
  for (let i = 0; i < 200 && store.puts.length < 2; i++) await new Promise((r) => setTimeout(r, 10));
  ac.abort();
  await done;
  expect(store.puts.length).toBeGreaterThanOrEqual(2);
  expect(store.puts.every((s) => s.service === "shop-business" && s.instance === "h1")).toBe(true);
  expect(warn.mock.calls.filter(([m]) => m.includes("is not reported: down"))).toHaveLength(1);
  expect(info.mock.calls.filter(([m]) => m.includes("is reported again"))).toHaveLength(1);
});

it("start without a DSN starts nothing", () => {
  expect(loadstat.start("shop-business", {})).toBeUndefined();
  expect(loadstat.start("shop-business", { [loadstat.ENV_DSN]: "  " })).toBeUndefined();
  expect(loadstat.start("", { [loadstat.ENV_DSN]: "nats://127.0.0.1:1" })).toBeUndefined();
});

for (const dsn of ["cloudwatch://eu-west-1?namespace=W17/Load/prod", "not a dsn"]) {
  it(`start gives up on ${dsn}`, async () => {
    const warn = vi.spyOn(logger, "warn").mockImplementation(() => undefined);
    const r = loadstat.start("shop-business", { [loadstat.ENV_DSN]: dsn })!;
    await r.done;
    await r.stop();
    expect(warn.mock.calls.some(([m]) => m.includes("the load is not reported:"))).toBe(true);
  });
}

it("start retries an unreachable store until stopped, logging once", async () => {
  const warn = vi.spyOn(logger, "warn").mockImplementation(() => undefined);
  const r = loadstat.start("shop-business", { [loadstat.ENV_DSN]: "nats://127.0.0.1:1" })!;
  let finished = false;
  void r.done.then(() => (finished = true));
  await new Promise((res) => setTimeout(res, 300));
  expect(finished).toBe(false);
  await r.stop(3000);
  expect(finished).toBe(true);
  expect(warn.mock.calls.filter(([m]) => m.includes("retrying"))).toHaveLength(1);
});

it.skipIf(!process.env.W17_TEST_NATS_DSN)("live: the report lands in the bucket", async () => {
  const dsn = process.env.W17_TEST_NATS_DSN!;
  const service = process.env.W17_TEST_LOAD_SERVICE || "ts-loadstat-test";
  const r = loadstat.start(service, { [loadstat.ENV_DSN]: dsn }, { intervalMs: 200 })!;
  const { connect } = await import("@nats-io/transport-node");
  const nc = await connect({ servers: dsn.replace(/^nats:\/\//, "") });
  try {
    let got: loadstat.Sample | undefined;
    for (let i = 0; i < 100 && got === undefined; i++) {
      try {
        const m = await nc.request(
          `$JS.API.DIRECT.GET.KV_${loadstat.BUCKET}`,
          JSON.stringify({ last_by_subj: `$KV.${loadstat.BUCKET}.${loadstat.key({ service, instance: r.instance })}` }),
          { timeout: 1000 },
        );
        if (m.data.length > 0) got = loadstat.decode(new TextDecoder().decode(m.data));
      } catch {
        // not there yet
      }
      if (got === undefined) await new Promise((res) => setTimeout(res, 100));
    }
    expect(got?.service).toBe(service);
    expect(got?.instance).toBe(r.instance);
    // W17_TEST_LOAD_HOLD_MS keeps the reporter running (a Go reader checks it meanwhile).
    const hold = Number(process.env.W17_TEST_LOAD_HOLD_MS ?? 0);
    if (hold > 0) await new Promise((res) => setTimeout(res, hold));
  } finally {
    await r.stop();
    await nc.close();
  }
}, 120_000);
