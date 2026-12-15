// System events: the recorder (queue, batching, overload, drain), its trace
// context and type ids — the vectors Go's TestTypeID_Vectors pins — and the
// served path end to end over real grpc-js servers on loopback.

import { Server, ServerCredentials } from "@grpc/grpc-js";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { Conn, ServiceClient } from "../src/client.ts";
import { Context, Metadata } from "../src/context.ts";
import type { AnyMessage } from "../src/descriptors.ts";
import { Code, StatusError, forUser } from "../src/errors.ts";
import { readFileSync } from "node:fs";
import { fromObject } from "../src/manifest.ts";
import * as redact from "../src/redact.ts";
import { Registry } from "../src/server.ts";
import * as metrics from "../src/metrics.ts";
import * as sysevents from "../src/sysevents.ts";
import { MANIFEST, msg, pool, settled, sleep } from "./helpers.ts";

const SystemEvents = () => pool().message("w17.sysevents.SystemEvents");
const decode = (b: Uint8Array) => SystemEvents().fromBinary(b);
const hex = (b: Uint8Array) => Buffer.from(b).toString("hex");

/** A sink whose writes wait until it is opened (or fail while failing > 0). */
class GateSink implements sysevents.Sink {
  readonly batches: AnyMessage[] = [];
  failing = 0;
  attempts = 0;
  #open!: () => void;
  #gate: Promise<void>;
  constructor(open = false) {
    this.#gate = open ? Promise.resolve() : new Promise((r) => (this.#open = r));
  }
  open(): void {
    this.#open?.();
    this.#gate = Promise.resolve();
  }
  async write(b: Uint8Array): Promise<void> {
    this.attempts++;
    await this.#gate;
    if (this.failing > 0) {
      this.failing--;
      throw new Error("broker down");
    }
    this.batches.push(decode(b));
  }
  events(): AnyMessage[] {
    return this.batches.flatMap((b) => b.events as AnyMessage[]);
  }
}

async function record(r: sysevents.Recorder, path = "/x.S/M", md: Metadata = new Metadata()): Promise<void> {
  const a = await r.admit(path, new Context({ incoming: md }));
  r.enqueue(a, { kind: sysevents.KIND_UNARY, md, code: 0, error: "", in: 0, out: 0 });
}

describe("type ids", () => {
  it("are FNV-1a 64 of the full method, as Go's TypeID", () => {
    const vectors: [string, bigint][] = [
      ["", 0xcbf29ce484222325n],
      ["/conformance.v1.NoteService/CreateNote", 0x177f9ae8d08cca94n],
      ["/conformance.v1.NoteService/Relay", 0x7e4513eebba3e01dn],
      ["/acme.v1.Orders/Watch", 0xd78293085625080en],
      ["/pkg.Service/Method", 0x895d02c6de72e5cbn],
      ["/ünï.Cödé/Méthod", 0x343bde597951b854n],
    ];
    for (const [name, want] of vectors) expect(sysevents.typeId(name), name).toBe(want);
  });
});

describe("trace context", () => {
  const T = "4bf92f3577b34da6a3ce929d0e0e4736";
  const S = "00f067aa0ba902b7";
  it("parses W3C traceparent as Go does", () => {
    const t = sysevents.parseTraceparent(`00-${T}-${S}-01`)!;
    expect(hex(t.traceId)).toBe(T);
    expect(hex(t.spanId)).toBe(S);
    expect(t.flags).toBe(1);
    expect(sysevents.traceparent(t)).toBe(`00-${T}-${S}-01`);
    for (const bad of [
      `00-${T.toUpperCase()}-${S}-01`, // upper-case hex
      `ff-${T}-${S}-01`, // invalid version
      `00-${"0".repeat(32)}-${S}-01`, // zero trace id
      `00-${T}-${"0".repeat(16)}-01`, // zero span id
      `00-${T}-${S}-01-extra`, // version 00 takes nothing after
      `00-${T}-${S}`, // short
      `00_${T}-${S}-01`,
    ]) {
      expect(sysevents.parseTraceparent(bad), bad).toBeUndefined();
    }
    // A later version may append fields.
    expect(sysevents.parseTraceparent(`01-${T}-${S}-00-future`)?.flags).toBe(0);
    expect(sysevents.parseTraceparent(`01-${T}-${S}-00future`)).toBeUndefined();
  });

  it("continues the caller's trace with a span of its own, or starts a root", () => {
    const t = sysevents.newTrace(`00-${T}-${S}-01`);
    expect(hex(t.traceId)).toBe(T);
    expect(hex(t.parentSpanId)).toBe(S);
    expect(hex(t.spanId)).not.toBe(S);
    expect(sysevents.isRoot(t)).toBe(false);
    const r = sysevents.newTrace("garbage");
    expect(sysevents.isRoot(r)).toBe(true);
    expect(r.flags).toBe(1);
    expect(r.traceId.some((b) => b !== 0)).toBe(true);
    expect(hex(sysevents.newTrace(undefined).traceId)).not.toBe(hex(r.traceId));
  });
});

describe("configuration", () => {
  it("reads Go's durations", () => {
    expect(sysevents.parseDuration("1s")).toBe(1_000_000_000n);
    expect(sysevents.parseDuration("250ms")).toBe(250_000_000n);
    expect(sysevents.parseDuration("1m30s")).toBe(90_000_000_000n);
    expect(sysevents.parseDuration("1.5h")).toBe(5_400_000_000_000n);
    expect(sysevents.parseDuration("300µs")).toBe(300_000n);
    expect(sysevents.parseDuration("2us")).toBe(2000n);
    expect(sysevents.parseDuration(".5s")).toBe(500_000_000n);
    expect(sysevents.parseDuration("-1s")).toBe(-1_000_000_000n);
    expect(sysevents.parseDuration("0")).toBe(0n);
    for (const bad of ["", "1", "s", "1x", "1.s.", ".s", "+", "9999999999h"]) expect(sysevents.parseDuration(bad), bad).toBeUndefined();
  });

  it("reads the W17_SYSEVENTS* environment as Go's ConfigFromEnv", () => {
    expect(sysevents.configFromEnv("svc", {})).toEqual([{ service: "svc", metricsIntervalMs: 15_000 }, true]);
    const [cfg, on] = sysevents.configFromEnv("svc", {
      W17_SYSEVENTS: "ON",
      W17_SYSEVENTS_OVERLOAD: "slow",
      W17_SYSEVENTS_HARD_MAX: "100",
      W17_SYSEVENTS_START_THROTTLE: "10",
      W17_SYSEVENTS_BATCH_BYTES: "4096",
      W17_SYSEVENTS_BATCH_WAIT: "250ms",
      W17_SYSEVENTS_QUEUES: "4",
    });
    expect(on).toBe(true);
    expect(cfg).toEqual({
      service: "svc",
      overload: "slow",
      hardMax: 100,
      startThrottle: 10,
      batchBytes: 4096,
      batchWaitMs: 250,
      queues: 4,
      metricsIntervalMs: 15_000,
    });
    for (const off of ["off", "false", "0", "no"]) expect(sysevents.configFromEnv("s", { W17_SYSEVENTS: off })[1]).toBe(false);
    // What does not parse keeps its default, and system events stay on.
    const [bad, stillOn] = sysevents.configFromEnv("s", {
      W17_SYSEVENTS: "maybe",
      W17_SYSEVENTS_OVERLOAD: "explode",
      W17_SYSEVENTS_HARD_MAX: "-3",
      W17_SYSEVENTS_QUEUES: "x",
      W17_SYSEVENTS_BATCH_WAIT: "-1s",
    });
    expect(stillOn).toBe(true);
    expect(bad).toEqual({ service: "s", metricsIntervalMs: 15_000 });
  });

  it("fills the defaults and clamps as Go's withDefaults", () => {
    const d = sysevents.withDefaults({ service: "s" });
    expect(d).toMatchObject({ hardMax: 65536, startThrottle: 32768, queues: 1, overload: "drop", slowWaitMs: 50, batchBytes: 262144, batchWaitMs: 1000, retryMinMs: 100, retryMaxMs: 10_000 });
    expect(d.instance).not.toBe("");
    const c = sysevents.withDefaults({ service: "s", hardMax: 4, startThrottle: 9, queues: 9, retryMinMs: 50, retryMaxMs: 10 });
    expect(c).toMatchObject({ startThrottle: 4, queues: 4, retryMaxMs: 50 });
  });

  it("the manifest's system_events names the service; absent, the bundle does", () => {
    const base = { format: 2, domain: "notes", env_prefix: "NOTES", language: "typescript", register: { path: "x" } };
    expect(fromObject(base).systemEvents).toBeNull();
    expect(fromObject({ ...base, system_events: { service: "notes-biz", later: 1 } }).systemEvents).toEqual({ service: "notes-biz" });
    expect(() => fromObject({ ...base, system_events: "x" })).toThrow(/system_events must be an object/);
  });
});

describe("the recorder", () => {
  it("closes a batch at BatchBytes", async () => {
    const sink = new GateSink(true);
    const r = new sysevents.Recorder({ service: "svc", instance: "i-1", batchBytes: 1, batchWaitMs: 60_000 }, sink);
    await record(r);
    await record(r);
    expect(await settled(() => sink.batches.length === 2)).toBe(true);
    expect(sink.batches[0]!.service).toBe("svc");
    expect(sink.batches[0]!.instance).toBe("i-1");
    expect(sink.batches[0]!.events).toHaveLength(1);
    await r.close(1000);
  });

  it("closes a batch BatchWait after its first event", async () => {
    const sink = new GateSink(true);
    const r = new sysevents.Recorder({ service: "svc", batchWaitMs: 40 }, sink);
    for (let i = 0; i < 5; i++) await record(r);
    await sleep(10);
    expect(sink.batches).toHaveLength(0);
    expect(await settled(() => sink.batches.length === 1)).toBe(true);
    expect(sink.batches[0]!.events).toHaveLength(5);
    expect(r.stats()).toMatchObject({ enqueued: 5, batches: 1, written: 5, dropped: 0 });
    await r.close(1000);
  });

  it("splits the queue by type id", async () => {
    const sink = new GateSink(true);
    const r = new sysevents.Recorder({ service: "svc", queues: 3, batchWaitMs: 5 }, sink);
    await record(r, "/a.S/One");
    await record(r, "/a.S/Two");
    await record(r, "/a.S/Three");
    await r.close(1000);
    expect(sink.events().map((e) => e.typeId).sort()).toEqual(
      ["/a.S/One", "/a.S/Two", "/a.S/Three"].map(sysevents.typeId).sort(),
    );
  });

  it("retries a failed write with backoff", async () => {
    const sink = new GateSink(true);
    sink.failing = 2;
    const r = new sysevents.Recorder({ service: "svc", batchWaitMs: 1, retryMinMs: 5, retryMaxMs: 10 }, sink);
    await record(r);
    expect(await settled(() => sink.batches.length === 1)).toBe(true);
    expect(r.stats()).toMatchObject({ writeFailures: 2, batches: 1, written: 1 });
    await r.close(1000);
  });

  it("OverloadDrop: a full queue drops, and the count rides on the next batch", async () => {
    const sink = new GateSink();
    const r = new sysevents.Recorder({ service: "svc", hardMax: 2, startThrottle: 2, batchBytes: 1 }, sink);
    await record(r); // taken by the writer, stuck in the sink
    await sleep(5);
    await record(r);
    await record(r); // the queue is full now
    await record(r); // dropped
    expect(r.stats()).toMatchObject({ enqueued: 3, dropped: 1 });
    sink.open();
    expect(await settled(() => sink.batches.length === 3)).toBe(true);
    expect(sink.batches.map((b) => b.dropped)).toEqual([0, 1, 0]);
    await r.close(1000);
  });

  it("OverloadSlow: a call waits SlowWait for room, then RESOURCE_EXHAUSTED before its handler", async () => {
    const sink = new GateSink();
    const r = new sysevents.Recorder({ service: "svc", hardMax: 1, overload: "slow", slowWaitMs: 30, batchBytes: 1 }, sink);
    await record(r); // taken by the writer, stuck
    await sleep(5);
    const held = await r.admit("/x.S/M", new Context()); // the one slot
    const t0 = performance.now();
    const e = await r.admit("/x.S/M", new Context()).then(() => undefined, (err: unknown) => err);
    expect(e).toBeInstanceOf(StatusError);
    expect((e as StatusError).code).toBe(Code.RESOURCE_EXHAUSTED);
    expect((e as StatusError).message).toBe("the server is overloaded: try again later");
    expect(performance.now() - t0).toBeGreaterThanOrEqual(25);
    // Room that comes within SlowWait lets the call in.
    const waiting = r.admit("/x.S/M", new Context().withTimeout(1000));
    r.enqueue(held, { kind: 1, md: new Metadata(), code: 0, error: "", in: 0, out: 0 });
    sink.open();
    await expect(waiting).resolves.toMatchObject({ slot: true });
    // A caller that goes away while waiting answers its own error.
    const gone = new Context().withTimeout(5);
    const sink2 = new GateSink();
    const r2 = new sysevents.Recorder({ service: "svc", hardMax: 1, overload: "slow", slowWaitMs: 500, batchBytes: 1 }, sink2);
    await r2.admit("/x.S/M", new Context());
    const e2 = await r2.admit("/x.S/M", gone).then(() => undefined, (err: unknown) => err);
    expect((e2 as StatusError).code).toBe(Code.DEADLINE_EXCEEDED);
    expect(r.stats().dropped).toBe(1);
    sink2.open();
    await r.close(1000);
    await r2.close(1000);
  });

  it("filters the metadata as an event envelope's: no credential, no transaction key", async () => {
    const sink = new GateSink(true);
    const r = new sysevents.Recorder({ service: "svc", batchWaitMs: 1 }, sink);
    await record(r, "/x.S/M", new Metadata({ authorization: "Bearer x", "w17-tx-id": "tx", "x-api-key": "k", "x-custom": "c", "x-w17-scope-org_id": "o" }));
    await record(r, "/x.S/M", new Metadata());
    await r.close(1000);
    const [withMd, without] = sink.events();
    expect(withMd!.metadata).toEqual({ "x-custom": "c", "x-w17-scope-org_id": "o" });
    expect(without!.metadata).toEqual({});
  });

  it("close writes what is queued; a stuck sink is abandoned at the deadline and counted", async () => {
    const sink = new GateSink(true);
    const r = new sysevents.Recorder({ service: "svc", batchWaitMs: 60_000 }, sink);
    for (let i = 0; i < 3; i++) await record(r);
    expect(await r.close(1000)).toBe(true);
    expect(sink.events()).toHaveLength(3);
    // Closed: nothing more is taken.
    await record(r);
    expect(r.stats()).toMatchObject({ enqueued: 3, dropped: 1 });

    const stuck = new GateSink();
    const r2 = new sysevents.Recorder({ service: "svc", batchWaitMs: 60_000 }, stuck);
    for (let i = 0; i < 4; i++) await record(r2);
    expect(await r2.close(30)).toBe(false);
    expect(r2.stats()).toMatchObject({ enqueued: 4, dropped: 4, written: 0 });
  });

  it("open: off, no broker, and one queue per process", async () => {
    const off = await sysevents.open("s", "business", { natsDsn: "nats://x", env: { W17_SYSEVENTS: "off" } });
    expect(off.recorder).toBeUndefined();
    const none = await sysevents.open("s", "business", { env: {} });
    expect(none.recorder).toBeUndefined();
    const sink = new GateSink(true);
    const a = await sysevents.open("s", "business", { natsDsn: "mem://", domain: "d", env: { W17_SYSEVENTS_BATCH_WAIT: "5ms" }, sink });
    const b = await sysevents.open("s2", "storage", { natsDsn: "mem://", domain: "d", env: {}, sink: new GateSink(true) });
    expect(a.recorder!.origin).toBe("business");
    expect(b.recorder!.origin).toBe("storage");
    expect(b.recorder!.config).toBe(a.recorder!.config);
    await a.close(1000); // not the last: still recording
    expect(b.recorder!.closed).toBe(false);
    await record(b.recorder!);
    await b.close(1000);
    expect(b.recorder!.closed).toBe(true);
    expect(sink.events().filter((e) => e.kind !== sysevents.KIND_METRICS).map((e) => e.origin)).toEqual(["storage"]);
  });
});

// --- the served path ----------------------------------------------------------

class Storage {
  async InsertNote(): Promise<AnyMessage> {
    throw new StatusError(Code.UNIMPLEMENTED, "not here");
  }
  async ListNotes(): Promise<AnyMessage> {
    throw new StatusError(Code.UNIMPLEMENTED, "not here");
  }
  async Inspect(ctx: Context): Promise<AnyMessage> {
    return msg("InspectResponse")({ headers: [...ctx.incoming].map(([key, values]) => msg("Header")({ key, values: [...values] })) });
  }
}

class Notes {
  whoami = 0;
  readonly storage: ServiceClient;
  constructor(storage: ServiceClient) {
    this.storage = storage;
  }
  async Inspect(ctx: Context, req: AnyMessage): Promise<AnyMessage> {
    return this.storage.Inspect(ctx, req);
  }
  async Whoami(ctx: Context): Promise<AnyMessage> {
    this.whoami++;
    return msg("WhoamiResponse")({ userId: hex(sysevents.traceFromContext(ctx)!.spanId), tokenRepr: "token-SECRET" });
  }
  async Refuse(): Promise<AnyMessage> {
    throw forUser(Code.FAILED_PRECONDITION, "NOTE_LOCKED", "This note is locked.", "text", "note 7 is locked");
  }
  async *Relay(_ctx: Context, requests: AsyncIterable<AnyMessage>): AsyncGenerator<AnyMessage> {
    for await (const r of requests) yield msg("Note")({ text: r.text });
  }
  async CreateNote(): Promise<AnyMessage> {
    throw new StatusError(Code.UNIMPLEMENTED, "not here");
  }
  async CreateNotes(): Promise<AnyMessage> {
    throw new StatusError(Code.UNIMPLEMENTED, "not here");
  }
  async ListNotes(): Promise<AnyMessage> {
    throw new StatusError(Code.UNIMPLEMENTED, "not here");
  }
  async Sleep(): Promise<AnyMessage> {
    throw new StatusError(Code.UNIMPLEMENTED, "not here");
  }
  async TxErrors(): Promise<AnyMessage> {
    throw new StatusError(Code.UNIMPLEMENTED, "not here");
  }
  async Echo(): Promise<AnyMessage> {
    throw new StatusError(Code.UNIMPLEMENTED, "not here");
  }
  async AttachFile(): Promise<AnyMessage> {
    throw new StatusError(Code.UNIMPLEMENTED, "not here");
  }
}

async function listen(reg: Registry): Promise<[Server, number]> {
  const s = new Server();
  reg.addTo(s);
  const port = await new Promise<number>((res, rej) =>
    s.bindAsync("127.0.0.1:0", ServerCredentials.createInsecure(), (e, p) => (e ? rej(e) : res(p))),
  );
  return [s, port];
}

describe("metrics snapshots and outbound calls", () => {
  it("reads the metrics interval, W17_ENV and W17_SERVICE_VERSION", () => {
    const [cfg] = sysevents.configFromEnv("s", {
      W17_SYSEVENTS_METRICS_INTERVAL: "250ms",
      W17_ENV: " staging ",
      W17_SERVICE_VERSION: "v1.2.3",
    });
    expect(cfg).toMatchObject({ metricsIntervalMs: 250, environment: "staging", serviceVersion: "v1.2.3" });
    for (const off of ["off", "0", "false", "no"]) {
      expect(sysevents.configFromEnv("s", { W17_SYSEVENTS_METRICS_INTERVAL: off })[0].metricsIntervalMs).toBe(0);
    }
    expect(sysevents.configFromEnv("s", { W17_SYSEVENTS_METRICS_INTERVAL: "soon" })[0].metricsIntervalMs).toBe(15_000);
    // The Config itself has no metrics loop unless asked (Go's zero value).
    expect(sysevents.withDefaults({ service: "s" }).metricsIntervalMs).toBe(0);
  });

  it("a snapshot every interval and one more at close, in batches stamped with the build", async () => {
    const reg = new metrics.Registry();
    const sink = new GateSink(true);
    const r = new sysevents.Recorder(
      { service: "metrics-svc", origin: "business", batchWaitMs: 5, metricsIntervalMs: 30, metrics: reg, environment: "prod", serviceVersion: "v9" },
      sink,
    );
    await record(r);
    expect(await settled(() => sink.events().filter((e) => e.kind === sysevents.KIND_METRICS).length >= 2)).toBe(true);
    const n = sink.events().filter((e) => e.kind === sysevents.KIND_METRICS).length;
    expect(await r.close(1000)).toBe(true);
    const snaps = sink.events().filter((e) => e.kind === sysevents.KIND_METRICS);
    expect(snaps.length).toBeGreaterThan(n);
    const last = snaps.at(-1)!;
    expect(last.origin).toBe("business");
    expect(last.typeId).toBe(0n);
    expect(last.metrics.startUnixNano).toBe(reg.startUnixNano);
    const enq = (last.metrics.series as AnyMessage[]).find((s) => s.name === "w17.sysevents.enqueued" && s.attributes.service === "metrics-svc")!;
    expect(enq.unit).toBe("{event}");
    expect(enq.value.case).toBe("intValue");
    expect(enq.value.value).toBeGreaterThanOrEqual(2n);
    expect((last.metrics.series as AnyMessage[]).some((s) => s.name === "w17.sysevents.batches")).toBe(true);
    for (const b of sink.batches) expect([b.environment, b.serviceVersion]).toEqual(["prod", "v9"]);
  });

  it("a snapshot is not sampled out by the overload rule", async () => {
    const sink = new GateSink();
    const r = new sysevents.Recorder({ service: "s", hardMax: 4, startThrottle: 1, batchBytes: 1, metricsIntervalMs: 3_600_000 }, sink);
    await record(r); // the writer holds it at the gate
    await sleep(5);
    await record(r); // depth 0: admitted
    await record(r); // depth 1, the throttle's start: kept
    const random = Math.random;
    Math.random = () => 0.999;
    try {
      await record(r); // sampled out
    } finally {
      Math.random = random;
    }
    expect(r.stats().dropped).toBe(1);
    expect(r.recordMetrics()).toBe(true);
    sink.open();
    expect(await r.close(2000)).toBe(true);
    expect(sink.events().filter((e) => e.kind === sysevents.KIND_METRICS).length).toBe(2);
  });

  it("an outbound call is a child of the call, carrying its trace", async () => {
    const sink = new GateSink(true);
    const r = new sysevents.Recorder({ service: "s", origin: "business", batchWaitMs: 5 }, sink);
    const restore = sysevents.setProcess(r);
    const call = await r.admit("/x.S/M", new Context({ incoming: { traceparent: "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01" } }));
    let t: sysevents.Trace;
    try {
      const hctx = sysevents.withTrace(new Context(), call.trace);
      const [octx, ob] = sysevents.startOutbound(hctx, "quotes", {
        method: "GET",
        urlTemplate: "/q/{id}",
        serverAddress: "api.example",
        attrs: { n: 2 },
      });
      expect(sysevents.outboundFromContext(octx)).toBe(ob);
      t = sysevents.traceFromContext(octx)!;
      expect(hex(t.traceId)).toBe(hex(call.trace.traceId));
      expect(hex(t.parentSpanId)).toBe(hex(call.trace.spanId));
      expect(octx.outgoing.first("traceparent")).toBe(sysevents.traceparent(t));
      ob!.setAttempts(2);
      ob!.setHttpStatus(503);
      ob!.note("egress.retry", { attempt: 1 });
      ob!.setAttrs({ ok: true });
      ob!.end(new StatusError(Code.UNAVAILABLE, "upstream 503"));
      ob!.end(); // only the first end counts
    } finally {
      restore();
    }
    await r.close(1000);
    const evs = sink.events().filter((e) => e.kind === sysevents.KIND_CLIENT);
    expect(evs).toHaveLength(1);
    const ev = evs[0]!;
    expect(hex(ev.spanId)).toBe(hex(t.spanId));
    expect(hex(ev.parentSpanId)).toBe(hex(call.trace.spanId));
    expect([ev.code, ev.error, ev.origin]).toEqual([Code.UNAVAILABLE, "upstream 503", "business"]);
    const o = ev.outbound;
    expect([o.peer, o.method, o.urlTemplate, o.serverAddress, o.name]).toEqual(["quotes", "GET", "/q/{id}", "api.example", "quotes GET /q/{id}"]);
    expect([o.attempts, o.httpStatus]).toEqual([2, 503]);
    expect(o.attributes).toEqual({ n: "2", ok: "true" });
    expect((o.notes as AnyMessage[]).map((n) => [n.name, n.attrs])).toEqual([["egress.retry", { attempt: "1" }]]);
    expect(ev.durationNanos).toBeGreaterThan(0n);
  });

  it("an outbound call without a recorder records nothing; without a parent it is a root", async () => {
    const restore = sysevents.setProcess(undefined);
    try {
      const ctx = new Context();
      expect(sysevents.startOutbound(ctx, "x")).toEqual([ctx, undefined]);
      const sink = new GateSink(true);
      const r = new sysevents.Recorder({ service: "s", batchWaitMs: 5 }, sink);
      sysevents.setProcess(r);
      const [octx, ob] = sysevents.startOutbound(ctx, "x");
      expect(sysevents.isRoot(sysevents.traceFromContext(octx)!)).toBe(true);
      ob!.end();
      await r.close(1000);
      const [ev] = sink.events().filter((e) => e.kind === sysevents.KIND_CLIENT);
      expect([ev!.parentSpanId.length, ev!.code, ev!.outbound.name]).toEqual([0, 0, "x"]);
      expect(sysevents.startOutbound(ctx, "x")).toEqual([ctx, undefined]); // closed
    } finally {
      restore();
    }
  });
});

describe("in-process metrics", () => {
  const series = (r: metrics.Registry, name: string, attrs: Record<string, string>) =>
    r.snapshot().series.find((s) => s.name === name && JSON.stringify(s.attributes) === JSON.stringify(attrs));

  it("a counter sums per attribute set whatever their order; a negative add is ignored", () => {
    const r = new metrics.Registry();
    const c = r.counter("w17.test.calls", "{call}", "Calls.");
    const bound = c.bind({ route: "a" });
    for (let i = 0; i < 10; i++) {
      bound.add(1);
      c.add(2, { route: "b", method: "GET" });
      c.add(1, { method: "GET", route: "b" });
    }
    expect(series(r, "w17.test.calls", { route: "a" })!.intValue).toBe(10n);
    expect(series(r, "w17.test.calls", { method: "GET", route: "b" })!.intValue).toBe(30n);
    c.add(-5, { route: "a" });
    expect(bound.value).toBe(10);
  });

  it("a histogram's buckets, sum and count; a gauge's last value", () => {
    const r = new metrics.Registry();
    const h = r.histogram("w17.test.wait", "s", "Wait.", [0.1, 1, 10]);
    for (const v of [0.05, 0.1, 0.5, 1, 5, 10, 11, NaN]) h.record(v, { k: "v" });
    const s = series(r, "w17.test.wait", { k: "v" })!;
    expect([s.kind, s.unit, s.description]).toEqual([metrics.KIND_HISTOGRAM, "s", "Wait."]);
    expect(s.histogram!.bucketCounts).toEqual([2n, 2n, 2n, 1n]);
    expect(s.histogram!.count).toBe(7n);
    expect(s.histogram!.sum).toBeCloseTo(27.65);
    expect(r.histogram("w17.test.default", "", "").desc.bounds).toEqual(metrics.DEFAULT_BOUNDS);
    expect(metrics.DURATION_BOUNDS).toEqual([0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.25, 0.5, 0.75, 1, 2.5, 5, 7.5, 10]);
    const g = r.gauge("w17.test.depth", "{item}", "Depth.");
    g.set(5);
    g.set(3);
    expect(series(r, "w17.test.depth", {})!.intValue).toBe(3n);
  });

  it("the same name is the same instrument; a clash of kinds is never reported", () => {
    const r = new metrics.Registry();
    const a = r.counter("x", "", "");
    expect(r.counter("x", "", "")).toBe(a);
    r.gauge("x", "", "").set(9);
    a.add(1);
    expect(r.snapshot().series.map((s) => [s.kind, s.intValue])).toEqual([[metrics.KIND_COUNTER, 1n]]);
  });

  it("a mirror takes every measurement of existing and later instruments", () => {
    const r = new metrics.Registry();
    const seen: unknown[] = [];
    const c = r.counter("c", "", "", { scope: "sc" });
    r.setMirror({
      counter: (d) => (n, a) => seen.push([d.name, d.scope, n, a]),
      histogram: (d) => (v, a) => seen.push([d.name, d.scope, v, a]),
      gauge: () => undefined,
    });
    c.add(1, { k: "v" });
    r.histogram("h", "", "").record(0.5);
    r.gauge("g", "", "").set(1);
    expect(seen).toEqual([
      ["c", "sc", 1, { k: "v" }],
      ["h", "", 0.5, {}],
    ]);
    r.setMirror(undefined);
    c.add(1);
    expect(seen).toHaveLength(2);
  });
});

describe("served calls", () => {
  let servers: Server[] = [];
  let conns: Conn[] = [];
  let client: ServiceClient;
  let reg: Registry;
  let notes: Notes;
  let sink: GateSink;
  const T = "4bf92f3577b34da6a3ce929d0e0e4736";
  const S = "00f067aa0ba902b7";

  beforeAll(async () => {
    // The process's redaction plans, as the runtime registers them: the
    // suite manifest's (WhoamiResponse.token_repr left out).
    redact.register(fromObject(JSON.parse(readFileSync(MANIFEST, "utf8"))).redactionPlans!);
    const p = pool();
    const sreg = new Registry(p);
    sreg.register("conformance.v1.NoteStorage", new Storage());
    const [ssrv, sport] = await listen(sreg);
    const sconn = new Conn(`127.0.0.1:${sport}`, { tls: false });
    sink = new GateSink(true);
    reg = new Registry(p, { recorder: new sysevents.Recorder({ service: "notes-business", origin: "business", batchWaitMs: 5 }, sink) });
    notes = new Notes(new ServiceClient(sconn, "conformance.v1.NoteStorage", p));
    reg.register("conformance.v1.NoteService", notes);
    const [bsrv, bport] = await listen(reg);
    const bconn = new Conn(`127.0.0.1:${bport}`, { tls: false });
    servers = [ssrv, bsrv];
    conns = [sconn, bconn];
    client = new ServiceClient(bconn, "conformance.v1.NoteService", p);
  });

  afterAll(async () => {
    for (const c of conns) c.close();
    await Promise.all(servers.map((s) => new Promise<void>((r) => s.tryShutdown(() => r()))));
  });

  const marked = (m: string) =>
    new Context({ outgoing: { "x-case": m, "x-custom": "c", authorization: "Bearer must-not-ride" } }).withTimeout(5000);
  async function find(m: string): Promise<AnyMessage> {
    expect(await settled(() => sink.events().some((e) => e.metadata["x-case"] === m), 3000)).toBe(true);
    return sink.events().find((e) => e.metadata["x-case"] === m)!;
  }

  it("a unary call: the request, the response, the caller's trace continued, storage its child", async () => {
    const ctx = marked("unary").withOutgoing(marked("unary").outgoing.withSet("traceparent", `00-${T}-${S}-01`));
    const req = msg("InspectRequest")({ staleOutgoing: false });
    const resp = await client.Inspect(ctx, req);
    const ev = await find("unary");
    expect(ev.typeId).toBe(sysevents.typeId("/conformance.v1.NoteService/Inspect"));
    expect(ev.kind).toBe(sysevents.KIND_UNARY);
    expect(ev.code).toBe(0);
    expect(ev.origin).toBe("business");
    expect(hex(ev.traceId)).toBe(T);
    expect(hex(ev.parentSpanId)).toBe(S);
    expect(ev.durationNanos).toBeGreaterThan(0n);
    const now = BigInt(Date.now()) * 1_000_000n;
    expect(ev.startUnixNano > now - 10_000_000_000n && ev.startUnixNano <= now).toBe(true);
    expect(msg("InspectRequest").fromBinary(ev.request).staleOutgoing).toBe(false);
    const back = msg("InspectResponse").fromBinary(ev.response);
    expect(back.headers.length).toBe(resp.headers.length);
    expect(ev.metadata["x-custom"]).toBe("c");
    expect(ev.metadata.authorization).toBeUndefined();
    const seen = Object.fromEntries((resp.headers as AnyMessage[]).map((h) => [h.key, h.values]));
    expect(seen.traceparent).toEqual([`00-${T}-${hex(ev.spanId)}-01`]);
    // Called with no chain: none recorded, storage called under this tier's origin.
    expect(ev.chain).toEqual([]);
    expect(seen["w17-origins"]).toEqual(["business"]);
  });

  it("a call made under a chain records it and passes it on with its origin", async () => {
    const ctx = marked("chain").withOutgoing(marked("chain").outgoing.withSet("w17-origins", "rest"));
    const resp = await client.Inspect(ctx, msg("InspectRequest")({ staleOutgoing: false }));
    const ev = await find("chain");
    expect(ev.chain).toEqual(["rest"]);
    expect(ev.metadata["w17-origins"]).toBeUndefined();
    const seen = Object.fromEntries((resp.headers as AnyMessage[]).map((h) => [h.key, h.values]));
    expect(seen["w17-origins"]).toEqual(["rest,business"]);
  });

  it("a root call, and the handler reads its trace", async () => {
    const resp = await client.Whoami(marked("root"), msg("WhoamiRequest")());
    const ev = await find("root");
    expect(ev.parentSpanId).toHaveLength(0);
    expect(ev.traceId).toHaveLength(16);
    expect(resp.userId).toBe(hex(ev.spanId));
    // The response through its plan: token_repr, which the caller got, is
    // left out.
    expect(resp.tokenRepr).toBe("token-SECRET");
    const back = msg("WhoamiResponse").fromBinary(ev.response);
    expect(back.userId).toBe(resp.userId);
    expect(back.tokenRepr).toBe("");
    expect(Buffer.from(ev.response).includes("token-SECRET")).toBe(false);
  });

  it("a failed call: the code and message the caller got, no response", async () => {
    const e = await client.Refuse(marked("error"), msg("RefuseRequest")()).then(() => undefined, (err: unknown) => err);
    const ev = await find("error");
    expect(ev.code).toBe(Code.FAILED_PRECONDITION);
    expect(ev.error).toBe("NoteService.Refuse: note 7 is locked");
    expect((e as { details?: string; message: string }).message).toContain(ev.error);
    // RefuseRequest is empty: its encoding is no bytes.
    expect(ev.request).toHaveLength(0);
    expect(ev.response).toHaveLength(0);
  });

  it("a bidi stream: KIND_STREAM, the counts, no bodies", async () => {
    const got: string[] = [];
    const reqs = ["a", "b", "c"].map((text) => msg("CreateNoteRequest")({ text }));
    for await (const n of client.Relay(marked("stream"), reqs) as AsyncIterable<AnyMessage>) got.push(n.text);
    expect(got).toEqual(["a", "b", "c"]);
    const ev = await find("stream");
    expect(ev.kind).toBe(sysevents.KIND_STREAM);
    expect([ev.messagesIn, ev.messagesOut]).toEqual([3, 3]);
    expect(ev.request).toHaveLength(0);
    expect(ev.response).toHaveLength(0);
    expect(ev.typeId).toBe(sysevents.typeId("/conformance.v1.NoteService/Relay"));
  });

  it("OverloadSlow at a full queue answers RESOURCE_EXHAUSTED without running the handler", async () => {
    const stuck = new GateSink();
    const before = reg.recorder;
    const r = new sysevents.Recorder({ service: "s", hardMax: 1, overload: "slow", slowWaitMs: 20, batchBytes: 1 }, stuck);
    reg.recorder = r;
    try {
      await r.admit("/x.S/M", new Context()); // holds the one slot
      const n = notes.whoami;
      const e = await client.Whoami(marked("full"), msg("WhoamiRequest")()).then(() => undefined, (err: unknown) => err);
      expect((e as { code: number }).code).toBe(Code.RESOURCE_EXHAUSTED);
      expect(notes.whoami).toBe(n);
    } finally {
      reg.recorder = before;
      stuck.open();
      await r.close(100);
    }
  });
});

// go/lib/sysevents/chain_test.go
describe("the chain", () => {
  it("an inner node records its chain and extends it; its outbound calls carry the same", async () => {
    const sink = new GateSink(true);
    const r = new sysevents.Recorder({ service: "orders", origin: "business", batchWaitMs: 5 }, sink);
    const restore = sysevents.setProcess(r);
    try {
      const md = new Metadata({ "w17-origins": "rest" });
      const root = new Context({ incoming: md, outgoing: { "w17-origins": "stale" } });
      const a = await r.admit("/x.S/M", root);
      expect(a.chain).toEqual(["rest"]);
      const hctx = r.handlerContext(root, a);
      expect(hctx.outgoing.getAll(sysevents.ORIGINS_KEY)).toEqual(["rest,business"]);
      expect(sysevents.chainFromContext(hctx)).toEqual(["rest", "business"]);
      const [, ob] = sysevents.startOutbound(hctx, "payments", { method: "POST" });
      ob!.end();
      r.enqueue(a, { kind: sysevents.KIND_UNARY, md, code: 0, error: "", in: 0, out: 0 });
    } finally {
      restore();
    }
    await r.close(1000);
    const server = sink.events().find((e) => e.kind === sysevents.KIND_UNARY)!;
    const client = sink.events().find((e) => e.kind === sysevents.KIND_CLIENT)!;
    expect(server.chain).toEqual(["rest"]);
    expect(server.metadata["w17-origins"]).toBeUndefined();
    expect(client.chain).toEqual(["rest", "business"]);
  });

  it("no incoming chain: none recorded, the handler's calls carry the origin; none outside a call", async () => {
    const r = new sysevents.Recorder({ service: "s", origin: "business", batchWaitMs: 5 }, new GateSink(true));
    const a = await r.admit("/x.S/M", new Context());
    expect(a.chain).toEqual([]);
    const hctx = r.handlerContext(new Context(), a);
    expect(hctx.outgoing.first("w17-origins")).toBe("business");
    expect(sysevents.chainFromContext(new Context())).toEqual([]);
    await r.close(1000);
  });

  it.each<[string, string[]]>([
    ["", []],
    ["rest", ["rest"]],
    ["rest,business", ["rest", "business"]],
    ["rest,Bad,storage", ["rest"]],
    ["rest,,storage", ["rest"]],
    ["rest, business", ["rest"]],
    ["a,".repeat(40), Array<string>(sysevents.MAX_CHAIN).fill("a")],
    ["r" + "x".repeat(32), []],
  ])("an incoming %j is bounded", (v, want) => {
    expect(sysevents.incomingChain(new Metadata({ "w17-origins": v }))).toEqual(want);
  });

  it("the first value wins; a full chain is not extended", () => {
    expect(sysevents.incomingChain(new Metadata([["w17-origins", "rest"], ["w17-origins", "storage"]]))).toEqual(["rest"]);
    const full = Array<string>(sysevents.MAX_CHAIN).fill("a");
    expect(sysevents.under(full, "b")).toHaveLength(sysevents.MAX_CHAIN);
    expect(sysevents.under(["rest"], "Not-a-token")).toEqual(["rest"]);
  });
});
