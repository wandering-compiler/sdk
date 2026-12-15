/**
 * System events: every call the tier serves becomes ONE `w17.sysevents.SystemEvent`
 * — its request and response (redacted, below), timing, outcome, trace
 * context and the gateway-verified metadata — batched into `SystemEvents` and written to the
 * domain's broker, wire-compatible with sdk/go's recorder (go/lib/sysevents):
 * channel `w17-system`, topic `sysevents.<service>`, stream max age 24h,
 * origin `business`.
 *
 * Redacted at the source: a unary call's request and response are encoded
 * through the redaction plans the compiler generates per message type (the
 * `sensitive` and credential fields left out, at any depth), which the
 * manifest's `redaction` section carries and the runtime registers into
 * `redact.defaultSet` — the encoding sdk/go's `redact.Set.Append` writes. A
 * message of a type without a plan is not written at all (deny by default),
 * nor are unknown fields, extensions or `Any`/`Struct`/`Value`/`ListValue`:
 * the stream never holds a secret such as a token shown once at its
 * creation. A failed call carries its request and no response; a stream
 * carries its message counts and no bodies.
 *
 * The request path takes one step: the server hands the recorder the
 * request and response messages, the incoming metadata, the trace and the
 * timing — references, nothing encoded. One background writer per queue
 * encodes each message through its plan, filters the metadata as an event envelope is
 * filtered (`events.metadataFromContext`: no credential, no transaction
 * key), closes a batch at `W17_SYSEVENTS_BATCH_BYTES` or
 * `W17_SYSEVENTS_BATCH_WAIT` after its first event, and writes it, retrying
 * with backoff while the broker fails. Meanwhile the queue fills and the
 * overload rule (`W17_SYSEVENTS_OVERLOAD`) decides what a call does at a
 * full queue: `drop` (the default) drops the event, `slow` waits up to 50 ms
 * for room and then answers RESOURCE_EXHAUSTED without running the handler.
 *
 * One recorder per process: every node a process serves records into the
 * same queue ({@link open} shares it).
 *
 * The trace context is read from the incoming `traceparent` (a new root
 * without one) and the handler's calls carry `traceparent` naming the call's
 * span as their parent. Each call also records its chain
 * (`SystemEvent.chain`): the origins of the calls it was made under, the
 * edge first, read from the incoming `w17-origins` ({@link ORIGINS_KEY}).
 * The handler's outgoing calls carry `w17-origins` with the recorder's own
 * origin added, so the callee records `[..., "business"]`;
 * {@link chainFromContext} returns it, and an outbound call
 * ({@link startOutbound}) records it as its chain.
 *
 * Besides the calls, the recorder records the process's in-process metrics
 * (`metrics.DEFAULT`: its own `w17.sysevents.*` counters among them) as a
 * `KIND_METRICS` event every `W17_SYSEVENTS_METRICS_INTERVAL` (15 s; `off`
 * turns it off) and once more at the drain — never dropped by the overload
 * rule — and each call the tier makes through the business companion (an
 * egress client, a file store) as a `KIND_CLIENT` event, a child of the call
 * that made it ({@link startOutbound}). Every batch carries `W17_ENV` and
 * `W17_SERVICE_VERSION` (`SystemEvents.environment`, `.service_version`).
 */

import { randomFillSync } from "node:crypto";
import { hostname } from "node:os";
import { performance } from "node:perf_hooks";
import { create, toBinary, type DescMessage, type Message } from "@bufbuild/protobuf";
import { BinaryWriter, WireType } from "@bufbuild/protobuf/wire";
import { Context, type Metadata } from "./context.js";
import { getDefaultPool } from "./descriptors.js";
import * as redact from "./redact.js";
import { Code, StatusError } from "./errors.js";
import * as events from "./events.js";
import * as metrics from "./metrics.js";
import * as observability from "./observability.js";

/** The eventbus channel of system events. */
export const CHANNEL = "w17-system";
/** Every system-event topic starts with it: `sysevents.<service>`. */
export const TOPIC_PREFIX = "sysevents.";
/** The topic a service's batches are written under. */
export function topic(service: string): string {
  return TOPIC_PREFIX + service;
}
/** How long the stream keeps an event (Go's StreamMaxAge), in ms. */
export const STREAM_MAX_AGE_MS = 24 * 3600 * 1000;
/** The origin every event of a business tier carries. */
export const ORIGIN_BUSINESS = "business";
/** The W3C trace context header. */
export const TRACEPARENT_KEY = "traceparent";

export const ENV_ENABLED = "W17_SYSEVENTS";
export const ENV_OVERLOAD = "W17_SYSEVENTS_OVERLOAD";
export const ENV_HARD_MAX = "W17_SYSEVENTS_HARD_MAX";
export const ENV_START_THROTTLE = "W17_SYSEVENTS_START_THROTTLE";
export const ENV_BATCH_BYTES = "W17_SYSEVENTS_BATCH_BYTES";
export const ENV_BATCH_WAIT = "W17_SYSEVENTS_BATCH_WAIT";
export const ENV_QUEUES = "W17_SYSEVENTS_QUEUES";
/** A Go duration, or off. */
export const ENV_METRICS_INTERVAL = "W17_SYSEVENTS_METRICS_INTERVAL";
/** Every batch is stamped with them (SystemEvents.environment, .service_version). */
export const ENV_ENVIRONMENT = "W17_ENV";
export const ENV_SERVICE_VERSION = "W17_SERVICE_VERSION";
/** The metrics interval configFromEnv sets when W17_SYSEVENTS_METRICS_INTERVAL is unset. */
export const DEFAULT_METRICS_INTERVAL_MS = 15_000;

export const DEFAULT_HARD_MAX = 65536;
export const DEFAULT_SLOW_WAIT_MS = 50;
export const DEFAULT_BATCH_BYTES = 256 << 10;
export const DEFAULT_BATCH_WAIT_MS = 1000;
export const DEFAULT_RETRY_MIN_MS = 100;
export const DEFAULT_RETRY_MAX_MS = 10_000;
/** Bounds one sink write; a timed-out attempt is retried like a failed one. */
export const WRITE_TIMEOUT_MS = 30_000;

/** The SystemEvent kinds (w17.sysevents.Kind). */
export const KIND_UNARY = 1;
export const KIND_STREAM = 2;
export const KIND_METRICS = 3;
export const KIND_CLIENT = 4;

export type Overload = "drop" | "slow";

/** A recorder's configuration; a field left undefined (or 0) takes its default. */
export interface Config {
  service: string;
  instance?: string;
  origin?: string;
  hardMax?: number;
  startThrottle?: number;
  queues?: number;
  overload?: Overload;
  slowWaitMs?: number;
  batchBytes?: number;
  batchWaitMs?: number;
  retryMinMs?: number;
  retryMaxMs?: number;
  /**
   * Every this long the process's metrics (metrics' snapshot) are recorded as
   * one KIND_METRICS event, and once more at close; 0 → none (configFromEnv
   * sets DEFAULT_METRICS_INTERVAL_MS).
   */
  metricsIntervalMs?: number;
  /** The registry snapshotted; undefined → metrics.DEFAULT. */
  metrics?: metrics.Registry;
  /** Stamped on every batch; "" leaves them unset. */
  environment?: string;
  serviceVersion?: string;
}

type Resolved = Required<Config>;

/** cfg with its defaults filled and the inconsistent fields clamped (Go's withDefaults). */
export function withDefaults(cfg: Config): Resolved {
  const pos = (v: number | undefined) => (v !== undefined && v > 0 ? v : 0);
  const hardMax = pos(cfg.hardMax) || DEFAULT_HARD_MAX;
  let startThrottle = pos(cfg.startThrottle) || Math.trunc(hardMax / 2);
  if (startThrottle > hardMax) startThrottle = hardMax;
  let queues = pos(cfg.queues) || 1;
  if (queues > hardMax) queues = hardMax;
  const retryMinMs = pos(cfg.retryMinMs) || DEFAULT_RETRY_MIN_MS;
  let retryMaxMs = pos(cfg.retryMaxMs) || DEFAULT_RETRY_MAX_MS;
  if (retryMaxMs < retryMinMs) retryMaxMs = retryMinMs;
  return {
    service: cfg.service,
    instance: cfg.instance || hostname(),
    origin: cfg.origin ?? "",
    hardMax,
    startThrottle,
    queues,
    overload: cfg.overload === "slow" ? "slow" : "drop",
    slowWaitMs: pos(cfg.slowWaitMs) || DEFAULT_SLOW_WAIT_MS,
    batchBytes: pos(cfg.batchBytes) || DEFAULT_BATCH_BYTES,
    batchWaitMs: pos(cfg.batchWaitMs) || DEFAULT_BATCH_WAIT_MS,
    retryMinMs,
    retryMaxMs,
    metricsIntervalMs: pos(cfg.metricsIntervalMs),
    metrics: cfg.metrics ?? metrics.DEFAULT,
    environment: cfg.environment ?? "",
    serviceVersion: cfg.serviceVersion ?? "",
  };
}

// --- the environment (Go's ConfigFromEnv) -----------------------------------

/**
 * The Config of a tier named service from the W17_SYSEVENTS* environment,
 * and whether system events are on (W17_SYSEVENTS is not "off"). A value
 * that does not parse is logged and left at its default: telemetry settings
 * never stop a tier from starting.
 */
export function configFromEnv(service: string, env: Readonly<Record<string, string | undefined>> = process.env): [Config, boolean] {
  const get = (k: string) => (env[k] ?? "").trim();
  const cfg: Config = { service };
  let enabled = true;
  const on = get(ENV_ENABLED).toLowerCase();
  if (["off", "false", "0", "no"].includes(on)) enabled = false;
  else if (!["", "on", "true", "1", "yes"].includes(on)) {
    observability.logger.warn(`sysevents: ${ENV_ENABLED}=${JSON.stringify(on)} is neither on nor off; system events stay on`);
  }
  const ov = get(ENV_OVERLOAD).toLowerCase();
  if (ov === "drop" || ov === "slow") cfg.overload = ov;
  else if (ov !== "") observability.logger.warn(`sysevents: ${ENV_OVERLOAD}=${JSON.stringify(ov)} is neither drop nor slow; using drop`);
  const int = (name: string): number | undefined => {
    const v = get(name);
    if (v === "") return undefined;
    const n = /^[+-]?\d+$/.test(v) ? Number(v) : NaN;
    if (!Number.isSafeInteger(n) || n <= 0) {
      observability.logger.warn(`sysevents: ${name}=${JSON.stringify(v)} is not a positive integer; using the default`);
      return undefined;
    }
    return n;
  };
  const hardMax = int(ENV_HARD_MAX);
  const startThrottle = int(ENV_START_THROTTLE);
  const batchBytes = int(ENV_BATCH_BYTES);
  const queues = int(ENV_QUEUES);
  if (hardMax !== undefined) cfg.hardMax = hardMax;
  if (startThrottle !== undefined) cfg.startThrottle = startThrottle;
  if (batchBytes !== undefined) cfg.batchBytes = batchBytes;
  if (queues !== undefined) cfg.queues = queues;
  const w = get(ENV_BATCH_WAIT);
  if (w !== "") {
    const ns = parseDuration(w);
    if (ns !== undefined && ns > 0n) cfg.batchWaitMs = Number(ns) / 1e6;
    else observability.logger.warn(`sysevents: ${ENV_BATCH_WAIT}=${JSON.stringify(w)} is not a positive duration; using the default`);
  }
  cfg.metricsIntervalMs = DEFAULT_METRICS_INTERVAL_MS;
  const mi = get(ENV_METRICS_INTERVAL).toLowerCase();
  if (["0", "off", "false", "no"].includes(mi)) cfg.metricsIntervalMs = 0;
  else if (mi !== "") {
    const ns = parseDuration(mi);
    if (ns !== undefined && ns >= 0n) cfg.metricsIntervalMs = Number(ns) / 1e6;
    else {
      observability.logger.warn(
        `sysevents: ${ENV_METRICS_INTERVAL}=${JSON.stringify(mi)} is not a duration (or off); using ${DEFAULT_METRICS_INTERVAL_MS / 1000}s`,
      );
    }
  }
  if (get(ENV_ENVIRONMENT)) cfg.environment = get(ENV_ENVIRONMENT);
  if (get(ENV_SERVICE_VERSION)) cfg.serviceVersion = get(ENV_SERVICE_VERSION);
  return [cfg, enabled];
}

const UNITS: Record<string, bigint> = {
  ns: 1n,
  us: 1_000n,
  "µs": 1_000n, // U+00B5
  "μs": 1_000n, // U+03BC
  ms: 1_000_000n,
  s: 1_000_000_000n,
  m: 60_000_000_000n,
  h: 3_600_000_000_000n,
};
const MAX_I64 = (1n << 63n) - 1n;

/**
 * Go's time.ParseDuration, in nanoseconds: `[-+]?([0-9]*(\.[0-9]*)?[a-z]+)+`
 * ("300ms", "1.5h", "2h45m"), or "0"; undefined when it does not parse or
 * overflows an int64.
 */
export function parseDuration(s: string): bigint | undefined {
  let i = 0;
  let neg = false;
  if (s[0] === "-" || s[0] === "+") {
    neg = s[0] === "-";
    i = 1;
  }
  if (s.slice(i) === "0") return 0n;
  if (i === s.length) return undefined;
  let total = 0n;
  while (i < s.length) {
    const start = i;
    let whole = 0n;
    while (i < s.length && s[i]! >= "0" && s[i]! <= "9") whole = whole * 10n + BigInt(s.charCodeAt(i++) - 48);
    const pre = i > start;
    let frac = 0n;
    let scale = 1n;
    let post = false;
    if (s[i] === ".") {
      i++;
      const fs = i;
      while (i < s.length && s[i]! >= "0" && s[i]! <= "9") {
        frac = frac * 10n + BigInt(s.charCodeAt(i++) - 48);
        scale *= 10n;
      }
      post = i > fs;
    }
    if (!pre && !post) return undefined;
    const us = i;
    while (i < s.length && s[i] !== "." && !(s[i]! >= "0" && s[i]! <= "9")) i++;
    const unit = UNITS[s.slice(us, i)];
    if (unit === undefined) return undefined;
    const v = whole * unit + (frac * unit) / scale;
    total += v;
    if (total > MAX_I64) return undefined;
  }
  return neg ? -total : total;
}

// --- the type id -------------------------------------------------------------

const FNV_OFFSET = 0xcbf29ce484222325n;
const FNV_PRIME = 0x100000001b3n;
const MASK64 = (1n << 64n) - 1n;
const ENCODER = new TextEncoder();

/**
 * The stable id of a method: FNV-1a 64 of its full name (`/pkg.Service/Method`)
 * over its UTF-8 bytes — Go's sysevents.TypeID, the same on every build,
 * replica and language.
 */
export function typeId(fullMethod: string): bigint {
  let h = FNV_OFFSET;
  for (const b of ENCODER.encode(fullMethod)) {
    h ^= BigInt(b);
    h = (h * FNV_PRIME) & MASK64;
  }
  return h;
}

const typeIds = new Map<string, bigint>();
function typeIdCached(path: string): bigint {
  let id = typeIds.get(path);
  if (id === undefined) {
    id = typeId(path);
    typeIds.set(path, id);
  }
  return id;
}

// --- trace context -------------------------------------------------------------

/** A call's W3C trace context. */
export interface Trace {
  /** 16 bytes: the caller's trace, or a new one at a root. */
  readonly traceId: Uint8Array;
  /** 8 bytes: the call's own span. */
  readonly spanId: Uint8Array;
  /** 8 bytes: the caller's span; all zero at a root. */
  readonly parentSpanId: Uint8Array;
  /** The W3C trace flags (01 = sampled). */
  readonly flags: number;
}

function allZero(b: Uint8Array): boolean {
  return b.every((x) => x === 0);
}

/** Whether t has no parent. */
export function isRoot(t: Trace): boolean {
  return allZero(t.parentSpanId);
}

/** The `traceparent` naming t's call as the parent: `00-<trace id>-<span id>-<flags>`. */
export function traceparent(t: Trace): string {
  const hex = (b: Uint8Array) => Buffer.from(b).toString("hex");
  return `00-${hex(t.traceId)}-${hex(t.spanId)}-${t.flags.toString(16).padStart(2, "0")}`;
}

function lowerHex(dst: Uint8Array, s: string): boolean {
  if (s.length !== dst.length * 2 || !/^[0-9a-f]*$/.test(s)) return false;
  for (let i = 0; i < dst.length; i++) dst[i] = parseInt(s.slice(2 * i, 2 * i + 2), 16);
  return true;
}

/**
 * A W3C `traceparent` value read as Go's ParseTraceparent reads it: the
 * returned Trace carries the SENDER's span in spanId. A malformed value,
 * version ff, and an all-zero trace or span id are not a trace context.
 */
export function parseTraceparent(v: string): Trace | undefined {
  if (v.length < 55 || v[2] !== "-" || v[35] !== "-" || v[52] !== "-") return undefined;
  const ver = new Uint8Array(1);
  if (!lowerHex(ver, v.slice(0, 2)) || ver[0] === 0xff) return undefined;
  if (v.length > 55 && (ver[0] === 0 || v[55] !== "-")) return undefined;
  const traceId = new Uint8Array(16);
  const spanId = new Uint8Array(8);
  const flags = new Uint8Array(1);
  if (!lowerHex(traceId, v.slice(3, 35)) || !lowerHex(spanId, v.slice(36, 52)) || !lowerHex(flags, v.slice(53, 55))) return undefined;
  if (allZero(traceId) || allZero(spanId)) return undefined;
  return { traceId, spanId, parentSpanId: new Uint8Array(8), flags: flags[0]! };
}

function randomId(n: number): Uint8Array {
  const b = new Uint8Array(n);
  do randomFillSync(b);
  while (allZero(b));
  return b;
}

/**
 * A call's trace context: the incoming `traceparent` (its trace, its span as
 * the parent, its flags), else a new trace (sampled); a new span either way.
 */
export function newTrace(incoming: string | undefined): Trace {
  const parent = incoming ? parseTraceparent(incoming) : undefined;
  if (parent !== undefined) {
    return { traceId: parent.traceId, spanId: randomId(8), parentSpanId: parent.spanId, flags: parent.flags };
  }
  return { traceId: randomId(16), spanId: randomId(8), parentSpanId: new Uint8Array(8), flags: 0x01 };
}

const TRACE = Symbol("w17.sysevents.trace");

/** The trace context the recorder made for the call ctx serves (its spanId is the call's span). */
export function traceFromContext(ctx: Context): Trace | undefined {
  return ctx.value<Trace>(TRACE);
}

/**
 * The handler's ctx: the call's trace on it ({@link traceFromContext}) and
 * its `traceparent` on the outgoing metadata, so the handler's own calls
 * carry this call as their parent (OpenTelemetry's propagation, when it is
 * on, replaces it with its own span).
 */
export function withTrace(ctx: Context, t: Trace): Context {
  return ctx.withValue(TRACE, t).withOutgoing(ctx.outgoing.withSet(TRACEPARENT_KEY, traceparent(t)));
}

// --- the chain (Go's chain.go) ------------------------------------------------

/**
 * The metadata a node passes its chain on in: the origins of the calls the
 * outgoing call is made under, the edge first, comma separated
 * (`rest,business`). The callee records it as its event's chain and passes
 * it on with its own origin added. Gateway-owned (an edge strips it from
 * client input) and never copied into an event's metadata.
 */
export const ORIGINS_KEY = "w17-origins";
/** Bounds a chain: a longer incoming one keeps its first MAX_CHAIN origins. */
export const MAX_CHAIN = 16;

/** Whether o can be a chain's origin: 1 to 32 of [a-z0-9_-]. */
export function validOrigin(o: string): boolean {
  return /^[a-z0-9_-]{1,32}$/.test(o);
}

/**
 * @internal The chain md names: its FIRST `w17-origins` value (one a node
 * set, never one appended after it), each origin a token; an origin that is
 * not one ends the chain there.
 */
export function incomingChain(md: Metadata): string[] {
  const v = md.first(ORIGINS_KEY);
  if (!v) return [];
  const out: string[] = [];
  for (const o of v.split(",")) {
    if (out.length === MAX_CHAIN || !validOrigin(o)) break;
    out.push(o);
  }
  return out;
}

/**
 * @internal The chain the calls made by a call of origin, itself made under
 * chain, carry: chain with origin added (bounded by {@link MAX_CHAIN}).
 */
export function under(chain: readonly string[], origin: string): readonly string[] {
  if (!validOrigin(origin) || chain.length >= MAX_CHAIN) return chain;
  return [...chain, origin];
}

const CHAIN = Symbol("w17.sysevents.chain");

/**
 * @internal The handler's ctx: the chain its calls are made under on it
 * ({@link chainFromContext}) and on its outgoing metadata (`w17-origins`,
 * replacing any value there).
 */
export function withChain(ctx: Context, chain: readonly string[]): Context {
  ctx = ctx.withValue(CHAIN, chain);
  if (chain.length === 0) return ctx;
  return ctx.withOutgoing(ctx.outgoing.withSet(ORIGINS_KEY, chain.join(",")));
}

/**
 * The chain the calls made from ctx are made under: the served call's chain
 * with its origin added ([] outside a recorded call).
 */
export function chainFromContext(ctx: Context): readonly string[] {
  return ctx.value<readonly string[]>(CHAIN) ?? [];
}

// --- the sink -------------------------------------------------------------------

/**
 * Takes the recorder's batches, encoded `w17.sysevents.SystemEvents`. A
 * rejection makes the writer retry the same batch with backoff.
 */
export interface Sink {
  write(batch: Uint8Array, service: string): Promise<void>;
  close?(): Promise<void>;
}

/** Writes each batch to the broker: channel `w17-system`, topic `sysevents.<service>`. */
export class StreamSink implements Sink {
  readonly dispatcher: events.Dispatcher;
  constructor(dispatcher: events.Dispatcher) {
    this.dispatcher = dispatcher;
  }
  write(batch: Uint8Array, service: string): Promise<void> {
    return this.dispatcher.dispatch(new Context(), CHANNEL, topic(service), batch);
  }
  close(): Promise<void> {
    return this.dispatcher.close();
  }
}

/** Hands each batch to in-process subscribers (tests). */
export class MemorySink implements Sink {
  readonly batches: Uint8Array[] = [];
  readonly #subs: ((b: Uint8Array) => void)[] = [];
  subscribe(fn: (b: Uint8Array) => void): void {
    this.#subs.push(fn);
  }
  write(batch: Uint8Array): Promise<void> {
    this.batches.push(batch);
    for (const fn of this.#subs) fn(batch);
    return Promise.resolve();
  }
}

// --- the recorder ------------------------------------------------------------------

/** Counters since the recorder started. */
export interface Stats {
  enqueued: number;
  dropped: number;
  batches: number;
  written: number;
  writeFailures: number;
}

/** One call as the request path hands it over: references and scalars. */
export interface Pending {
  typeId: bigint;
  kind: number;
  /** The request and response messages with their schemas; undefined: none. */
  req?: Message | undefined;
  reqSchema?: DescMessage | undefined;
  resp?: Message | undefined;
  respSchema?: DescMessage | undefined;
  md: Metadata;
  startNs: bigint;
  durNs: bigint;
  code: number;
  error: string;
  trace: Trace;
  in: number;
  out: number;
  origin: string;
  /** The origins the call was made under (SystemEvent.chain). */
  chain: readonly string[];
  /** An event built (and encoded) already — a metrics snapshot, an outbound call: the writer takes it as it is. */
  built?: Uint8Array;
}

type Waiter = { kind: "below" | "room"; resolve: (ok: boolean) => void };

/** @internal One bounded queue and its overload state; depth = slots taken. */
export class Queue {
  readonly items: Pending[] = [];
  head = 0;
  depth = 0;
  readonly capacity: number;
  readonly start: number;
  waiters: Waiter[] = [];
  wake: (() => void) | undefined;

  constructor(capacity: number, start: number) {
    this.capacity = capacity;
    this.start = start;
  }

  get length(): number {
    return this.items.length - this.head;
  }

  push(p: Pending): void {
    this.items.push(p);
    const w = this.wake;
    this.wake = undefined;
    w?.();
  }

  take(): Pending | undefined {
    if (this.head >= this.items.length) return undefined;
    const p = this.items[this.head]!;
    this.items[this.head++] = undefined as unknown as Pending;
    if (this.head > 1024 && this.head * 2 > this.items.length) {
      this.items.splice(0, this.head);
      this.head = 0;
    }
    return p;
  }

  /** OverloadDrop's rule: under start a slot; in the band with probability (cap−depth)/(cap−start); full never. */
  admitDrop(): boolean {
    const d = this.depth;
    if (d >= this.start) {
      if (d >= this.capacity) return false;
      if (Math.random() * (this.capacity - this.start) >= this.capacity - d) return false;
    }
    if (this.depth >= this.capacity) return false;
    this.depth++;
    return true;
  }

  /** Wait (until deadline, or ctx ends: its error) for a condition the releases satisfy. */
  #wait(kind: Waiter["kind"], ctx: Context, deadline: number): Promise<boolean | "ctx"> {
    const wait = deadline - performance.now();
    if (wait <= 0) return Promise.resolve(false);
    return new Promise((res) => {
      let done = false;
      const finish = (v: boolean | "ctx") => {
        if (done) return;
        done = true;
        clearTimeout(timer);
        off();
        this.waiters = this.waiters.filter((x) => x !== w);
        res(v);
      };
      const w: Waiter = { kind, resolve: (ok) => finish(ok) };
      const timer = setTimeout(() => finish(false), Math.ceil(wait));
      const off = ctx.onDone(() => {
        // A room waiter resolved first holds a slot: give it back.
        if (!done) finish("ctx");
      });
      this.waiters.push(w);
    });
  }

  /**
   * OverloadSlow's rule: under start a slot at once; in the band wait (until
   * deadline) for the depth to fall under start, then a slot; at capacity
   * wait until deadline for one. "full" or the ctx error when there is none.
   */
  async admitSlow(ctx: Context, deadline: number): Promise<"ok" | "full" | "ctx"> {
    if (this.depth >= this.start && this.depth < this.capacity) {
      const r = await this.#wait("below", ctx, deadline);
      if (r === "ctx") return "ctx";
    }
    if (this.depth < this.capacity) {
      this.depth++;
      return "ok";
    }
    const r = await this.#wait("room", ctx, deadline);
    if (r === true) return "ok"; // release took the slot for it
    return r === "ctx" ? "ctx" : "full";
  }

  /** Give a slot back; wake the slowed calls the new depth lets through. */
  release(): void {
    this.depth--;
    if (!this.waiters.length) return;
    for (const w of [...this.waiters]) {
      if (w.kind === "room" && this.depth < this.capacity) {
        this.depth++;
        w.resolve(true);
      } else if (w.kind === "below" && this.depth < this.start) {
        w.resolve(true);
      }
    }
  }
}

// Wall-clock nanoseconds off the monotonic clock: one anchor, then hrtime.
const ANCHOR_WALL = BigInt(Date.now()) * 1_000_000n;
const ANCHOR_HR = process.hrtime.bigint();

/** Now, as unix nanoseconds (start_unix_nano) and as a monotonic reading. */
export function now(): { wallNs: bigint; hr: bigint } {
  const hr = process.hrtime.bigint();
  return { wallNs: ANCHOR_WALL + (hr - ANCHOR_HR), hr };
}

const SCOPE = "@w17/business/sysevents";
function counters(r: metrics.Registry): metrics.Counter[] {
  return [
    r.counter("w17.sysevents.enqueued", "{event}", "System events queued.", { scope: SCOPE }),
    r.counter("w17.sysevents.dropped", "{event}", "System events dropped under overload or lost at shutdown.", { scope: SCOPE }),
    r.counter("w17.sysevents.batches", "{batch}", "System event batches written to the sink.", { scope: SCOPE }),
    r.counter("w17.sysevents.write_failures", "{write}", "Failed batch writes; each one is retried with backoff.", { scope: SCOPE }),
  ];
}
// Registered at load, as Go's package variables are.
counters(metrics.DEFAULT);

/**
 * The recorder's own metrics on its registry (Go's sysevents/metrics.go),
 * each series carrying `service`: w17.sysevents.{enqueued,dropped,batches,write_failures}.
 */
class Instruments {
  readonly #c: Record<"enqueued" | "dropped" | "batches" | "writeFailures", metrics.BoundCounter>;
  constructor(service: string, registry: metrics.Registry) {
    const a = { service };
    const [enqueued, dropped, batches, writeFailures] = counters(registry).map((c) => c.bind(a));
    this.#c = { enqueued: enqueued!, dropped: dropped!, batches: batches!, writeFailures: writeFailures! };
  }
  add(k: "enqueued" | "dropped" | "batches" | "writeFailures", n: number): void {
    if (n) this.#c[k].add(n);
  }
}

class Core {
  readonly cfg: Resolved;
  readonly sink: Sink;
  readonly queues: Queue[];
  readonly stats: Stats = { enqueued: 0, dropped: 0, batches: 0, written: 0, writeFailures: 0 };
  readonly in: Instruments;
  readonly eventSchema: DescMessage;
  closed = false;
  aborted = false;
  #abort: (() => void) | undefined;
  readonly #aborted: Promise<void>;
  sinceBatch = 0;
  readonly done: Promise<void>;

  constructor(cfg: Resolved, sink: Sink) {
    this.cfg = cfg;
    this.sink = sink;
    this.in = new Instruments(cfg.service, cfg.metrics);
    this.eventSchema = getDefaultPool().schema("w17.sysevents.SystemEvent");
    const capacity = Math.ceil(cfg.hardMax / cfg.queues);
    const start = Math.trunc((cfg.startThrottle * capacity) / cfg.hardMax);
    this.queues = Array.from({ length: cfg.queues }, () => new Queue(capacity, start));
    this.#aborted = new Promise((r) => (this.#abort = r));
    this.done = Promise.all(this.queues.map((q) => this.#run(q))).then(() => undefined);
    if (cfg.metricsIntervalMs > 0) {
      this.#metricsTimer = setInterval(() => this.recordMetrics(), cfg.metricsIntervalMs);
      this.#metricsTimer.unref();
    }
  }

  #metricsTimer: NodeJS.Timeout | undefined;

  /** A KIND_METRICS event, encoded: the registry's cumulative snapshot. */
  metricsEvent(): Uint8Array {
    return toBinary(
      this.eventSchema,
      create(this.eventSchema, {
        kind: KIND_METRICS,
        origin: this.cfg.origin,
        startUnixNano: now().wallNs,
        metrics: metrics.snapshotInit(this.cfg.metrics.snapshot()),
      }),
    );
  }

  /**
   * Queue one KIND_METRICS event outside the overload rule: a free slot or
   * none — a full queue skips it (the next tick's snapshot carries the same
   * totals, and more). Whether it was queued.
   */
  recordMetrics(): boolean {
    const q = this.queues[0]!;
    if (this.closed || q.depth >= q.capacity) return false;
    q.depth++;
    this.pushBuilt(q, this.metricsEvent());
    return true;
  }

  /** The last snapshot, at close: it waits for room (the writers drain meanwhile) until deadline. */
  async recordLastMetrics(deadline: number): Promise<void> {
    if (this.#metricsTimer === undefined) return;
    clearInterval(this.#metricsTimer);
    this.#metricsTimer = undefined;
    const q = this.queues[0]!;
    while (q.depth >= q.capacity) {
      if (performance.now() >= deadline) return;
      await new Promise((r) => setTimeout(r, 5));
    }
    q.depth++;
    this.pushBuilt(q, this.metricsEvent());
  }

  /** Queue an encoded event whose slot is held. */
  pushBuilt(q: Queue, ev: Uint8Array): void {
    q.push({ built: ev } as Pending);
    this.stats.enqueued++;
    this.in.add("enqueued", 1);
  }

  /** Queue a KIND_CLIENT event under the drop rule whatever the overload mode: an outbound call is never slowed. */
  recordOutbound(peer: string, ev: Uint8Array): void {
    const q = this.queues[Number(typeIdCached(peer) % BigInt(this.queues.length))]!;
    if (this.closed || !q.admitDrop()) {
      this.drop(1);
      return;
    }
    this.pushBuilt(q, ev);
  }

  drop(n: number): void {
    this.stats.dropped += n;
    this.sinceBatch += n;
    this.in.add("dropped", n);
  }

  lost(n: number): void {
    this.stats.dropped += n;
    this.in.add("dropped", n);
  }

  abort(): void {
    this.aborted = true;
    this.#abort?.();
    for (const q of this.queues) {
      const w = q.wake;
      q.wake = undefined;
      w?.();
    }
  }

  close(): void {
    if (this.closed) return;
    this.closed = true;
    for (const q of this.queues) {
      const w = q.wake;
      q.wake = undefined;
      w?.();
    }
  }

  async #run(q: Queue): Promise<void> {
    let batch: Uint8Array[] = [];
    let size = 0;
    let due: number | undefined;
    const flush = async () => {
      due = undefined;
      const b = batch;
      batch = [];
      size = 0;
      if (b.length) await this.#flush(b);
    };
    for (;;) {
      if (due !== undefined && performance.now() >= due) {
        await flush();
        continue;
      }
      const p = q.take();
      if (p === undefined) {
        if (this.closed) {
          await flush();
          return;
        }
        await new Promise<void>((res) => {
          const timer = due === undefined ? undefined : setTimeout(res, Math.max(due - performance.now(), 0));
          q.wake = () => {
            if (timer !== undefined) clearTimeout(timer);
            res();
          };
        });
        q.wake = undefined;
        continue;
      }
      q.release();
      if (this.aborted) {
        this.lost(1);
        continue;
      }
      let ev: Uint8Array;
      try {
        ev = p.built ?? this.event(p);
      } catch (e) {
        observability.logger.warn(`sysevents: ${this.cfg.service}: an event does not encode: ${observability.errorText(e, "message")}`);
        this.lost(1);
        continue;
      }
      if (!batch.length) due = performance.now() + this.cfg.batchWaitMs;
      batch.push(ev);
      size += 1 + varintLen(ev.length) + ev.length;
      if (size >= this.cfg.batchBytes) await flush();
    }
  }

  /** A call's SystemEvent, encoded: here, off the request path. */
  event(p: Pending): Uint8Array {
    const init: Record<string, unknown> = {
      typeId: p.typeId,
      kind: p.kind,
      startUnixNano: p.startNs,
      durationNanos: p.durNs,
      code: p.code,
      error: p.error,
      traceId: p.trace.traceId,
      spanId: p.trace.spanId,
      messagesIn: p.in,
      messagesOut: p.out,
      origin: p.origin,
    };
    if (p.chain.length > 0) init.chain = [...p.chain];
    // Each message encoded once, through its redaction plan: nothing for a
    // type without one.
    const req = p.req !== undefined && p.reqSchema !== undefined ? redact.defaultSet.encode(p.reqSchema, p.req) : undefined;
    if (req !== undefined && req.length > 0) init.request = req;
    const resp = p.resp !== undefined && p.respSchema !== undefined ? redact.defaultSet.encode(p.respSchema, p.resp) : undefined;
    if (resp !== undefined && resp.length > 0) init.response = resp;
    if (!isRoot(p.trace)) init.parentSpanId = p.trace.parentSpanId;
    if (p.md.size > 0) {
      // The very filter an event envelope passes: no credential, no
      // transaction key.
      const md = events.metadataFromContext(new Context({ incoming: p.md }));
      if (md !== undefined) init.metadata = md;
    }
    return toBinary(this.eventSchema, create(this.eventSchema, init));
  }

  /** One batch, retried with backoff while the sink fails; abandoned once close gave up. */
  async #flush(evs: Uint8Array[]): Promise<void> {
    if (this.aborted) {
      this.lost(evs.length);
      return;
    }
    const raw = encodeBatch(this.cfg.service, this.cfg.instance, evs, this.#takeDropped(), this.cfg.environment, this.cfg.serviceVersion);
    let backoff = this.cfg.retryMinMs;
    for (let failures = 0; ; failures++) {
      let timer: NodeJS.Timeout | undefined;
      try {
        await Promise.race([
          this.sink.write(raw, this.cfg.service),
          new Promise<never>((_, rej) => {
            timer = setTimeout(() => rej(new Error(`timed out after ${WRITE_TIMEOUT_MS}ms`)), WRITE_TIMEOUT_MS);
          }),
          this.#aborted.then(() => Promise.reject(new Error("abandoned at shutdown"))),
        ]);
        clearTimeout(timer);
        if (failures > 0) observability.logger.info(`sysevents: ${this.cfg.service}: the sink took the batch after ${failures} failed writes`);
        this.stats.batches++;
        this.stats.written += evs.length;
        this.in.add("batches", 1);
        return;
      } catch (e) {
        clearTimeout(timer);
        if (this.aborted) {
          this.lost(evs.length);
          return;
        }
        this.stats.writeFailures++;
        this.in.add("writeFailures", 1);
        if (failures === 0) {
          observability.logger.warn(
            `sysevents: ${this.cfg.service}: writing a batch of ${evs.length} events failed, retrying with backoff: ${observability.errorText(e, "message")}`,
          );
        }
      }
      let t: NodeJS.Timeout | undefined;
      await Promise.race([new Promise<void>((r) => (t = setTimeout(r, backoff))), this.#aborted]);
      clearTimeout(t);
      if (this.aborted) {
        this.lost(evs.length);
        return;
      }
      backoff = Math.min(2 * backoff, this.cfg.retryMaxMs);
    }
  }

  #takeDropped(): number {
    const n = this.sinceBatch;
    const max = 0xffffffff;
    if (n > max) {
      this.sinceBatch = n - max;
      return max;
    }
    this.sinceBatch = 0;
    return n;
  }
}

function varintLen(n: number): number {
  let l = 1;
  while (n >= 0x80) {
    n = Math.floor(n / 128);
    l++;
  }
  return l;
}

/** SystemEvents{service, instance, events, dropped, environment, service_version}, from the encoded events. */
export function encodeBatch(
  service: string,
  instance: string,
  evs: readonly Uint8Array[],
  dropped: number,
  environment = "",
  serviceVersion = "",
): Uint8Array {
  const w = new BinaryWriter();
  if (service) w.tag(1, WireType.LengthDelimited).string(service);
  if (instance) w.tag(2, WireType.LengthDelimited).string(instance);
  for (const e of evs) w.tag(3, WireType.LengthDelimited).bytes(e);
  if (dropped) w.tag(4, WireType.Varint).uint32(dropped);
  if (environment) w.tag(5, WireType.LengthDelimited).string(environment);
  if (serviceVersion) w.tag(6, WireType.LengthDelimited).string(serviceVersion);
  return w.finish();
}

/** Set while {@link Recorder.withOrigin} builds a view. */
let viewing: { core: Core; origin: string } | undefined;

/** What a served call hands the recorder before its handler runs. */
export interface Admitted {
  readonly queue: Queue;
  readonly slot: boolean;
  readonly typeId: bigint;
  readonly trace: Trace;
  /** The origins the call was made under (its incoming `w17-origins`). */
  readonly chain: readonly string[];
  readonly start: { wallNs: bigint; hr: bigint };
}

/**
 * Records every call the server hands it as one system event. A view of the
 * process's one queue ({@link open}), stamping its own origin.
 */
export class Recorder {
  readonly #core: Core;
  readonly origin: string;

  /** Starts the queues and one background writer per queue; {@link close} stops them. */
  constructor(cfg: Config, sink: Sink) {
    if (viewing !== undefined) {
      this.#core = viewing.core;
      this.origin = viewing.origin;
      return;
    }
    const r = withDefaults(cfg);
    this.#core = new Core(r, sink);
    this.origin = r.origin;
  }

  /** A view whose events carry origin: the same queue, writers and counters. */
  withOrigin(origin: string): Recorder {
    viewing = { core: this.#core, origin };
    try {
      return new Recorder({ service: "" }, undefined as unknown as Sink);
    } finally {
      viewing = undefined;
    }
  }

  get config(): Readonly<Resolved> {
    return this.#core.cfg;
  }

  /** True once {@link close} started: calls only call through. */
  get closed(): boolean {
    return this.#core.closed;
  }

  stats(): Stats {
    return { ...this.#core.stats };
  }

  /** @internal Queue one KIND_METRICS snapshot now (the interval's step); whether it was queued. */
  recordMetrics(): boolean {
    return this.#core.recordMetrics();
  }

  /** @internal An outbound call's KIND_CLIENT event ({@link Outbound.end}). */
  recordOutbound(init: Record<string, unknown>): void {
    const core = this.#core;
    if (core.closed) {
      core.drop(1);
      return;
    }
    const o = init.outbound as { peer: string };
    core.recordOutbound(o.peer, toBinary(core.eventSchema, create(core.eventSchema, { ...init, origin: this.origin })));
  }

  /**
   * The step before a call's handler: its queue, a slot under
   * OverloadSlow (or the call's RESOURCE_EXHAUSTED / ctx error, thrown as a
   * StatusError — the handler must not run), its trace and chain.
   */
  async admit(path: string, ctx: Context): Promise<Admitted> {
    const start = now();
    const id = typeIdCached(path);
    const core = this.#core;
    const queue = core.queues[Number(id % BigInt(core.queues.length))]!;
    let slot = false;
    if (core.cfg.overload === "slow") {
      const r = await queue.admitSlow(ctx, performance.now() + core.cfg.slowWaitMs);
      if (r !== "ok") {
        core.drop(1);
        if (r === "full") throw new StatusError(Code.RESOURCE_EXHAUSTED, "the server is overloaded: try again later");
        const err = ctx.err() ?? "context canceled";
        throw new StatusError(err === "context deadline exceeded" ? Code.DEADLINE_EXCEEDED : Code.CANCELLED, err);
      }
      slot = true;
    }
    return {
      queue,
      slot,
      typeId: id,
      trace: newTrace(ctx.incoming.first(TRACEPARENT_KEY)),
      chain: incomingChain(ctx.incoming),
      start,
    };
  }

  /**
   * The handler's ctx for an admitted call: the call's trace on it and its
   * `traceparent` outgoing, the chain its calls are made under (the call's
   * chain with this recorder's origin added) on it and as `w17-origins`
   * outgoing.
   */
  handlerContext(ctx: Context, a: Admitted): Context {
    return withChain(withTrace(ctx, a.trace), under(a.chain, this.origin));
  }

  /** Hands the call to its queue's writer; without a slot, OverloadDrop's rule decides. */
  enqueue(a: Admitted, p: Omit<Pending, "typeId" | "startNs" | "durNs" | "trace" | "origin" | "chain">): void {
    const core = this.#core;
    const q = a.queue;
    if (core.closed) {
      if (a.slot) q.release();
      core.drop(1);
      return;
    }
    if (!a.slot && !q.admitDrop()) {
      core.drop(1);
      return;
    }
    q.push({
      ...p,
      typeId: a.typeId,
      startNs: a.start.wallNs,
      durNs: process.hrtime.bigint() - a.start.hr,
      trace: a.trace,
      origin: this.origin,
      chain: a.chain,
    });
    core.stats.enqueued++;
    core.in.add("enqueued", 1);
  }

  /**
   * Stop taking events, write everything queued and resolve once it is
   * written — or, after timeoutMs, abandon what is left (counted as dropped)
   * and resolve false. May be called more than once.
   */
  async close(timeoutMs: number): Promise<boolean> {
    const core = this.#core;
    if (!core.closed) {
      // The last metrics snapshot goes in before the queue closes.
      const t0 = performance.now();
      await core.recordLastMetrics(t0 + Math.max(timeoutMs, 0));
      timeoutMs -= performance.now() - t0;
    }
    core.close();
    let timer: NodeJS.Timeout | undefined;
    const ok = await Promise.race([
      core.done.then(() => true),
      new Promise<boolean>((r) => {
        timer = setTimeout(() => r(false), Math.max(timeoutMs, 0));
      }),
    ]);
    clearTimeout(timer);
    if (!ok) {
      core.abort();
      await core.done;
    }
    return ok;
  }
}

// --- outbound calls (Go's outbound.go) ---------------------------------------------

let theProcess: Recorder | undefined;

/**
 * The process's recorder: the one {@link open} opened first, so a client
 * records an outbound call through it without plumbing; undefined when none
 * is open (recording then does nothing).
 */
export function processRecorder(): Recorder | undefined {
  return theProcess;
}

/** Make r the process's recorder; returns the restore (tests, and a tier that builds its Recorder itself). */
export function setProcess(r: Recorder | undefined): () => void {
  const prev = theProcess;
  theProcess = r;
  return () => {
    theProcess = prev;
  };
}

const OUTBOUND = Symbol("w17.sysevents.outbound");

/** What an outbound call is as it begins. */
export interface OutboundOptions {
  /** The span name; "" → "<peer> <method> <url template>". */
  name?: string;
  /** The HTTP method, the destination's path template (never the raw URL), the host called. */
  method?: string;
  urlTemplate?: string;
  serverAddress?: string;
  /** Further attributes (Outbound.attributes). */
  attrs?: Readonly<Record<string, string | number | boolean>>;
}

const attrString = (v: string | number | boolean): string => String(v);

/** One outbound call in progress: {@link startOutbound} begins it, {@link Outbound.end} records it. */
export class Outbound {
  readonly #rec: Recorder;
  readonly trace: Trace;
  /** What the call is made under ({@link chainFromContext}). */
  readonly chain: readonly string[];
  readonly #start = now();
  readonly #o: {
    peer: string;
    name: string;
    method: string;
    urlTemplate: string;
    serverAddress: string;
    attempts: number;
    httpStatus: number;
    attributes: Record<string, string>;
    notes: { name: string; timeUnixNano: bigint; attrs: Record<string, string> }[];
  };
  #ended = false;

  /** @internal */
  constructor(rec: Recorder, peer: string, trace: Trace, o: OutboundOptions, chain: readonly string[] = []) {
    this.#rec = rec;
    this.trace = trace;
    this.chain = chain;
    const attributes: Record<string, string> = {};
    for (const [k, v] of Object.entries(o.attrs ?? {})) attributes[k] = attrString(v);
    this.#o = {
      peer,
      name: o.name || [peer, o.method ?? "", o.urlTemplate ?? ""].filter((x) => x !== "").join(" "),
      method: o.method ?? "",
      urlTemplate: o.urlTemplate ?? "",
      serverAddress: o.serverAddress ?? "",
      attempts: 0,
      httpStatus: 0,
      attributes,
      notes: [],
    };
  }

  /** How many attempts the call has taken so far. */
  setAttempts(n: number): void {
    this.#o.attempts = Math.max(Math.trunc(n), 0);
  }

  /** The HTTP status the last attempt was answered. */
  setHttpStatus(code: number): void {
    this.#o.httpStatus = Math.max(Math.trunc(code), 0);
  }

  /** Further attributes of the call. */
  setAttrs(attrs: Readonly<Record<string, string | number | boolean>>): void {
    for (const [k, v] of Object.entries(attrs)) this.#o.attributes[k] = attrString(v);
  }

  /** Something that happened during the call (a retry, a renewed token). */
  note(name: string, attrs: Readonly<Record<string, string | number | boolean>> = {}): void {
    const a: Record<string, string> = {};
    for (const [k, v] of Object.entries(attrs)) a[k] = attrString(v);
    this.#o.notes.push({ name, timeUnixNano: now().wallNs, attrs: a });
  }

  /** End the call with its outcome (undefined on success) and record it. Only the first end counts. */
  end(err?: unknown): void {
    if (this.#ended) return;
    this.#ended = true;
    const t = this.trace;
    let dur = process.hrtime.bigint() - this.#start.hr;
    if (dur <= 0n) dur = 1n;
    const init: Record<string, unknown> = {
      kind: KIND_CLIENT,
      startUnixNano: this.#start.wallNs,
      durationNanos: dur,
      traceId: t.traceId,
      spanId: t.spanId,
      outbound: { ...this.#o },
    };
    if (this.chain.length > 0) init.chain = [...this.chain];
    if (!isRoot(t)) init.parentSpanId = t.parentSpanId;
    if (err !== undefined && err !== null) {
      if (err instanceof StatusError) {
        init.code = err.code;
        init.error = err.message;
      } else {
        init.code = Code.UNKNOWN;
        init.error = observability.errorText(err, "message");
      }
    }
    this.#rec.recordOutbound(init);
  }
}

/**
 * Begin an outbound call to peer (the client, or peer service, called): a
 * CLIENT span, child of the call being served ({@link traceFromContext}) — a
 * new root without one. The returned ctx carries it: its trace and
 * `traceparent` on the outgoing metadata name the outbound call, so the
 * callee continues it. {@link Outbound.end} records it into the process's
 * recorder as one KIND_CLIENT event, its chain the ctx's
 * ({@link chainFromContext}). Without an open recorder it returns ctx
 * unchanged and undefined.
 */
export function startOutbound(ctx: Context, peer: string, o: OutboundOptions = {}): [Context, Outbound | undefined] {
  const rec = theProcess;
  if (rec === undefined || rec.closed) return [ctx, undefined];
  const parent = traceFromContext(ctx);
  const t: Trace =
    parent !== undefined
      ? { traceId: parent.traceId, spanId: randomId(8), parentSpanId: parent.spanId, flags: parent.flags }
      : newTrace(undefined);
  const ob = new Outbound(rec, peer, t, o, chainFromContext(ctx));
  return [withTrace(ctx, t).withValue(OUTBOUND, ob), ob];
}

/** The outbound call ctx is in ({@link startOutbound}'s ctx); undefined outside one. */
export function outboundFromContext(ctx: Context): Outbound | undefined {
  return ctx.value<Outbound>(OUTBOUND);
}

// --- open: the one recorder of a process ---------------------------------------

/** The broker system events ride: the project's own. */
export interface StreamOptions {
  /** NATS (or a Service Bus connection string); preferred. */
  natsDsn?: string;
  /** Redis Streams, used when natsDsn is empty. */
  redisDsn?: string;
  /** Stamps every batch (W17-Domain). */
  domain?: string;
  /** The environment the W17_SYSEVENTS* knobs are read from. */
  env?: Readonly<Record<string, string | undefined>>;
  /** @internal Tests: the sink instead of a broker connection. */
  sink?: Sink;
}

/**
 * Connects the sink: NATS (or Service Bus) when natsDsn is set, else Redis
 * Streams; undefined when neither is. Its own connection, as Go's
 * OpenStream opens its own bus, with the stream's 24h retention.
 */
export async function openSink(o: StreamOptions): Promise<Sink | undefined> {
  const opts = { domain: o.domain ?? "", maxAgeMs: STREAM_MAX_AGE_MS };
  if (o.natsDsn) {
    const d = events.isServiceBusDsn(o.natsDsn)
      ? await events.ServiceBusPublisher.connect(o.natsDsn, opts)
      : await events.NatsPublisher.connect(o.natsDsn, opts);
    return new StreamSink(d);
  }
  if (o.redisDsn) return new StreamSink(await events.RedisPublisher.connect(o.redisDsn, opts));
  return undefined;
}

interface Shared {
  rec: Recorder;
  sink: Sink;
  refs: number;
}
const shared = new Map<string, Shared>();

/**
 * Starts the tier's recorder: its Config from the environment, every event
 * of origin, written to the broker o names. With system events off
 * (W17_SYSEVENTS=off) or no broker DSN the recorder is undefined — it
 * records nothing — and the log says why, once. A second open of the same
 * broker and domain in this process shares the first one's queue. `close`
 * writes what is queued within timeoutMs, then closes the connection; only
 * the last open's close does.
 */
export async function open(
  service: string,
  origin: string,
  o: StreamOptions,
): Promise<{ recorder: Recorder | undefined; close: (timeoutMs: number) => Promise<void> }> {
  const none = { recorder: undefined, close: () => Promise.resolve() };
  const [cfg, on] = configFromEnv(service, o.env ?? process.env);
  if (!on) {
    observability.logger.info(`system events: ${ENV_ENABLED}=off — ${service} records no calls`);
    return none;
  }
  const key = `${o.natsDsn ?? ""}\0${o.redisDsn ?? ""}\0${o.domain ?? ""}`;
  let s = shared.get(key);
  if (s !== undefined) {
    s.refs++;
    return { recorder: s.rec.withOrigin(origin), close: release(key, s) };
  }
  const sink = o.sink ?? (await openSink(o));
  if (sink === undefined) {
    observability.logger.info(`system events: no broker DSN is set — ${service} records no calls`);
    return none;
  }
  // Another open may have finished meanwhile.
  const other = shared.get(key);
  if (other !== undefined) {
    await sink.close?.();
    other.refs++;
    return { recorder: other.rec.withOrigin(origin), close: release(key, other) };
  }
  s = { rec: new Recorder({ ...cfg, origin }, sink), sink, refs: 1 };
  shared.set(key, s);
  theProcess ??= s.rec;
  return { recorder: s.rec, close: release(key, s) };
}

function release(key: string, s: Shared): (timeoutMs: number) => Promise<void> {
  let once = false;
  return async (timeoutMs: number) => {
    if (once) return;
    once = true;
    if (--s.refs > 0) return;
    if (shared.get(key) === s) shared.delete(key);
    if (theProcess === s.rec) theProcess = undefined;
    const start = performance.now();
    const ok = await s.rec.close(timeoutMs);
    if (!ok) {
      observability.logger.warn(`system events: ${s.rec.config.service}: events still queued at the shutdown deadline were dropped`);
    }
    const left = Math.max(timeoutMs - (performance.now() - start), 1);
    let timer: NodeJS.Timeout | undefined;
    await Promise.race([s.sink.close?.(), new Promise<void>((r) => (timer = setTimeout(r, left)))]).catch((e: unknown) =>
      observability.logger.warn(`system events: close: ${observability.errorText(e, "message")}`),
    );
    clearTimeout(timer);
  };
}
