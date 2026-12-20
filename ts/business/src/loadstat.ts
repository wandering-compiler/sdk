/**
 * The tier's load, readable by every other w17 service (Go's `lib/loadstat`).
 *
 * Every second the tier samples its container's CPU, memory and disk use and
 * puts the sample in the NATS JetStream key-value bucket `w17_load` under
 * `<service>.<instance>`, where entries live 10 s: the bucket always holds the
 * live instances' current load and nothing of the gone ones. The Go binaries'
 * views read it, and the adaptive limits that call a service back off when
 * its pressure (the busiest of its CPU and memory shares) is saturated.
 *
 * The runtime starts the reporter at boot when `W17_LOAD_DSN` names the store
 * (`nats://` or `tls://`, the stack's NATS on swarm), under the bundle's name,
 * the instance being the host name (the container's). Unset or empty: nothing
 * is reported. Every other scheme is a cloud provider's metric service
 * (`cloudwatch://`, `gcm://`, `azmon://`) that only the Go binaries link; the
 * tier logs that its load is not reported there and runs on.
 *
 * The encoding, the key, the pressure and the cgroup shares are the shared
 * vectors' (`testdata/loadstat` of the SDK repository), byte for byte what Go
 * writes. A Go business handler gets no view of the other services' load, so
 * neither does this SDK: there is only the reporter.
 */

import { readFileSync, statfsSync } from "node:fs";
import { availableParallelism, hostname } from "node:os";

import { natsConnectOptions } from "./events.js";
import { errorText, logger } from "./observability.js";

/** The store the reporter writes to (a NATS URL); empty: no reports. */
export const ENV_DSN = "W17_LOAD_DSN";
/** The NATS key-value bucket of the samples. */
export const BUCKET = "w17_load";
/** How long a sample lives (ms): an instance that stopped reporting is gone after it. */
export const DEFAULT_TTL_MS = 10_000;
/** How often an instance reports (ms). */
export const DEFAULT_INTERVAL_MS = 1_000;
/** The replay lag (seconds) a database replica's pressure counts as full. */
export const REPLICA_LAG_SATURATED_S = 10;
/** How long one attempt to reach the broker may take (ms). */
export const CONNECT_WAIT_MS = 2_500;

/**
 * What nats.go's CreateOrUpdateKeyValue makes of loadstat's bucket (history 1,
 * TTL 10 s, memory storage), so a bucket this tier creates first is the one
 * the Go binaries open and update unchanged.
 */
export const STREAM_CONFIG = {
  name: `KV_${BUCKET}`,
  description: "w17: the load of every live instance (loadstat)",
  subjects: [`$KV.${BUCKET}.>`],
  retention: "limits",
  max_consumers: -1,
  max_msgs: -1,
  max_bytes: -1,
  max_age: DEFAULT_TTL_MS * 1_000_000,
  max_msgs_per_subject: 1,
  max_msg_size: -1,
  discard: "new",
  storage: "memory",
  num_replicas: 1,
  duplicate_window: DEFAULT_TTL_MS * 1_000_000,
  allow_rollup_hdrs: true,
  deny_delete: true,
  allow_direct: true,
} as const;

/** JetStream's "stream name already in use": the bucket exists, which is all the reporter needs. */
const JS_ERR_STREAM_NAME_IN_USE = 10058;
const KNOWN_SCHEMES = ["nats", "tls"];

const clamp = (v: number): number => (v < 0 ? 0 : v > 1 ? 1 : v);

/**
 * One instance's load at one moment. Every share is a fraction in [0, 1]; a
 * negative one is unknown (no cgroup limit to measure against).
 * `connections`, `active` and `replicaLagS` are a database's sample (a Go
 * storage binary reports its Postgres on swarm); 0 is "not a database
 * sample" and is left out of the JSON.
 */
export interface Sample {
  service: string;
  instance: string;
  cpu: number;
  memory: number;
  disk: number;
  /** Unix time in nanoseconds. */
  atNs: bigint;
  connections?: number;
  active?: number;
  replicaLagS?: number;
}

/**
 * The busiest known share of CPU, memory, a database's connections and its
 * replica lag (over REPLICA_LAG_SATURATED_S); -1 when none is known. Disk is
 * reported but not counted: in a container it is the host's root filesystem.
 */
export function pressure(s: Sample): number {
  let p = Math.max(-1, s.cpu, s.memory);
  const conns = s.connections ?? 0;
  if (conns > 0 && conns > p) p = conns;
  const lag = s.replicaLagS ?? 0;
  if (lag > 0) p = Math.max(p, clamp(lag / REPLICA_LAG_SATURATED_S));
  return p;
}

const KEY_UNSAFE = /[^-_=a-zA-Z0-9]/gu;

/** `<service>.<instance>`, each part reduced to what a key allows (one `_` per other character). */
export function key(s: Pick<Sample, "service" | "instance">): string {
  return `${s.service.replace(KEY_UNSAFE, "_")}.${s.instance.replace(KEY_UNSAFE, "_")}`;
}

/**
 * A float64 as Go's encoding/json writes it. JavaScript's own shortest form
 * is Go's (positional, an exponent below 1e-6 and from 1e21) but for -0.
 */
export function goFloat(x: number): string {
  if (!Number.isFinite(x)) throw new RangeError(`loadstat: unsupported value ${String(x)}`);
  if (Object.is(x, -0)) return "-0";
  return String(x);
}

const GO_ESCAPES: Record<string, string> = {
  "<": "\\u003c",
  ">": "\\u003e",
  "&": "\\u0026",
  [String.fromCharCode(0x2028)]: "\\u2028",
  [String.fromCharCode(0x2029)]: "\\u2029",
};
const GO_ESCAPED = new RegExp(`[${Object.keys(GO_ESCAPES).join("")}]`, "g");

/** A string as encoding/json writes it: HTML characters and the JavaScript line separators escaped. */
function goString(s: string): string {
  return JSON.stringify(s).replace(GO_ESCAPED, (c) => GO_ESCAPES[c]!);
}

/** time.RFC3339Nano in UTC: the fraction's trailing zeros dropped. */
function rfc3339Nano(ns: bigint): string {
  let sec = ns / 1_000_000_000n;
  let frac = ns % 1_000_000_000n;
  if (frac < 0n) {
    frac += 1_000_000_000n;
    sec -= 1n;
  }
  const base = new Date(Number(sec) * 1000).toISOString().slice(0, 19);
  return frac === 0n ? `${base}Z` : `${base}.${frac.toString().padStart(9, "0").replace(/0+$/, "")}Z`;
}

const RFC3339 = /^(\d{4})-(\d\d)-(\d\d)[Tt](\d\d):(\d\d):(\d\d)(?:\.(\d{1,9}))?(?:([Zz])|([+-])(\d\d):(\d\d))$/;

function parseRfc3339(s: unknown): bigint {
  const m = typeof s === "string" ? RFC3339.exec(s) : null;
  if (m === null) throw new RangeError(`loadstat: sample time ${JSON.stringify(s)} is not RFC 3339`);
  const n = (i: number) => Number(m[i]);
  let sec = BigInt(Date.UTC(n(1), n(2) - 1, n(3), n(4), n(5), n(6)) / 1000);
  if (m[9] !== undefined) {
    const off = BigInt((n(10) * 60 + n(11)) * 60);
    sec += m[9] === "+" ? -off : off;
  }
  return sec * 1_000_000_000n + BigInt((m[7] ?? "0").padEnd(9, "0"));
}

/** The sample as Go's `json.Marshal` writes it, byte for byte. */
export function encode(s: Sample): string {
  const parts = [
    `"service":${goString(s.service)}`,
    `"instance":${goString(s.instance)}`,
    `"cpu":${goFloat(s.cpu)}`,
    `"memory":${goFloat(s.memory)}`,
    `"disk":${goFloat(s.disk)}`,
    `"at":"${rfc3339Nano(s.atNs)}"`,
  ];
  for (const [name, v] of [
    ["connections", s.connections],
    ["active", s.active],
    ["replica_lag_s", s.replicaLagS],
  ] as const) {
    if (v !== undefined && v !== 0) parts.push(`"${name}":${goFloat(v)}`);
  }
  return `{${parts.join(",")}}`;
}

/** A sample another binary wrote (unknown fields ignored). */
export function decode(json: string): Sample {
  const d = JSON.parse(json) as unknown;
  if (typeof d !== "object" || d === null || Array.isArray(d)) throw new RangeError("loadstat: a sample is a JSON object");
  const o = d as Record<string, unknown>;
  const num = (k: string): number => {
    const v = o[k] ?? 0;
    if (typeof v !== "number") throw new RangeError(`loadstat: sample field ${k} is not a number`);
    return v;
  };
  const str = (k: string): string => {
    const v = o[k];
    return typeof v === "string" ? v : "";
  };
  const s: Sample = {
    service: str("service"),
    instance: str("instance"),
    cpu: num("cpu"),
    memory: num("memory"),
    disk: num("disk"),
    atNs: "at" in o ? parseRfc3339(o.at) : 0n,
  };
  if (num("connections") !== 0) s.connections = num("connections");
  if (num("active") !== 0) s.active = num("active");
  if (num("replica_lag_s") !== 0) s.replicaLagS = num("replica_lag_s");
  return s;
}

// --- the sampler -------------------------------------------------------------

function readText(path: string): string | undefined {
  try {
    return readFileSync(path, "utf8");
  } catch {
    return undefined;
  }
}

/** A cgroup file holding one integer; "max" (no limit) is undefined. */
function readInt(path: string): number | undefined {
  const v = readText(path)?.trim();
  if (v === undefined || v === "max" || !/^-?\d+$/.test(v)) return undefined;
  return Number(v);
}

/** The cgroup's total CPU time (cpu.stat usage_usec), in nanoseconds. */
function cpuUsageNs(root: string): bigint | undefined {
  const body = readText(`${root}/cpu.stat`);
  if (body === undefined) return undefined;
  for (const line of body.split("\n")) {
    const sp = line.indexOf(" ");
    if (sp >= 0 && line.slice(0, sp) === "usage_usec") {
      const v = line.slice(sp + 1).trim();
      return /^\d+$/.test(v) ? BigInt(v) * 1000n : undefined;
    }
  }
  return undefined;
}

/** The CPUs this process may run on (Go's runtime.NumCPU). */
export function hostCpus(): number {
  return availableParallelism() || 1;
}

/** How many CPUs the cgroup may use: its quota (cpu.max "<quota> <period>"), else the CPUs the process may run on. */
function cpuCapacity(root: string): number {
  const f = readText(`${root}/cpu.max`)?.trim().split(/\s+/) ?? [];
  if (f.length === 2 && f[0] !== "max") {
    const q = Number(f[0]);
    const p = Number(f[1]);
    if (q > 0 && p > 0) return q / p;
  }
  return hostCpus();
}

/**
 * Measures this process's container: CPU against its cgroup quota (or the
 * host's CPUs), memory against its cgroup limit, disk use of one path's
 * filesystem. The first sample reports CPU unknown: a share needs two
 * readings.
 */
export class Sampler {
  readonly root: string;
  readonly diskPath: string;
  #lastUsage = 0n;
  #lastAt: bigint | undefined;

  constructor(opts: { root?: string; diskPath?: string } = {}) {
    this.root = opts.root ?? "/sys/fs/cgroup";
    this.diskPath = opts.diskPath ?? "/";
  }

  /**
   * Measure now (`nowNs`: the sample's time and the CPU share's clock;
   * default the wall clock for the one, the monotonic for the other).
   */
  sample(nowNs?: bigint): Sample {
    const at = nowNs ?? BigInt(Date.now()) * 1_000_000n;
    const clock = nowNs ?? process.hrtime.bigint();
    const out: Sample = { service: "", instance: "", cpu: -1, memory: -1, disk: -1, atNs: at };
    const usage = cpuUsageNs(this.root);
    if (usage !== undefined) {
      if (this.#lastAt !== undefined) {
        const elapsed = clock - this.#lastAt;
        if (elapsed > 0n) out.cpu = clamp(Number(usage - this.#lastUsage) / Number(elapsed) / cpuCapacity(this.root));
      }
      this.#lastUsage = usage;
      this.#lastAt = clock;
    }
    const cur = readInt(`${this.root}/memory.current`);
    if (cur !== undefined) {
      const limit = readInt(`${this.root}/memory.max`);
      if (limit !== undefined && limit > 0) out.memory = clamp(cur / limit);
    }
    try {
      const st = statfsSync(this.diskPath);
      if (st.blocks > 0) out.disk = clamp((st.blocks - st.bfree) / st.blocks);
    } catch {
      // unknown
    }
    return out;
  }
}

// --- the store ---------------------------------------------------------------

/** Where samples are put. */
export interface Store {
  put(s: Sample): Promise<void>;
  close(): Promise<void>;
}

/** A DSN no store of this SDK accepts: not retried. */
export class StoreDsnError extends RangeError {}

type NatsConnection = Awaited<ReturnType<(typeof import("@nats-io/transport-node"))["connect"]>>;
type JetStream = ReturnType<(typeof import("@nats-io/jetstream"))["jetstream"]>;

function timeout<T>(p: Promise<T>, ms: number, what: string): Promise<T> {
  let timer: NodeJS.Timeout | undefined;
  return Promise.race([
    p,
    new Promise<never>((_, rej) => {
      timer = setTimeout(() => rej(new Error(`${what}: timed out after ${ms}ms`)), ms);
    }),
  ]).finally(() => clearTimeout(timer));
}

/** The JetStream key-value bucket: one key per instance, its latest sample the value. */
export class NatsStore implements Store {
  #nc: NatsConnection;
  #js: JetStream;
  #ensure = false;

  private constructor(nc: NatsConnection, js: JetStream) {
    this.#nc = nc;
    this.#js = js;
  }

  /** Connect to dsn and create the bucket when it is missing. */
  static async open(dsn: string, timeoutMs = 5_000): Promise<NatsStore> {
    const o = natsConnectOptions(dsn);
    const { connect } = await import("@nats-io/transport-node");
    const { jetstream } = await import("@nats-io/jetstream");
    const pending = connect({
      servers: o.servers,
      name: "w17-loadstat",
      ...(o.user !== undefined && { user: o.user, pass: o.pass ?? "" }),
      ...(o.token !== undefined && { token: o.token }),
      ...(o.tls && { tls: {} }),
      reconnect: true,
      maxReconnectAttempts: -1,
      timeout: 2000,
    });
    let nc: NatsConnection;
    try {
      nc = await timeout(pending, CONNECT_WAIT_MS, "nats connect");
    } catch (e) {
      // A connection that comes up after the attempt was given up is closed,
      // not left reconnecting beside the next attempt's.
      pending.then((c) => c.close(), () => undefined).catch(() => undefined);
      throw e;
    }
    const store = new NatsStore(nc, jetstream(nc));
    try {
      await store.ensureBucket(timeoutMs);
    } catch (e) {
      await nc.close().catch(() => undefined);
      throw e;
    }
    return store;
  }

  async ensureBucket(timeoutMs = 5_000): Promise<void> {
    const m = await this.#nc.request(`$JS.API.STREAM.CREATE.${STREAM_CONFIG.name}`, JSON.stringify(STREAM_CONFIG), {
      timeout: timeoutMs,
    });
    const resp = JSON.parse(new TextDecoder().decode(m.data)) as { error?: { err_code?: number; description?: string } };
    if (resp.error && resp.error.err_code !== JS_ERR_STREAM_NAME_IN_USE) {
      throw new Error(`loadstat: bucket ${BUCKET}: ${resp.error.description ?? JSON.stringify(resp.error)}`);
    }
  }

  /** Store s under its instance's key. After a failed put the bucket is made again first: a NATS restarted loses its memory streams. */
  async put(s: Sample, timeoutMs = DEFAULT_INTERVAL_MS): Promise<void> {
    try {
      if (this.#ensure) {
        await this.ensureBucket(timeoutMs);
        this.#ensure = false;
      }
      await this.#js.publish(`$KV.${BUCKET}.${key(s)}`, new TextEncoder().encode(encode(s)), { timeout: timeoutMs });
    } catch (e) {
      this.#ensure = true;
      throw e;
    }
  }

  async close(): Promise<void> {
    await this.#nc.close().catch(() => undefined);
  }
}

/**
 * The store dsn names: `nats://` (or `tls://`) the JetStream bucket. A DSN of
 * another scheme, or none, throws StoreDsnError.
 */
export async function openStore(dsn: string): Promise<Store> {
  const m = /^([a-zA-Z][a-zA-Z0-9+.-]*):/.exec(dsn.trim());
  if (m === null) throw new StoreDsnError(`loadstat: ${ENV_DSN} is not a store DSN (scheme://…)`);
  const scheme = m[1]!.toLowerCase();
  if (!KNOWN_SCHEMES.includes(scheme)) {
    throw new StoreDsnError(
      `loadstat: ${ENV_DSN} scheme ${JSON.stringify(scheme)} is not linked into this binary (known: ${KNOWN_SCHEMES.join(", ")}); ` +
        "a cloud provider's metric service is reported to by the Go binaries only",
    );
  }
  return NatsStore.open(dsn.trim());
}

// --- the reporter ------------------------------------------------------------

/** Resolves after ms, or as soon as signal aborts. */
function sleep(ms: number, signal: AbortSignal): Promise<void> {
  return new Promise((res) => {
    if (signal.aborted) return res();
    const t = setTimeout(done, Math.max(ms, 0));
    function done() {
      clearTimeout(t);
      signal.removeEventListener("abort", done);
      res();
    }
    signal.addEventListener("abort", done, { once: true });
  });
}

/**
 * Sample every interval and put the sample in store until signal aborts. A
 * failed put is logged once per streak, not per tick.
 */
export async function report(
  store: Store,
  service: string,
  instance: string,
  signal: AbortSignal,
  sampler: Sampler = new Sampler(),
  intervalMs = DEFAULT_INTERVAL_MS,
): Promise<void> {
  if (!(intervalMs > 0)) intervalMs = DEFAULT_INTERVAL_MS;
  let failing = false;
  let next = performance.now();
  for (;;) {
    const s = sampler.sample();
    s.service = service;
    s.instance = instance;
    let err: unknown;
    let failed = false;
    try {
      await timeout(store.put(s), intervalMs, "put");
    } catch (e) {
      err = e;
      failed = true;
    }
    if (failed && !failing && !signal.aborted) {
      logger.warn(`loadstat: ${service}/${instance}: the load is not reported: ${errorText(err, "message")}`);
      failing = true;
    } else if (!failed && failing) {
      logger.info(`loadstat: ${service}/${instance}: the load is reported again`);
      failing = false;
    }
    next += intervalMs;
    const now = performance.now();
    if (next < now) next = now; // a slow put: the missed ticks are dropped, as a Go ticker drops them
    await sleep(next - now, signal);
    if (signal.aborted) return;
  }
}

/**
 * Open dsn's store, retrying with a growing pause (1 s to 30 s) until it opens
 * or signal aborts (undefined then). A DSN no store accepts is not retried.
 */
async function openRetrying(service: string, dsn: string, signal: AbortSignal): Promise<Store | undefined> {
  let pause = 1000;
  let logged = false;
  for (;;) {
    try {
      const store = await openStore(dsn);
      if (logged) logger.info(`loadstat: ${service}: the load is reported`);
      return store;
    } catch (e) {
      if (e instanceof StoreDsnError) {
        logger.warn(`loadstat: ${service}: the load is not reported: ${e.message}`);
        return undefined;
      }
      if (!logged) {
        logger.warn(`loadstat: ${service}: the load is not reported yet (retrying): ${errorText(e, "message")}`);
        logged = true;
      }
    }
    await sleep(pause, signal);
    if (signal.aborted) return undefined;
    pause = Math.min(pause * 2, 30_000);
  }
}

/** The host name: the container's, on every target (Go's os.Hostname). */
export function instanceName(): string {
  return readText("/proc/sys/kernel/hostname")?.trim() || hostname();
}

/** The running reporter; `stop` ends it and closes its store. */
export class Reporter {
  readonly service: string;
  readonly instance: string;
  readonly done: Promise<void>;
  #abort = new AbortController();

  constructor(service: string, dsn: string, instance: string, intervalMs: number) {
    this.service = service;
    this.instance = instance;
    this.done = this.#run(dsn, intervalMs).catch((e: unknown) => {
      logger.warn(`loadstat: ${service}: ${errorText(e, "message")}`);
    });
  }

  async #run(dsn: string, intervalMs: number): Promise<void> {
    const signal = this.#abort.signal;
    const store = await openRetrying(this.service, dsn, signal);
    if (store === undefined) return;
    try {
      await report(store, this.service, this.instance, signal, new Sampler(), intervalMs);
    } finally {
      await store.close();
    }
  }

  async stop(timeoutMs = 2000): Promise<void> {
    this.#abort.abort();
    await timeout(this.done, timeoutMs, "loadstat stop").catch(() => undefined);
  }
}

/**
 * Report this process's load as service when `W17_LOAD_DSN` names a store (Go's
 * `loadstat.Start`); undefined, and nothing started, without one.
 */
export function start(
  service: string,
  environ: Record<string, string | undefined> = process.env,
  opts: { intervalMs?: number } = {},
): Reporter | undefined {
  const dsn = (environ[ENV_DSN] ?? "").trim();
  if (!dsn || !service) return undefined;
  return new Reporter(service, dsn, instanceName(), opts.intervalMs ?? DEFAULT_INTERVAL_MS);
}
