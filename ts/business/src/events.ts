/**
 * Events: the envelope, its context data, and the brokers — byte-compatible
 * with sdk/go/lib/eventbus and the generated Go emit helpers.
 *
 * The envelope is the domain's events-lock message (`<pkg>.Event`): the event
 * in its `payload` oneof, `metadata` (50001) with the originating request's
 * metadata, `labels` (50002) with its broadcast labels. A Go subscriber
 * decodes what this module publishes exactly as it decodes a Go emit
 * (protobuf-es writes fields in field-number order, as Go does).
 *
 * Brokers, as the Go adapters address them:
 *
 * - NATS JetStream: stream `<channel>` over subjects `<channel>.>` (limits
 *   retention, discard old, max age 7 days, no count limit — created or
 *   updated on first use, as Go's `ensureStream`), subject
 *   `<channel>.<topic>`, payload the marshalled envelope, header
 *   `W17-Domain: <domain>` (the manifest's domain);
 * - Redis Streams: `XADD <channel> MINID ~ <now-7d>-0 * topic <topic> payload
 *   <envelope bytes> domain <domain>`.
 * - Azure Service Bus (a connection string `Endpoint=sb://…` in the NATS DSN's
 *   place, Go's `eventbus.OpenDurable`): topic `<channel>`, one message with
 *   the envelope bytes as its body, subject `<topic>`, application
 *   properties `w17-topic: <topic>` and `W17-Domain: <domain>`.
 *
 * The domain stamp is Go's `NatsBusOptions.Domain` / `RedisBusOptions.Domain`:
 * two domains that declare the same channel name share its stream on one
 * broker, and a Go subscriber with a Domain settles unread a message stamped
 * with another domain. An empty domain stamps nothing (the wire before the
 * stamp existed).
 *
 * Emits are fire-and-forget: a failure is logged and reported, never thrown
 * into the RPC, and bounded by the publish timeout (2s).
 *
 * Delayed events (`(w17.event_emit)` with `delay` / `deliver_at`, Go's
 * `eventbus.DispatchAt`) are held in the broker until their time, in the
 * namespace Go's eventbus/delayed.go names. This module only publishes them;
 * a Go subscriber of the channel forwards each to the channel's stream when
 * it comes due:
 *
 * - NATS: a scheduled message in the channel's schedule stream
 *   `_w17sched_<channel>` (subjects `_w17sched.<channel>.>`, work-queue
 *   retention, discard old, schedules and rollups allowed — created or
 *   updated on first use), subject `_w17sched.<channel>.at.<id>`, headers
 *   `Nats-Schedule: @at <due, whole seconds rounded up>`,
 *   `Nats-Schedule-Target: _w17sched.<channel>.fire.<topic>`,
 *   `W17-Delayed-Id: <id>` and the domain stamp;
 * - Service Bus: a scheduled message (the message above, enqueued by the
 *   broker at the due time; no forwarder involved);
 * - Redis: `ZADD _w17:delayed:{<channel>} <due unix ms>
 *   "w17d1\n<id>\n<topic>\n<domain>\n<envelope bytes>"`.
 */

import { randomBytes } from "node:crypto";
import { clone, create, toBinary, type DescField, type DescMessage, type Message } from "@bufbuild/protobuf";
import { scalarZeroValue } from "@bufbuild/protobuf/reflect";
import type { Context, Metadata } from "./context.js";
import { isCredentialKey, reservedMetadataKey } from "./credentials.js";
import type { AnyMessage, Pool } from "./descriptors.js";
import type { Delivery, Emit, Invalidate } from "./manifest.js";
import { errorText, reportError } from "./observability.js";
import { AUDIENCE_KEY, HOST_KEY, LABEL_KEY_PREFIX, SCOPE_KEY_PREFIX, isGatewayOwnedKey } from "./principal.js";

export { isCredentialKey, reservedMetadataKey, LABEL_KEY_PREFIX };

/** eventbus.DefaultStreamMaxAge, in milliseconds. */
export const DEFAULT_STREAM_MAX_AGE_MS = 7 * 24 * 3600 * 1000;
/** eventbus.DefaultPublishTimeout, in milliseconds. */
export const DEFAULT_PUBLISH_TIMEOUT_MS = 2000;
export const MAX_CHANNEL_LEN = 200;
export const W17_INVALIDATE_TOPIC = "w17.invalidate";
/** eventbus.DomainHeader: the NATS header naming the emitting domain. */
export const DOMAIN_HEADER = "W17-Domain";

/** eventbus.DelayedIDHeader: a delayed event's id, its forward's dedup key. */
export const DELAYED_ID_HEADER = "W17-Delayed-Id";
/** JetStream's "stream not found" API error code. */
export const JS_ERR_STREAM_NOT_FOUND = 10059;

/** Tunables tests may lower. */
export const settings = { publishTimeoutMs: DEFAULT_PUBLISH_TIMEOUT_MS };

// --- names (eventbus/names.go) ---------------------------------------------

export class InvalidChannelError extends RangeError {
  override name = "InvalidChannelError";
}

export class InvalidTopicError extends RangeError {
  override name = "InvalidTopicError";
}

const nameChar = (c: string) => /^[A-Za-z0-9_-]$/.test(c);

export function validateChannel(name: string): void {
  if (!name) throw new InvalidChannelError("eventbus: invalid channel name: empty");
  if (Buffer.byteLength(name) > MAX_CHANNEL_LEN) {
    throw new InvalidChannelError(`eventbus: invalid channel name: ${JSON.stringify(name)} is longer than ${MAX_CHANNEL_LEN} characters`);
  }
  for (const c of name) {
    if (!nameChar(c)) {
      throw new InvalidChannelError(
        `eventbus: invalid channel name: ${JSON.stringify(name)} contains ${JSON.stringify(c)} (allowed: letters, digits, '_' and '-')`,
      );
    }
  }
  const low = name.toLowerCase();
  if (low === "w17" || low.startsWith("w17_")) {
    throw new InvalidChannelError(`eventbus: invalid channel name: ${JSON.stringify(name)} is reserved for the platform`);
  }
}

export function validateTopic(topic: string): void {
  if (!topic) throw new InvalidTopicError("eventbus: invalid topic: empty");
  for (const tok of topic.split(".")) {
    if (!tok) throw new InvalidTopicError(`eventbus: invalid topic: ${JSON.stringify(topic)} has an empty segment`);
    for (const c of tok) {
      if (c === "*" || c === ">" || /\s/u.test(c) || /\p{Cc}/u.test(c)) {
        throw new InvalidTopicError(`eventbus: invalid topic: ${JSON.stringify(topic)} contains ${JSON.stringify(c)}`);
      }
    }
  }
}

// --- context data (eventbus/eventctx.go) -------------------------------------

/** Incoming first, outgoing second, never a merge (eventbus.contextMD). */
function contextMd(ctx: Context): Metadata | undefined {
  if (ctx.incoming.size > 0) return ctx.incoming;
  if (ctx.outgoing.size > 0) return ctx.outgoing;
  return undefined;
}

/**
 * eventbus.MetadataFromContext: the request's metadata flattened for
 * `Event.metadata` — gateway-owned keys keep their FIRST value, every other
 * key its LAST non-empty one; transaction keys and credentials are dropped.
 */
export function metadataFromContext(ctx: Context): Record<string, string> | undefined {
  const md = contextMd(ctx);
  if (md === undefined) return undefined;
  const flat: Record<string, string> = {};
  for (const [k, vs] of md) {
    const v = metadataEntry(k, vs);
    if (v !== undefined) flat[k] = v;
  }
  return flat;
}

/**
 * eventbus.MetadataEntry: the value key `k` carries in an envelope,
 * undefined when none — a reserved key, an empty scope or label (no scope at
 * all), a blank host or audience; a gateway-owned key keeps its first value
 * (the host and the audience trimmed, as their readers read them), any other
 * its last non-blank one.
 */
export function metadataEntry(k: string, vs: readonly string[]): string | undefined {
  if (!vs.length || reservedMetadataKey(k)) return undefined;
  if (k === HOST_KEY || k === AUDIENCE_KEY) {
    const v = vs[0]!.trim();
    return v === "" ? undefined : v;
  }
  if (isGatewayOwnedKey(k)) {
    if (vs[0] === "" && (k.startsWith(SCOPE_KEY_PREFIX) || k.startsWith(LABEL_KEY_PREFIX))) return undefined;
    return vs[0]!;
  }
  return lastNonEmpty(vs);
}

/** The last value that is not blank, else the last value. */
function lastNonEmpty(vs: readonly string[]): string {
  for (let i = vs.length - 1; i >= 0; i--) {
    if (vs[i]!.trim() !== "") return vs[i]!;
  }
  return vs[vs.length - 1]!;
}

/**
 * eventbus.LabelsFromContext: `w17-label-*` with the prefix stripped, first
 * value; undefined when the event is unlabelled.
 */
export function labelsFromContext(ctx: Context): Record<string, string> | undefined {
  const md = contextMd(ctx);
  if (md === undefined) return undefined;
  let labels: Record<string, string> | undefined;
  for (const [k, vs] of md) {
    if (!vs.length || k.length <= LABEL_KEY_PREFIX.length || !k.startsWith(LABEL_KEY_PREFIX)) continue;
    labels ??= {};
    labels[k.slice(LABEL_KEY_PREFIX.length)] = vs[0]!;
  }
  return labels;
}

// --- the envelope ----------------------------------------------------------

function fieldByName(desc: DescMessage, name: string): DescField | undefined {
  return desc.fields.find((f) => f.name === name);
}

/** A field's raw value on a message, oneof members included (undefined when unset). */
function getField(msg: AnyMessage, f: DescField): unknown {
  if (f.oneof !== undefined) {
    const o = msg[f.oneof.localName] as { case?: string; value?: unknown } | undefined;
    return o?.case === f.localName ? o.value : undefined;
  }
  return msg[f.localName];
}

function setField(msg: AnyMessage, f: DescField, value: unknown): void {
  if (f.oneof !== undefined) msg[f.oneof.localName] = { case: f.localName, value };
  else msg[f.localName] = value;
}

function zeroOf(f: DescField): unknown {
  if (f.fieldKind === "scalar") return scalarZeroValue(f.scalar, false);
  if (f.fieldKind === "enum") return f.enum.values[0]?.number ?? 0;
  return undefined;
}

/**
 * Builds one emit's envelope from (request, response), as the generated Go
 * `emit<Svc><Method>` helper does.
 *
 * A payload binding reads a field path through the request or the response
 * (Go's chained getters: an unset message on the way reads as its zero value)
 * or takes a literal string. A proto3 `optional` target gets presence even
 * for a zero value, as Go's `proto.String(x)` wrap gives it; a message target
 * is copied only when the source message is set (Go assigns the pointer, nil
 * included).
 */
export class EnvelopeBuilder {
  readonly envelope: DescMessage;
  readonly event: DescMessage;
  readonly #payload: DescField;
  readonly #metadata: DescField;
  readonly #labels: DescField;
  readonly #pool: Pool;
  readonly emit: Emit;

  constructor(pool: Pool, emit: Emit) {
    this.#pool = pool;
    this.emit = emit;
    this.envelope = pool.schema(emit.envelope);
    this.event = pool.schema(emit.event);
    const payload = fieldByName(this.envelope, emit.envelopeField);
    if (payload === undefined) {
      throw new RangeError(`emit ${emit.method}: envelope ${emit.envelope} has no payload case ${JSON.stringify(emit.envelopeField)}`);
    }
    this.#payload = payload;
    const metadata = fieldByName(this.envelope, "metadata");
    const labels = fieldByName(this.envelope, "labels");
    if (metadata?.fieldKind !== "map") throw new RangeError(`emit ${emit.method}: envelope ${emit.envelope} has no metadata map`);
    if (labels?.fieldKind !== "map") throw new RangeError(`emit ${emit.method}: envelope ${emit.envelope} has no labels map`);
    this.#metadata = metadata;
    this.#labels = labels;
    for (const b of emit.fields) {
      if (fieldByName(this.event, b.field) === undefined) {
        throw new RangeError(`emit ${emit.method}: event ${emit.event} has no field ${JSON.stringify(b.field)}`);
      }
    }
    if (emit.delivery !== undefined && emit.delivery.source !== "") checkDeliveryPath(pool, emit, emit.delivery);
  }

  build(ctx: Context, req: Message, resp: Message): AnyMessage {
    const ev = create(this.event) as AnyMessage;
    for (const b of this.emit.fields) {
      const target = fieldByName(this.event, b.field)!;
      if (b.source === "literal") {
        if (target.fieldKind !== "scalar" || typeof scalarZeroValue(target.scalar, false) !== "string") {
          throw new TypeError(`payload ${b.field}: a literal fills a string field only`);
        }
        setField(ev, target, b.value);
        continue;
      }
      const src = (b.source === "request" ? req : resp) as AnyMessage;
      const [value, present] = walk(this.#pool, src, b.path);
      assign(ev, target, value, present);
    }
    const env = create(this.envelope) as AnyMessage;
    const md = metadataFromContext(ctx);
    if (md) Object.assign(env[this.#metadata.localName] as object, md);
    const labels = labelsFromContext(ctx);
    if (labels) Object.assign(env[this.#labels.localName] as object, labels);
    setField(env, this.#payload, ev);
    return env;
  }

  /** The envelope, marshalled. */
  marshal(env: Message): Uint8Array {
    return toBinary(this.envelope, env);
  }
}

function walk(pool: Pool, msg: AnyMessage, path: readonly string[]): [unknown, boolean] {
  let cur: unknown = msg;
  let desc: DescMessage = pool.schema(msg.$typeName);
  let present = true;
  for (const seg of path) {
    const f = fieldByName(desc, seg);
    if (f === undefined) throw new RangeError(`payload path ${path.join(".")}: ${desc.typeName} has no field ${JSON.stringify(seg)}`);
    let v = getField(cur as AnyMessage, f);
    if (f.fieldKind === "message") {
      if (v === undefined) {
        present = false;
        v = create(f.message);
      }
      desc = f.message;
    } else if (v === undefined) {
      v = zeroOf(f);
    }
    cur = v;
  }
  return [cur, present];
}

function assign(ev: AnyMessage, f: DescField, value: unknown, present: boolean): void {
  if (f.fieldKind === "map") {
    Object.assign(ev[f.localName] as object, value as object);
    return;
  }
  if (f.fieldKind === "list") {
    (ev[f.localName] as unknown[]).push(...(value as unknown[]));
    return;
  }
  if (f.fieldKind === "message") {
    if (present && value !== undefined) setField(ev, f, clone(f.message, value as Message));
    return;
  }
  setField(ev, f, value);
}

// --- delivery time (EmitConfig.delay / deliver_at) ---------------------------

/**
 * At boot: the delivery's field path names a Timestamp (deliver_at) or a
 * Duration (delay) of the method's request or response — a typo would
 * otherwise drop every one of its events at run time.
 */
function checkDeliveryPath(pool: Pool, emit: Emit, delivery: Delivery): void {
  const m = /^\/(.+)\/([^/]+)$/.exec(emit.method);
  const method = m === null ? undefined : pool.service(m[1]!).methods.find((x) => x.name === m[2]);
  if (method === undefined) throw new RangeError(`emit ${emit.method}: no such method for its delivery`);
  let desc: DescMessage = delivery.source === "request" ? method.input : method.output;
  let last: DescField | undefined;
  for (const seg of delivery.path) {
    if (last !== undefined) {
      if (last.fieldKind !== "message") throw new RangeError(`emit ${emit.method}: delivery path ${delivery.path.join(".")}: ${last.name} is not a message`);
      desc = last.message;
    }
    last = fieldByName(desc, seg);
    if (last === undefined) throw new RangeError(`emit ${emit.method}: delivery path ${delivery.path.join(".")}: ${desc.typeName} has no field ${JSON.stringify(seg)}`);
  }
  const want = delivery.kind === "at" ? TIMESTAMP : DURATION;
  if (last?.fieldKind !== "message" || last.message.typeName !== want) {
    throw new RangeError(`emit ${emit.method}: delivery path ${delivery.path.join(".")} is not a ${want}`);
  }
}

const TIMESTAMP = "google.protobuf.Timestamp";
const DURATION = "google.protobuf.Duration";

/**
 * When one emit's event is due, in unix milliseconds — undefined when it is
 * delivered at once (no delivery, or its field unset). Read after the RPC
 * returned, from its request and response; the field path is walked as a
 * payload binding walks it, so an unset message on the way is an unset field.
 * A fraction of a millisecond rounds up: an event is never early.
 */
export function dueTime(pool: Pool, delivery: Delivery | undefined, req: Message, resp: Message, now = Date.now()): number | undefined {
  if (delivery === undefined) return undefined;
  if (delivery.kind === "delay" && delivery.source === "") return now + delivery.delayMs;
  const src = (delivery.source === "request" ? req : resp) as AnyMessage;
  const want = delivery.kind === "at" ? TIMESTAMP : DURATION;
  const [value, present] = walk(pool, src, delivery.path);
  const got = (value as AnyMessage | undefined)?.$typeName;
  if (got !== want) {
    throw new TypeError(`delivery path ${delivery.path.join(".")}: want a ${want}, not ${got ?? typeof value}`);
  }
  if (!present) return undefined;
  const v = value as { seconds: bigint; nanos: number };
  const ms = Number(v.seconds) * 1000 + Math.ceil(v.nanos / 1e6);
  return delivery.kind === "at" ? ms + delivery.offsetMs : now + ms;
}

// --- brokers ---------------------------------------------------------------

export interface Dispatcher {
  dispatch(ctx: Context, channel: string, topic: string, payload: Uint8Array): Promise<void>;
  /**
   * Hold the event until `dueMs` (unix milliseconds), then deliver it (Go's
   * eventbus.DelayedDispatcher). A due time not after now dispatches at once.
   * A dispatcher without it cannot delay: {@link fire} reports such an emit
   * rather than delivering it early.
   */
  dispatchAt?(ctx: Context, channel: string, topic: string, payload: Uint8Array, dueMs: number): Promise<void>;
  close(): Promise<void>;
  /** Bounds one dispatch; the default is the publish timeout. */
  readonly publishTimeoutMs?: number;
}

/** Records dispatches in memory (tests, and a tier with no broker). */
export class MemoryPublisher implements Dispatcher {
  readonly published: [channel: string, topic: string, payload: Uint8Array][] = [];
  /** Delayed events, recorded with their due time and never delivered (nothing here forwards them). */
  readonly delayed: [channel: string, topic: string, payload: Uint8Array, dueMs: number][] = [];

  dispatch(_ctx: Context, channel: string, topic: string, payload: Uint8Array): Promise<void> {
    validateChannel(channel);
    validateTopic(topic);
    this.published.push([channel, topic, payload]);
    return Promise.resolve();
  }

  dispatchAt(ctx: Context, channel: string, topic: string, payload: Uint8Array, dueMs: number): Promise<void> {
    if (dueMs <= Date.now()) return this.dispatch(ctx, channel, topic, payload);
    validateChannel(channel);
    validateTopic(topic);
    this.delayed.push([channel, topic, payload, dueMs]);
    return Promise.resolve();
  }

  close(): Promise<void> {
    return Promise.resolve();
  }
}

function withTimeout<T>(p: Promise<T>, ms: number, what: string): Promise<T> {
  let timer: NodeJS.Timeout | undefined;
  return Promise.race([
    p,
    new Promise<never>((_, reject) => {
      timer = setTimeout(() => reject(new Error(`${what}: timed out after ${ms}ms`)), ms);
    }),
  ]).finally(() => clearTimeout(timer));
}

/** The JetStream calls the publisher makes (a test may fake them). */
export interface JetStreamLike {
  updateStream(cfg: StreamSpec): Promise<void>;
  addStream(cfg: StreamSpec): Promise<void>;
  /** `headers` (when given) ride the message as NATS headers. */
  publish(subject: string, payload: Uint8Array, timeoutMs: number, headers?: Record<string, string>): Promise<void>;
  /**
   * A JetStream API request (`$JS.API.…`) with a JSON body; resolves to the
   * decoded JSON response, its `error` included (the caller checks it). The
   * schedule stream goes through it: the client library's stream config
   * may not know `allow_msg_schedules`.
   */
  apiRequest(
    subject: string,
    body: object,
    timeoutMs: number,
  ): Promise<{ error?: { code?: number; err_code?: number; description?: string }; config?: Record<string, unknown> }>;
  isClosed(): boolean;
  close(): Promise<void>;
}

/** The stream eventbus.ensureStream declares. */
export interface StreamSpec {
  name: string;
  subjects: string[];
  retention: "limits";
  discard: "old";
  /** Milliseconds, 0 for none. */
  maxAgeMs: number;
  maxMsgs: number;
}

/**
 * The schedule stream eventbus.ensureSchedStream declares, in JetStream's
 * own JSON field names. No age or count limit: work-queue retention drops a
 * fired event once forwarded, and the broker purges a schedule when it fires.
 */
export function schedStreamConfig(channel: string): Record<string, unknown> {
  return {
    name: `_w17sched_${channel}`,
    subjects: [`_w17sched.${channel}.>`],
    retention: "workqueue",
    discard: "old",
    allow_msg_schedules: true,
    allow_rollup_hdrs: true,
  };
}

/** `@at <RFC 3339 UTC, whole seconds>`, rounded up: the broker has whole seconds, and an event is never early. */
export function natsScheduleAt(dueMs: number): string {
  const secs = Math.ceil(dueMs / 1000);
  return `@at ${new Date(secs * 1000).toISOString().replace(/\.\d{3}Z$/, "Z")}`;
}

/** A delayed event's id: 32 lowercase hex characters (eventbus.delayedID). */
export function delayedId(): string {
  return randomBytes(16).toString("hex");
}

/**
 * The NATS server has no message schedules (JetStream before nats-server
 * 2.12): it accepts the schedule stream, ignoring the setting it does not
 * know, and keeps a scheduled publish as a message that never fires — so a
 * delayed emit there is refused (Go's eventbus.ErrNoMessageSchedules).
 */
export class NoMessageSchedulesError extends Error {
  override name = "NoMessageSchedulesError";
}

/** A missing stream, or none answering on its subject. */
export class StreamMissingError extends Error {
  override name = "StreamMissingError";
}

/** Publishes to NATS JetStream as eventbus.NatsBus.Dispatch does. */
export class NatsPublisher implements Dispatcher {
  readonly publishTimeoutMs: number;
  readonly #streams = new Set<string>();
  readonly #schedStreams = new Set<string>();
  readonly js: JetStreamLike;

  /** The emitting domain, stamped as the `W17-Domain` header; "" stamps nothing. */
  readonly domain: string;

  constructor(js: JetStreamLike, opts: { publishTimeoutMs?: number; maxAgeMs?: number; maxMsgs?: number; domain?: string } = {}) {
    this.js = js;
    this.domain = opts.domain ?? "";
    this.publishTimeoutMs = opts.publishTimeoutMs ?? DEFAULT_PUBLISH_TIMEOUT_MS;
    this.maxAgeMs = opts.maxAgeMs ?? DEFAULT_STREAM_MAX_AGE_MS;
    this.maxMsgs = opts.maxMsgs ?? -1;
  }

  readonly maxAgeMs: number;
  readonly maxMsgs: number;

  /**
   * Connect, retrying an unreachable broker for connectWaitMs
   * (eventbus.DefaultConnectWait: a broker started in the same deploy).
   */
  static async connect(
    dsn: string,
    opts: { connectWaitMs?: number; publishTimeoutMs?: number; maxAgeMs?: number; domain?: string } = {},
  ): Promise<NatsPublisher> {
    const o = natsConnectOptions(dsn);
    return new NatsPublisher(await natsJetStream(o, opts.connectWaitMs ?? 30_000), opts);
  }

  async #ensureStream(channel: string): Promise<void> {
    if (this.#streams.has(channel)) return;
    const cfg: StreamSpec = {
      name: channel,
      subjects: [`${channel}.>`],
      retention: "limits",
      discard: "old",
      maxAgeMs: this.maxAgeMs > 0 ? this.maxAgeMs : 0,
      maxMsgs: this.maxMsgs,
    };
    // CreateOrUpdateStream: update first, create when it does not exist.
    try {
      await this.js.updateStream(cfg);
    } catch (e) {
      if (!(e instanceof StreamMissingError)) throw e;
      await this.js.addStream(cfg);
    }
    this.#streams.add(channel);
  }

  async dispatch(_ctx: Context, channel: string, topic: string, payload: Uint8Array): Promise<void> {
    validateChannel(channel);
    validateTopic(topic);
    if (this.js.isClosed()) throw new Error("eventbus nats: connection is closed");
    const subject = `${channel}.${topic}`;
    const headers = this.domain ? { [DOMAIN_HEADER]: this.domain } : undefined;
    const go = async () => {
      await this.#ensureStream(channel);
      try {
        await this.js.publish(subject, payload, this.publishTimeoutMs, headers);
      } catch (e) {
        if (!(e instanceof StreamMissingError)) throw e;
        // The broker lost the stream (recreated without persistence):
        // forget it, re-create it, publish once more.
        this.#streams.delete(channel);
        await this.#ensureStream(channel);
        await this.js.publish(subject, payload, this.publishTimeoutMs, headers);
      }
    };
    await withTimeout(go(), this.publishTimeoutMs, `eventbus nats: publish ${subject}`);
  }

  /** The channel's schedule stream: update it, create it when there is none (CreateOrUpdateStream). */
  async #ensureSchedStream(channel: string): Promise<void> {
    if (this.#schedStreams.has(channel)) return;
    const cfg = schedStreamConfig(channel);
    const name = cfg.name as string;
    let r = await this.js.apiRequest(`$JS.API.STREAM.UPDATE.${name}`, cfg, this.publishTimeoutMs);
    if (r.error?.err_code === JS_ERR_STREAM_NOT_FOUND) {
      r = await this.js.apiRequest(`$JS.API.STREAM.CREATE.${name}`, cfg, this.publishTimeoutMs);
    }
    if (r.error !== undefined) {
      throw new Error(`eventbus nats: ensure schedule stream ${JSON.stringify(name)}: ${r.error.description ?? JSON.stringify(r.error)}`);
    }
    // Read the setting back: a server before 2.12 answers without it, and
    // would keep every scheduled publish as a message that never fires.
    if (r.config?.allow_msg_schedules !== true) {
      throw new NoMessageSchedulesError(
        `eventbus nats: delayed events on ${JSON.stringify(channel)}: the server has no message schedules ` +
          "(nats-server 2.12 or later is needed for delayed events)",
      );
    }
    this.#schedStreams.add(channel);
  }

  /** eventbus.NatsBus.DispatchAt: a scheduled message in the channel's schedule stream. */
  async dispatchAt(ctx: Context, channel: string, topic: string, payload: Uint8Array, dueMs: number): Promise<void> {
    if (dueMs <= Date.now()) return this.dispatch(ctx, channel, topic, payload);
    validateChannel(channel);
    validateTopic(topic);
    if (this.js.isClosed()) throw new Error("eventbus nats: connection is closed");
    const id = delayedId();
    const subject = `_w17sched.${channel}.at.${id}`;
    const headers: Record<string, string> = {
      "Nats-Schedule": natsScheduleAt(dueMs),
      "Nats-Schedule-Target": `_w17sched.${channel}.fire.${topic}`,
      [DELAYED_ID_HEADER]: id,
    };
    if (this.domain) headers[DOMAIN_HEADER] = this.domain;
    const go = async () => {
      await this.#ensureSchedStream(channel);
      try {
        await this.js.publish(subject, payload, this.publishTimeoutMs, headers);
      } catch (e) {
        if (!(e instanceof StreamMissingError)) throw e;
        // As dispatch: the broker lost the stream; re-create it, publish once more.
        this.#schedStreams.delete(channel);
        await this.#ensureSchedStream(channel);
        await this.js.publish(subject, payload, this.publishTimeoutMs, headers);
      }
    };
    await withTimeout(go(), this.publishTimeoutMs, `eventbus nats: schedule ${subject}`);
  }

  async close(): Promise<void> {
    if (!this.js.isClosed()) await this.js.close();
  }
}

/** What a NATS DSN connects with. */
export interface NatsConnectOptions {
  /** `host:port`, one per server of the list. */
  servers: string[];
  user?: string;
  pass?: string;
  token?: string;
  tls: boolean;
}

/**
 * A NATS DSN as nats.go's `nats.Connect` (and nats.py) read it: a
 * comma-separated list of `nats://` / `tls://` URLs (the first must carry
 * its scheme; a later one without is `nats://`), port 4222 by default,
 * TLS when any of them is `tls://`. A URL's `user:pass@` is user and
 * password; a bare `user@` (no colon) is a TOKEN, not a user with an empty
 * password. nats.js takes one set of credentials for the connection: the
 * first URL that carries any supplies them, as the first server is the one
 * dialled first.
 */
export function natsConnectOptions(dsn: string): NatsConnectOptions {
  const out: NatsConnectOptions = { servers: [], tls: false };
  let creds = false;
  for (const raw of dsn.split(",")) {
    let s = raw.trim();
    if (!s) continue;
    // Past the first, a server without a scheme is nats://, as nats.go adds it.
    if (out.servers.length && !s.includes("://")) s = `nats://${s}`;
    const m = /^(nats|tls):\/\/(.*)$/.exec(s);
    if (m === null) throw new RangeError("NATS DSN must use nats:// or tls:// scheme");
    if (m[1] === "tls") out.tls = true;
    let url: URL;
    try {
      url = new URL(s);
    } catch {
      throw new RangeError(`NATS DSN: ${JSON.stringify(redactNats(s))} is not a URL`);
    }
    if (!url.hostname) throw new RangeError(`NATS DSN: ${JSON.stringify(redactNats(s))} names no host`);
    out.servers.push(`${url.hostname}:${url.port || "4222"}`);
    // The userinfo as written: URL cannot tell "user@" from "user:@".
    const authority = m[2]!.split(/[/?#]/, 1)[0]!;
    const at = authority.lastIndexOf("@");
    if (at < 0 || creds) continue;
    creds = true;
    const info = authority.slice(0, at);
    const colon = info.indexOf(":");
    if (colon < 0) out.token = decodeURIComponent(info);
    else {
      out.user = decodeURIComponent(info.slice(0, colon));
      out.pass = decodeURIComponent(info.slice(colon + 1));
    }
  }
  if (!out.servers.length) throw new RangeError("NATS DSN must use nats:// or tls:// scheme");
  return out;
}

/** A NATS URL without its credentials, for an error message. */
function redactNats(s: string): string {
  return s.replace(/^([a-z]+:\/\/)[^/?#]*@/i, "$1***@");
}

/** The real JetStream, behind {@link JetStreamLike}. */
async function natsJetStream(o: NatsConnectOptions, connectWaitMs: number): Promise<JetStreamLike> {
  const { connect, headers: natsHeaders } = await import("@nats-io/transport-node");
  const jsmod = await import("@nats-io/jetstream");
  const deadline = Date.now() + connectWaitMs;
  let nc: Awaited<ReturnType<typeof connect>>;
  for (;;) {
    try {
      nc = await connect({
        servers: o.servers,
        ...(o.user !== undefined && { user: o.user, pass: o.pass ?? "" }),
        ...(o.token !== undefined && { token: o.token }),
        ...(o.tls && { tls: {} }),
        reconnect: true,
        maxReconnectAttempts: -1,
        timeout: 2000,
      });
      break;
    } catch (e) {
      if (Date.now() >= deadline) throw new Error(`nats connect: ${String(e)}`, { cause: e });
      await new Promise((r) => setTimeout(r, 500));
    }
  }
  const jsm = await jsmod.jetstreamManager(nc);
  const js = jsmod.jetstream(nc);
  const isMissing = (e: unknown): boolean => {
    if (e instanceof jsmod.JetStreamApiError && e.code === jsmod.JetStreamApiCodes.StreamNotFound) return true;
    const name = (e as { name?: string } | null)?.name ?? "";
    const cause = (e as { cause?: { name?: string } } | null)?.cause?.name ?? "";
    return name === "StreamNotFoundError" || name === "NoRespondersError" || cause === "NoRespondersError" ||
      (e as { code?: unknown } | null)?.code === 503;
  };
  const toCfg = (s: StreamSpec) => ({
    name: s.name,
    subjects: s.subjects,
    retention: jsmod.RetentionPolicy.Limits,
    discard: jsmod.DiscardPolicy.Old,
    max_age: s.maxAgeMs * 1_000_000,
    max_msgs: s.maxMsgs,
  });
  return {
    async updateStream(s) {
      try {
        const { name, ...rest } = toCfg(s);
        await jsm.streams.update(name, rest);
      } catch (e) {
        if (isMissing(e)) throw new StreamMissingError(String(e), { cause: e });
        throw e;
      }
    },
    async addStream(s) {
      await jsm.streams.add(toCfg(s));
    },
    async publish(subject, payload, timeoutMs, headers) {
      try {
        let h: ReturnType<typeof natsHeaders> | undefined;
        if (headers !== undefined) {
          h = natsHeaders();
          for (const [k, v] of Object.entries(headers)) h.set(k, v);
        }
        await js.publish(subject, payload, { timeout: timeoutMs, ...(h !== undefined && { headers: h }) });
      } catch (e) {
        if (isMissing(e)) throw new StreamMissingError(String(e), { cause: e });
        throw e;
      }
    },
    async apiRequest(subject, body, timeoutMs) {
      const m = await nc.request(subject, JSON.stringify(body), { timeout: timeoutMs });
      return JSON.parse(new TextDecoder().decode(m.data)) as Awaited<ReturnType<JetStreamLike["apiRequest"]>>;
    },
    isClosed: () => nc.isClosed(),
    async close() {
      await nc.drain();
    },
  };
}

/** The Redis calls the publisher makes (ioredis, or a test fake). */
export interface RedisLike {
  xadd(...args: (string | Buffer | number)[]): Promise<unknown>;
  xtrim(...args: (string | number)[]): Promise<unknown>;
  zadd(...args: (string | Buffer | number)[]): Promise<unknown>;
  quit(): Promise<unknown>;
}

/**
 * A delayed set's member, byte for byte Go's redisDelayedMember: the payload
 * raw after the header lines, the domain empty when there is none.
 */
export function redisDelayedMember(id: string, topic: string, domain: string, payload: Uint8Array): Buffer {
  return Buffer.concat([Buffer.from(`w17d1\n${id}\n${topic}\n${domain}\n`), Buffer.from(payload)]);
}

/** Appends to Redis Streams as eventbus.RedisBus.Dispatch does. */
export class RedisPublisher implements Dispatcher {
  readonly publishTimeoutMs: number;
  readonly maxAgeMs: number;
  readonly maxMsgs: number;
  readonly #clock: () => number;
  readonly client: RedisLike;
  /** The emitting domain, stamped as the entry's `domain` field; "" stamps nothing. */
  readonly domain: string;

  constructor(
    client: RedisLike,
    opts: { publishTimeoutMs?: number; maxAgeMs?: number; maxMsgs?: number; clock?: () => number; domain?: string } = {},
  ) {
    this.client = client;
    this.domain = opts.domain ?? "";
    this.publishTimeoutMs = opts.publishTimeoutMs ?? DEFAULT_PUBLISH_TIMEOUT_MS;
    this.maxAgeMs = opts.maxAgeMs ?? DEFAULT_STREAM_MAX_AGE_MS;
    this.maxMsgs = opts.maxMsgs ?? 0;
    this.#clock = opts.clock ?? Date.now;
  }

  /** `redis://` / `rediss://`; `cluster=true` selects a cluster client (lib/redis). */
  static async connect(dsn: string, opts: { publishTimeoutMs?: number; maxAgeMs?: number; domain?: string } = {}): Promise<RedisPublisher> {
    const u = new URL(dsn);
    if (u.protocol !== "redis:" && u.protocol !== "rediss:") {
      throw new RangeError(`redis DSN: scheme ${JSON.stringify(u.protocol.replace(/:$/, ""))}, want redis or rediss`);
    }
    let cluster = false;
    const vals = u.searchParams.getAll("cluster");
    if (vals.length) {
      if (vals.length !== 1 || !["1", "t", "true", "0", "f", "false"].includes(vals[0]!.toLowerCase())) {
        throw new RangeError("redis DSN: cluster=<bool> given more than once or not a bool");
      }
      cluster = ["1", "t", "true"].includes(vals[0]!.toLowerCase());
      if (cluster && !["", "/", "/0"].includes(u.pathname)) throw new RangeError("redis DSN: a cluster has database 0 only");
      u.searchParams.delete("cluster");
      if (cluster) u.pathname = "";
    }
    const { Redis, Cluster } = await import("ioredis");
    let client: RedisLike & { ping(): Promise<unknown> };
    if (cluster) {
      client = new (Cluster as unknown as new (...a: unknown[]) => RedisLike & { ping(): Promise<unknown> })([{ host: u.hostname, port: Number(u.port || 6379) }], {
        redisOptions: {
          ...(u.username && { username: decodeURIComponent(u.username) }),
          ...(u.password && { password: decodeURIComponent(u.password) }),
          ...(u.protocol === "rediss:" && { tls: {} }),
        },
      });
    } else {
      client = new Redis(u.toString(), { lazyConnect: false, maxRetriesPerRequest: 3 }) as unknown as RedisLike & { ping(): Promise<unknown> };
    }
    await withTimeout(client.ping(), 5000, "redis ping");
    return new RedisPublisher(client, opts);
  }

  async dispatch(_ctx: Context, channel: string, topic: string, payload: Uint8Array): Promise<void> {
    validateChannel(channel);
    validateTopic(topic);
    const args: (string | Buffer | number)[] = [channel];
    if (this.maxAgeMs > 0) args.push("MINID", "~", `${Math.trunc(this.#clock() - this.maxAgeMs)}-0`);
    else if (this.maxMsgs > 0) args.push("MAXLEN", "~", this.maxMsgs);
    args.push("*", "topic", topic, "payload", Buffer.from(payload));
    if (this.domain) args.push("domain", this.domain);
    const go = async () => {
      await this.client.xadd(...args);
      if (this.maxAgeMs > 0 && this.maxMsgs > 0) {
        try {
          await this.client.xtrim(channel, "MAXLEN", "~", this.maxMsgs);
        } catch {
          // best effort, the next append trims again
        }
      }
    };
    await withTimeout(go(), this.publishTimeoutMs, `eventbus redis: XADD ${channel}`);
  }

  /**
   * eventbus.RedisBus.DispatchAt: a member of the channel's delayed set,
   * scored by its due time. One key, so a cluster client needs nothing more;
   * its hash tag puts it in the slot of the channel's stream for the mover.
   */
  async dispatchAt(ctx: Context, channel: string, topic: string, payload: Uint8Array, dueMs: number): Promise<void> {
    if (dueMs <= this.#clock()) return this.dispatch(ctx, channel, topic, payload);
    validateChannel(channel);
    validateTopic(topic);
    // The braces are a cluster hash tag: the set shares the slot of the
    // channel's stream, which the Go mover's one script touches together.
    const key = `_w17:delayed:{${channel}}`;
    const member = redisDelayedMember(delayedId(), topic, this.domain, payload);
    await withTimeout(this.client.zadd(key, dueMs, member), this.publishTimeoutMs, `eventbus redis: ZADD ${key}`);
  }

  async close(): Promise<void> {
    await this.client.quit();
  }
}

// --- Azure Service Bus (eventbus/servicebus.go) ------------------------------

/** eventbus.sbPropTopic: the application property carrying the topic. */
export const SB_PROP_TOPIC = "w17-topic";

/**
 * eventbus.IsServiceBusDSN: an Azure Service Bus connection string
 * (`Endpoint=sb://…;SharedAccessKeyName=…;SharedAccessKey=…`), given in the
 * NATS DSN's place by a deploy target without NATS.
 */
export function isServiceBusDsn(dsn: string): boolean {
  return dsn.trim().toLowerCase().startsWith("endpoint=sb://");
}

/** The Service Bus emulator's connection string: its entities come from its config file. */
export function isServiceBusEmulator(dsn: string): boolean {
  return dsn.toLowerCase().includes("usedevelopmentemulator=true");
}

/** A connection string's key kept out of a message (eventbus.sbRedact). */
export function redactServiceBus(s: string): string {
  return s.replace(/(sharedaccesskey=)[^; "]*/gi, "$1REDACTED");
}

/** One message as eventbus.ServiceBusBus.message builds it. */
export interface ServiceBusMessageLike {
  body: Buffer;
  subject: string;
  applicationProperties: Record<string, string>;
}

/** The sender calls the publisher makes (`@azure/service-bus`'s ServiceBusSender, or a test fake). */
export interface ServiceBusSenderLike {
  sendMessages(message: ServiceBusMessageLike): Promise<unknown>;
  scheduleMessages(message: ServiceBusMessageLike, scheduledEnqueueTimeUtc: Date): Promise<unknown>;
  close(): Promise<unknown>;
}

/** The client calls the publisher makes (`ServiceBusClient`, or a test fake). */
export interface ServiceBusClientLike {
  createSender(topic: string): ServiceBusSenderLike;
  close(): Promise<unknown>;
}

/** The topic a channel is created as (`ServiceBusAdministrationClient.createTopic`'s options). */
export interface ServiceBusTopicSpec {
  requiresDuplicateDetection: boolean;
  /** xsd:duration. */
  duplicateDetectionHistoryTimeWindow: string;
  /** xsd:duration. */
  defaultMessageTimeToLive: string;
}

/** The administration calls the publisher makes (`ServiceBusAdministrationClient`, or a test fake). */
export interface ServiceBusAdminLike {
  topicExists(name: string): Promise<boolean>;
  createTopic(name: string, spec: ServiceBusTopicSpec): Promise<unknown>;
}

/** eventbus.isoSeconds: milliseconds as an xsd:duration of whole seconds (at least one). */
export function isoSeconds(ms: number): string {
  return `PT${Math.max(1, Math.trunc(ms / 1000))}S`;
}

/** A 409 from the administration API: someone created the entity first. */
function isConflict(e: unknown): boolean {
  const o = e as { statusCode?: unknown; code?: unknown } | null;
  return o?.statusCode === 409 || o?.code === "MessageEntityAlreadyExistsError" || o?.code === "MessagingEntityAlreadyExists";
}

/**
 * Publishes to Azure Service Bus as eventbus.ServiceBusBus.Dispatch does —
 * the durable broker of the channels with the NATS transport on a deploy
 * target without NATS: the channel is a topic of the same name, the event
 * one message (the envelope bytes as its body, the topic as its subject and
 * its `w17-topic` property, the domain as `W17-Domain`), a delayed event a
 * scheduled message the broker holds until its time.
 *
 * The topic is created on first use (duplicate detection on, 10 minute
 * window, messages kept 7 days) when it does not exist — not against the
 * emulator, whose entities come from its configuration.
 */
export class ServiceBusPublisher implements Dispatcher {
  readonly publishTimeoutMs: number;
  readonly maxAgeMs: number;
  readonly client: ServiceBusClientLike;
  /** undefined: topics are not ours to create (the emulator). */
  readonly admin: ServiceBusAdminLike | undefined;
  /** The emitting domain, stamped as the `W17-Domain` property; "" stamps nothing. */
  readonly domain: string;
  readonly #topics = new Set<string>();
  readonly #senders = new Map<string, ServiceBusSenderLike>();
  #closed = false;

  constructor(
    client: ServiceBusClientLike,
    admin: ServiceBusAdminLike | undefined,
    opts: { publishTimeoutMs?: number; maxAgeMs?: number; domain?: string } = {},
  ) {
    this.client = client;
    this.admin = admin;
    this.domain = opts.domain ?? "";
    this.publishTimeoutMs = opts.publishTimeoutMs ?? DEFAULT_PUBLISH_TIMEOUT_MS;
    this.maxAgeMs = opts.maxAgeMs ?? DEFAULT_STREAM_MAX_AGE_MS;
  }

  /** Opens the clients for a connection string; nothing is dialled until the first send. */
  static async connect(dsn: string, opts: { publishTimeoutMs?: number; maxAgeMs?: number; domain?: string } = {}): Promise<ServiceBusPublisher> {
    if (!isServiceBusDsn(dsn)) throw new RangeError("Service Bus DSN must be a connection string (Endpoint=sb://…)");
    const cs = dsn.trim();
    const sb = await import("@azure/service-bus");
    let client: ServiceBusClientLike;
    let admin: ServiceBusAdminLike | undefined;
    try {
      const c = new sb.ServiceBusClient(cs);
      client = {
        createSender: (topic) => {
          const s = c.createSender(topic);
          return {
            sendMessages: (m) => s.sendMessages(m),
            scheduleMessages: (m, at) => s.scheduleMessages(m, at),
            close: () => s.close(),
          };
        },
        close: () => c.close(),
      };
      if (!isServiceBusEmulator(cs)) {
        const a = new sb.ServiceBusAdministrationClient(cs);
        admin = {
          topicExists: (name) => a.topicExists(name),
          createTopic: (name, spec) => a.createTopic(name, spec),
        };
      }
    } catch (e) {
      throw new Error(`servicebus: ${redactServiceBus(errorText(e))}`, { cause: e });
    }
    return new ServiceBusPublisher(client, admin, opts);
  }

  /** eventbus.ServiceBusBus.message. */
  message(topic: string, payload: Uint8Array): ServiceBusMessageLike {
    const applicationProperties: Record<string, string> = { [SB_PROP_TOPIC]: topic };
    if (this.domain) applicationProperties[DOMAIN_HEADER] = this.domain;
    return { body: Buffer.from(payload), subject: topic, applicationProperties };
  }

  /** eventbus.ServiceBusBus.ensureTopic: once per channel per process; an existing topic is kept as it is. */
  async #ensureTopic(channel: string): Promise<void> {
    if (this.admin === undefined || this.#topics.has(channel)) return;
    if (!(await this.admin.topicExists(channel))) {
      try {
        await this.admin.createTopic(channel, {
          requiresDuplicateDetection: true,
          duplicateDetectionHistoryTimeWindow: isoSeconds(10 * 60 * 1000),
          defaultMessageTimeToLive: isoSeconds(this.maxAgeMs > 0 ? this.maxAgeMs : DEFAULT_STREAM_MAX_AGE_MS),
        });
      } catch (e) {
        if (!isConflict(e)) throw e;
      }
    }
    this.#topics.add(channel);
  }

  #sender(channel: string): ServiceBusSenderLike {
    if (this.#closed) throw new Error("eventbus servicebus: the publisher is closed");
    let s = this.#senders.get(channel);
    if (s === undefined) {
      s = this.client.createSender(channel);
      this.#senders.set(channel, s);
    }
    return s;
  }

  async #send(channel: string, topic: string, payload: Uint8Array, at: Date | undefined): Promise<void> {
    validateChannel(channel);
    validateTopic(topic);
    const msg = this.message(topic, payload);
    const go = async () => {
      await this.#ensureTopic(channel);
      const s = this.#sender(channel);
      if (at === undefined) await s.sendMessages(msg);
      else await s.scheduleMessages(msg, at);
    };
    try {
      await withTimeout(go(), this.publishTimeoutMs, `eventbus servicebus: ${at === undefined ? "send" : "schedule"} ${channel}/${topic}`);
    } catch (e) {
      throw e instanceof Error ? Object.assign(e, { message: redactServiceBus(e.message) }) : e;
    }
  }

  async dispatch(_ctx: Context, channel: string, topic: string, payload: Uint8Array): Promise<void> {
    await this.#send(channel, topic, payload, undefined);
  }

  /** eventbus.ServiceBusBus.DispatchAt: a scheduled message, enqueued by the broker at `dueMs`. */
  async dispatchAt(ctx: Context, channel: string, topic: string, payload: Uint8Array, dueMs: number): Promise<void> {
    if (dueMs <= Date.now()) return this.dispatch(ctx, channel, topic, payload);
    await this.#send(channel, topic, payload, new Date(dueMs));
  }

  async close(): Promise<void> {
    if (this.#closed) return;
    this.#closed = true;
    const senders = [...this.#senders.values()];
    this.#senders.clear();
    for (const s of senders) {
      try {
        await s.close();
      } catch {
        // closing anyway
      }
    }
    await this.client.close();
  }
}

/**
 * Go's eventbus `Route`: a channel declared on Redis Streams goes to the
 * Redis bus, every other channel to the NATS bus. When the bus a channel
 * belongs to is not configured (its DSN is empty) the event is dropped —
 * never sent to the other bus, because the subscriber reads each channel
 * from its declared transport only.
 */
export class Router implements Dispatcher {
  readonly redisChannels: ReadonlySet<string>;
  readonly nats: Dispatcher | undefined;
  readonly redis: Dispatcher | undefined;

  constructor(nats: Dispatcher | undefined, redis: Dispatcher | undefined, redisChannels: readonly string[] = []) {
    this.nats = nats;
    this.redis = redis;
    this.redisChannels = new Set(redisChannels);
  }

  forChannel(channel: string): Dispatcher | undefined {
    return this.redisChannels.has(channel) ? this.redis : this.nats;
  }

  get publishTimeoutMs(): number {
    return Math.max(this.nats?.publishTimeoutMs ?? 0, this.redis?.publishTimeoutMs ?? 0) || DEFAULT_PUBLISH_TIMEOUT_MS;
  }

  async dispatch(ctx: Context, channel: string, topic: string, payload: Uint8Array): Promise<void> {
    const d = this.forChannel(channel);
    if (d === undefined) return;
    await d.dispatch(ctx, channel, topic, payload);
  }

  async dispatchAt(ctx: Context, channel: string, topic: string, payload: Uint8Array, dueMs: number): Promise<void> {
    const d = this.forChannel(channel);
    if (d === undefined) return;
    await dispatchAt(d, ctx, channel, topic, payload, dueMs);
  }

  async close(): Promise<void> {
    for (const d of [this.nats, this.redis]) if (d !== undefined) await d.close();
  }
}

/**
 * eventbus.EmitInvalidate per entity: a bare `w17.InvalidateEvent` (not
 * wrapped in the envelope) with the request's labels and no ids.
 */
export function invalidateEvents(pool: Pool, inv: Invalidate, ctx: Context): AnyMessage[] {
  const schema = pool.schema("w17.InvalidateEvent");
  const labels = labelsFromContext(ctx) ?? {};
  return inv.entities.map((entity) => create(schema, { group: inv.group, message: entity, labels: { ...labels } }) as AnyMessage);
}

/** Raised for a delayed event a dispatcher cannot hold (eventbus.ErrDelayUnsupported). */
export class DelayUnsupportedError extends Error {
  override name = "DelayUnsupportedError";
}

/**
 * eventbus.DispatchAt: deliver at `dueMs`, or at once when that is not after
 * now; a dispatcher that cannot hold an event refuses it rather than
 * delivering it early.
 */
export function dispatchAt(d: Dispatcher, ctx: Context, channel: string, topic: string, payload: Uint8Array, dueMs: number): Promise<void> {
  if (dueMs <= Date.now()) return d.dispatch(ctx, channel, topic, payload);
  if (d.dispatchAt === undefined) {
    return Promise.reject(new DelayUnsupportedError("eventbus: this dispatcher cannot hold an event until a time (no dispatchAt)"));
  }
  return d.dispatchAt(ctx, channel, topic, payload, dueMs);
}

/**
 * Publish fire-and-forget: a failure is reported, never thrown (the RPC
 * already succeeded). Runs detached from the request's cancellation, bounded
 * by the dispatcher's publish timeout as Go bounds each Dispatch: a broker
 * that stopped answering must not hold the committing path (nor the drain).
 * With `dueMs` (unix milliseconds) the event is held until then
 * ({@link dispatchAt}).
 */
export async function fire(
  dispatcher: Dispatcher | undefined,
  ctx: Context,
  channel: string,
  topic: string,
  payload: Uint8Array,
  what = "",
  dueMs?: number,
): Promise<void> {
  if (dispatcher === undefined) return;
  const timeout = dispatcher.publishTimeoutMs ?? settings.publishTimeoutMs;
  const c = ctx.withoutCancel();
  try {
    const sent = dueMs === undefined ? dispatcher.dispatch(c, channel, topic, payload) : dispatchAt(dispatcher, c, channel, topic, payload, dueMs);
    await withTimeout(sent, timeout, `${channel}/${topic}`);
  } catch (e) {
    reportError(ctx, new Error(`eventbus: emit ${channel}/${topic}${what ? ` for ${what}` : ""} failed: ${errorText(e)}`));
  }
}
