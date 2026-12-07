/**
 * Store aliases: the named stores of the business tier, served by the
 * business companion.
 *
 * A Go business tier opens its aliases through `sdk/go/lib/storage`
 * in-process; this tier calls the same Go code in the companion over
 * `w17.common.stores.W17Stores`, so an object is laid out, named and read
 * back exactly as in Go. Every call names an ALIAS, never a store or a path:
 *
 *     const invoices = clients.objectAlias("invoices");
 *     const handle = await invoices.putField(ctx, "app.billing.Invoice.pdf", body); // a field's file
 *     const other = await invoices.put(ctx, "2026/12/report.pdf", body);           // a name under the alias
 *     const data = await invoices.read(ctx, handle);                                // whole object
 *     for await (const chunk of invoices.open(ctx, handle)) { … }                   // streamed
 *     const info = await invoices.stat(ctx, handle);                                // { size, modTime }
 *     await invoices.delete(ctx, handle);                                           // writable only
 *
 *     const rates = clients.kvAlias("rates");
 *     const v = await rates.get(ctx, "EUR");                    // undefined when absent
 *     await rates.set(ctx, "EUR", value, { ttl: 60 });          // seconds; or { noExpiry: true }, or the alias default
 *     await rates.delete(ctx, "EUR");
 *
 * An object handle is the object's key under the store root — byte for byte
 * what a Go tier's handle is; store it as it is and pass it back as it is.
 * Neither an object nor a key is part of a storage transaction (as in Go).
 *
 * `isNotFound(err)` is the companion's NOT_FOUND (an object no longer there).
 */

import { create, type DescMessage, type Message } from "@bufbuild/protobuf";
import type { CompanionConn } from "./client.js";
import type { Context } from "./context.js";
import { type AnyMessage, type MethodInfo, type Pool, getDefaultPool } from "./descriptors.js";
import { Code, StatusError, errorInfo } from "./errors.js";
import { type Body, type FileInfo, chunks } from "./files.js";
import { STORES_SERVICE, type StoreAlias, type StorePlacement, segmentFault } from "./manifest.js";

export type { Body, FileInfo };

export const SERVICE = STORES_SERVICE;
/** The ErrorInfo domain of the companion's store errors. */
export const DOMAIN = "w17.stores";
/** The size of the chunks `put` sends. */
export const CHUNK_SIZE = 64 << 10;

/**
 * True for the companion's "no stored object has this handle" (`NOT_FOUND`
 * in the `w17.stores` domain).
 */
export function isNotFound(err: unknown): boolean {
  const info = errorInfo(err);
  return info !== undefined && info.domain === DOMAIN && info.reason === "NOT_FOUND";
}

/**
 * A store call the SDK refused before anything was sent: an unknown or
 * ambiguous field, a field placed on another alias, a write to an alias this
 * tier only reads, an object name or handle with a backslash or a control
 * character, a TTL together with `noExpiry`, an unknown `set` option. A
 * `FAILED_PRECONDITION`
 * status, as {@link FileRefusedError}.
 */
export class StoreRefusedError extends StatusError {
  override name = "StoreRefusedError";
  constructor(message: string) {
    super(Code.FAILED_PRECONDITION, message);
  }
}

/** The placement of `field`: its full proto name, or `Message.field` when that names exactly one placement. */
export function resolveField(field: string, placements: readonly StorePlacement[]): StorePlacement {
  const name = field.replace(/^\./, "");
  const exact = placements.find((p) => p.field === name);
  if (exact !== undefined) return exact;
  const matches = name.includes(".") ? placements.filter((p) => p.field.endsWith("." + name)) : [];
  if (matches.length === 1) return matches[0]!;
  if (matches.length === 0) {
    const known = placements.map((p) => p.field).sort().join(", ") || "none";
    throw new StoreRefusedError(`stores: ${JSON.stringify(field)} is not a field this tier writes objects for (have: ${known})`);
  }
  throw new StoreRefusedError(`stores: ${JSON.stringify(field)} is ambiguous (${matches.map((p) => p.field).sort().join(", ")})`);
}

/**
 * Refuse an object name or handle the companion would refuse: a backslash, a
 * byte below 0x20 or DEL (0x7F) in any segment. Checked before anything is sent.
 */
function checkKey(op: string, alias: string, what: "name" | "handle", value: string): void {
  if (segmentFault(value) !== undefined) {
    throw new StoreRefusedError(`stores: ${op} on ${alias}: ${what} ${JSON.stringify(value)} has a backslash or a control character`);
  }
}

function methods(pool: Pool): Map<string, MethodInfo> {
  return new Map(pool.methods(SERVICE).map((m) => [m.name, m]));
}

abstract class AliasBase {
  protected readonly conn: CompanionConn;
  protected readonly spec: StoreAlias;

  constructor(conn: CompanionConn, spec: StoreAlias) {
    this.conn = conn;
    this.spec = spec;
  }

  /** The alias key every call carries ("invoices"). */
  get key(): string {
    return this.spec.key;
  }

  /** The same as {@link key}. */
  get alias(): string {
    return this.spec.key;
  }

  /** True when this tier writes the alias; one it only reads refuses every write before sending it. */
  get writable(): boolean {
    return this.spec.writable;
  }

  protected requireWritable(what: string): void {
    if (!this.writable) throw new StoreRefusedError(`stores: ${what} on ${this.key}: this tier only reads this alias`);
  }
}

/** One object alias, as the companion serves it. */
export class ObjectAlias extends AliasBase {
  readonly #placements: readonly StorePlacement[];
  readonly #put: MethodInfo;
  readonly #open: MethodInfo;
  readonly #stat: MethodInfo;
  readonly #delete: MethodInfo;

  /** `placements` are every placement of the manifest's `companion.stores`. */
  constructor(conn: CompanionConn, spec: StoreAlias, placements: readonly StorePlacement[], pool: Pool = getDefaultPool()) {
    super(conn, spec);
    this.#placements = placements;
    const ms = methods(pool);
    this.#put = ms.get("Put")!;
    this.#open = ms.get("Open")!;
    this.#stat = ms.get("Stat")!;
    this.#delete = ms.get("Delete")!;
  }

  /**
   * Store `body` as a new object of `field` (full proto name, or
   * `Message.field` when unambiguous), laid out by the field's placement, and
   * return its handle. The field must be placed on this alias.
   */
  async putField(ctx: Context, field: string, body: Body): Promise<string> {
    const p = resolveField(field, this.#placements);
    if (p.alias !== this.key) throw new StoreRefusedError(`stores: ${p.field} is stored on alias ${p.alias}, not on ${this.key}`);
    this.requireWritable(`put ${p.field}`);
    return this.#send(ctx, { case: "field", value: p.field }, body);
  }

  /**
   * Store `body` at `name`, a name relative to the alias's path
   * ("2026/12/report.pdf"), replacing an object already there, and return
   * its handle.
   */
  async put(ctx: Context, name: string, body: Body): Promise<string> {
    this.requireWritable(`put ${JSON.stringify(name)}`);
    checkKey("put", this.key, "name", name);
    return this.#send(ctx, { case: "name", value: name }, body);
  }

  /**
   * The body is sent in 64 KiB chunks. Nothing is stored unless the body is
   * read to its end: a body that throws (its error is rethrown as it is), a
   * cancelled `ctx` or one past its deadline leaves no object behind.
   */
  async #send(ctx: Context, target: { case: "field" | "name"; value: string }, body: Body): Promise<string> {
    const input = this.#put.input;
    const alias = this.key;
    async function* requests(): AsyncGenerator<Message> {
      yield create(input, { part: { case: "header", value: { alias, target } } });
      let size = 0n;
      for await (const chunk of chunks(body, "stores")) {
        size += BigInt(chunk.length);
        yield create(input, { part: { case: "chunk", value: chunk } });
      }
      // Only the end marker commits (the W17Files protocol): a body that
      // failed, or a call cancelled or out of time, never sends it.
      yield create(input, { part: { case: "end", value: { size } } });
    }
    const reply = await this.conn.clientStream(ctx, this.#put, requests());
    return String(reply.handle);
  }

  /** The stored object's bytes, as chunks of at most 64 KiB. */
  async *open(ctx: Context, handle: string): AsyncGenerator<Uint8Array> {
    checkKey("open", this.key, "handle", handle);
    for await (const msg of this.conn.serverStream(ctx, this.#open, this.#req(this.#open.input, handle))) {
      const c = msg.chunk as Uint8Array;
      if (c.length) yield c;
    }
  }

  /** The whole stored object, in memory. */
  async read(ctx: Context, handle: string): Promise<Uint8Array> {
    checkKey("read", this.key, "handle", handle);
    const parts: Uint8Array[] = [];
    for await (const c of this.open(ctx, handle)) parts.push(c);
    return Buffer.concat(parts);
  }

  async stat(ctx: Context, handle: string): Promise<FileInfo> {
    checkKey("stat", this.key, "handle", handle);
    const { reply } = await this.conn.unary(ctx, this.#stat, this.#req(this.#stat.input, handle));
    const ts = reply.modTime as AnyMessage | undefined;
    const ms = ts === undefined ? 0 : Number(ts.seconds as bigint) * 1000 + Math.floor((ts.nanos as number) / 1e6);
    return { size: BigInt(reply.size as bigint), modTime: new Date(ms) };
  }

  /** Remove a stored object; a missing one is not an error. */
  async delete(ctx: Context, handle: string): Promise<void> {
    this.requireWritable("delete");
    checkKey("delete", this.key, "handle", handle);
    await this.conn.unary(ctx, this.#delete, this.#req(this.#delete.input, handle));
  }

  #req(input: DescMessage, handle: string): Message {
    return create(input, { alias: this.key, handle });
  }
}

/**
 * How {@link KvAlias.set} expires the key; neither: the alias's default TTL
 * (TTL_REQUIRED when it has none). No other key is accepted.
 */
export interface SetOptions {
  /** The key's expiry in SECONDS: a positive finite number, fractions allowed (1.5 = 1500 ms). */
  readonly ttl?: number;
  /** The key never expires. Exclusive with `ttl`. */
  readonly noExpiry?: boolean;
}

const SET_OPTIONS: ReadonlySet<string> = new Set(["ttl", "noExpiry"]);

/**
 * `ttl` seconds as a protobuf Duration, exactly: an integer is sent as it is,
 * a fraction is rounded to the nanosecond (carrying into the seconds), so
 * nanos never exceeds 999_999_999. Undefined when it rounds to zero.
 */
function durationOf(ttl: number): { seconds: bigint; nanos: number } | undefined {
  let seconds = Math.floor(ttl);
  // ttl - floor(ttl) is exact in binary floating point.
  let nanos = Math.round((ttl - seconds) * 1e9);
  if (nanos >= 1e9) {
    seconds += 1;
    nanos = 0;
  }
  if (seconds === 0 && nanos === 0) return undefined;
  return { seconds: BigInt(seconds), nanos };
}

/** One KV alias, as the companion serves it. Keys are the caller's own: the companion stores `<alias path>:<key>`. */
export class KvAlias extends AliasBase {
  readonly #get: MethodInfo;
  readonly #set: MethodInfo;
  readonly #delete: MethodInfo;

  constructor(conn: CompanionConn, spec: StoreAlias, pool: Pool = getDefaultPool()) {
    super(conn, spec);
    const ms = methods(pool);
    this.#get = ms.get("KvGet")!;
    this.#set = ms.get("KvSet")!;
    this.#delete = ms.get("KvDelete")!;
  }

  /**
   * The expiry a {@link set} with neither `ttl` nor `noExpiry` gets, in
   * SECONDS as `set` takes it (fractions kept: 1500 ms is 1.5); undefined when
   * the alias has none (such a set needs one of them).
   */
  get defaultTtl(): number | undefined {
    const ms = this.spec.defaultTtlMs;
    return ms === 0n ? undefined : Number(ms) / 1000;
  }

  /** The key's value, or undefined when it is not there (or expired). */
  async get(ctx: Context, key: string): Promise<Uint8Array | undefined> {
    const { reply } = await this.conn.unary(ctx, this.#get, create(this.#get.input, { alias: this.key, key }));
    return reply.found ? (reply.value as Uint8Array) : undefined;
  }

  /**
   * Write the key. `ttl` (in seconds) sets its expiry, `noExpiry` keeps it
   * forever; neither leaves it to the alias's default TTL, and the companion
   * answers TTL_REQUIRED when the alias has none. Any other option (the old
   * `ttlMs` among them) is refused before anything is sent. On an alias this
   * tier only reads, the write is refused before its arguments are looked at;
   * a value, `ttl` or `noExpiry` of the wrong type is a TypeError.
   */
  async set(ctx: Context, key: string, value: Uint8Array, opts: SetOptions = {}): Promise<void> {
    this.requireWritable("set");
    if (!(value instanceof Uint8Array)) throw new TypeError(`stores: a value is a Uint8Array, not ${typeof value}`);
    if (typeof opts !== "object" || opts === null) throw new TypeError(`stores: set options are an object, not ${String(opts)}`);
    for (const k of Object.keys(opts)) {
      if (SET_OPTIONS.has(k)) continue;
      if (k === "ttlMs") throw new StoreRefusedError(`stores: set on ${this.key}: ttlMs is now ttl, in seconds`);
      throw new StoreRefusedError(`stores: set on ${this.key}: unknown option ${JSON.stringify(k)} (want ttl or noExpiry)`);
    }
    const { ttl: seconds, noExpiry = false } = opts;
    if (typeof noExpiry !== "boolean") {
      throw new TypeError(`stores: noExpiry is a boolean, not ${noExpiry === null ? "null" : typeof noExpiry}`);
    }
    let ttl: { seconds: bigint; nanos: number } | undefined;
    if (seconds !== undefined) {
      if (typeof seconds !== "number") {
        throw new TypeError(`stores: a ttl is a number of seconds, not ${seconds === null ? "null" : typeof seconds}`);
      }
      ttl = Number.isFinite(seconds) && seconds > 0 ? durationOf(seconds) : undefined;
      if (ttl === undefined) {
        throw new StoreRefusedError(`stores: set on ${this.key}: ttl must be a positive number of seconds, not ${String(seconds)}`);
      }
      if (noExpiry) throw new StoreRefusedError(`stores: set on ${this.key}: a ttl and noExpiry exclude each other`);
    }
    await this.conn.unary(ctx, this.#set, create(this.#set.input, { alias: this.key, key, value, noExpiry, ...(ttl && { ttl }) }));
  }

  /** Remove the key; a missing one is not an error. */
  async delete(ctx: Context, key: string): Promise<void> {
    this.requireWritable("delete");
    await this.conn.unary(ctx, this.#delete, create(this.#delete.input, { alias: this.key, key }));
  }
}
