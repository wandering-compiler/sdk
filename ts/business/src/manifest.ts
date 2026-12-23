/**
 * The business tier's manifest (`w17-business.json`).
 *
 * Codegen writes it beside `descriptors.binpb` in
 * `w17/services/<domain>-business/`; the SDK reads it at boot. The platform's
 * spec `bundles/business-manifest` is the contract; this module is its reader:
 *
 * - `format` is the schema MAJOR, checked first: this SDK reads 1 and 2, and
 *   a higher one (a newer schema) is refused naming the ones it reads. Format
 *   2 is format 1 plus the `companion` section (egress clients and file
 *   storage served by the business companion); a format-1 manifest carrying
 *   one is refused. From codegen 0.3 on the format stays 2;
 * - `requires` lists the features the manifest needs (`"companion"` when it
 *   has a companion section, `"stores"` when that has a `stores` section —
 *   either both or neither); a feature this SDK does not have is refused, so
 *   a newer manifest never boots half-understood;
 * - `env_legacy` lists the env variables the 0.3 contract renamed, each with
 *   its 0.2 names: {@link applyEnvLegacy} fills the new name from an old one
 *   at boot (saying once to rename it), before anything reads the environment;
 * - `redaction` (optional, any format) carries the compiler's redaction
 *   plans: `{"plans": {"<message full name>": [<field numbers left out>]}}`,
 *   one per message type; the system events encode a request or response
 *   through them (`redact.ts`) and write nothing for a type without one.
 *   Absent, no type has a plan;
 * - a field is never repurposed, so unknown keys are ignored (kept in `extra`);
 * - `null` (or an empty list) means "this domain has none".
 *
 * Every value is what the Go business bundle of the same domain uses: the same
 * variables, the same methods, the same storage services, the same events.
 */

import { readFileSync } from "node:fs";
import { dirname, isAbsolute, join, normalize, basename } from "node:path";

import { logger } from "./observability.js";
import { parsePlans } from "./redact.js";

export const SUPPORTED_FORMATS: readonly number[] = [1, 2];
/** The highest format this SDK reads. */
export const SUPPORTED_FORMAT = 2;
export const LANGUAGE = "typescript";
/** The features a manifest's `requires` may name: the ones this SDK has. */
export const KNOWN_FEATURES: ReadonlySet<string> = new Set(["companion", "stores"]);

export class ManifestError extends Error {
  override name = "ManifestError";
}

/**
 * Where the author's code is: `path` is the project-relative directory of the
 * author's package; the SDK imports `<path>/<module>` (`w17.ts`) and calls
 * `function` (`registerBusiness`).
 */
export interface Register {
  readonly path: string;
  readonly package: string;
  readonly module: string;
  readonly function: string;
}

export interface MethodSpec {
  readonly name: string;
  readonly path: string;
  readonly input: string;
  readonly output: string;
  readonly clientStreaming: boolean;
  readonly serverStreaming: boolean;
}

export interface ServiceSpec {
  readonly name: string;
  readonly methods: readonly MethodSpec[];
}

export type ConfigType = "string" | "bool" | "int";

export interface ConfigKey {
  readonly name: string;
  readonly env: string;
  readonly type: string;
  /** Normalised to the text a variable would hold. */
  readonly default: string;
  readonly required: boolean;
  readonly secret: boolean;
  readonly description: string;
}

export interface StorageTier {
  readonly addressEnv: string;
  readonly defaultAddress: string;
  readonly services: readonly string[];
  /** The coordinator's full service name, "" when the storage bundle registers none. */
  readonly distributedTransactions: string;
}

/** One event field and where its value comes from. */
export interface PayloadBinding {
  readonly field: string;
  /** request | response | literal */
  readonly source: string;
  readonly path: readonly string[];
  /** For literal. */
  readonly value: string;
}

/** A method's `(w17.event_emit)`. */
export interface Emit {
  /** The gRPC path, "/pkg.Svc/Method". */
  readonly method: string;
  /** The event message's full name. */
  readonly event: string;
  /** The envelope message's full name (events.envelope). */
  readonly envelope: string;
  /** The envelope's payload case for this event (proto field name). */
  readonly envelopeField: string;
  readonly channel: string;
  readonly topic: string;
  readonly fields: readonly PayloadBinding[];
  /** When the event is delivered; undefined: at once. */
  readonly delivery?: Delivery;
}

/**
 * An emit's `delay` / `deliver_at` (EmitConfig): when its event is due.
 *
 * - kind "delay" with no source: `delayMs` after the RPC returned;
 * - kind "delay" with a source: the `google.protobuf.Duration` at `path` of
 *   the request or response after the RPC returned (unset: at once);
 * - kind "at": the `google.protobuf.Timestamp` at `path`, plus `offsetMs`
 *   (unset: at once).
 */
export interface Delivery {
  readonly kind: "delay" | "at";
  readonly delayMs: number;
  /** "request" | "response"; "" for a literal delay. */
  readonly source: string;
  readonly path: readonly string[];
  readonly offsetMs: number;
}

/**
 * A method's `(w17.touches_entities)`: one `w17.InvalidateEvent` per entity,
 * published after the method's emits.
 */
export interface Invalidate {
  readonly method: string;
  readonly channel: string;
  readonly topic: string;
  readonly group: string;
  readonly entities: readonly string[];
}

export interface Events {
  /** "" when the project runs no NATS. */
  readonly natsDsnEnv: string;
  /** "" when no channel is on Redis Streams. */
  readonly redisDsnEnv: string;
  readonly redisChannels: readonly string[];
  readonly durablePrefixEnv: string;
  readonly durablePrefixDefault: string;
  readonly envelope: string;
  readonly emits: readonly Emit[];
  readonly invalidates: readonly Invalidate[];
}

export interface PluginHook {
  readonly plugin: string;
  readonly registeredAs: string;
  readonly slot: string;
  /** gRPC paths. */
  readonly methods: readonly string[];
}

/** One egress client the companion serves (`proto/clients/<client>/`). */
export interface EgressClient {
  /** "quotes" */
  readonly client: string;
  /** "clients.quotes.QuotesApi", in the descriptor set. */
  readonly service: string;
  /** "W17_CLIENT_QUOTES_DSN" (read by the companion, not here). */
  readonly dsnEnv: string;
}

/** One upload connection an `UPLOADED_*` field of the domain names. */
export interface FileConnection {
  readonly name: string;
  /** Read by the companion, not here. */
  readonly rootEnv: string;
  readonly defaultRoot: string;
  /** The business tier writes it (`upload.writer: BUSINESS`). */
  readonly writable: boolean;
}

/** One `writer: BUSINESS` table field: where its files go. */
export interface FilePlacement {
  /** Full proto name, "app.example.NoteExport.file". */
  readonly field: string;
  /** "NoteExportFile", the Go identifier stem. */
  readonly name: string;
  readonly connection: string;
  readonly bucketPath: string;
  readonly expectedObjects: bigint;
  readonly maxPerBucket: number;
  /** 0n = no cap. */
  readonly maxSizeBytes: bigint;
}

export interface FileStorage {
  readonly service: string;
  readonly connections: readonly FileConnection[];
  readonly placements: readonly FilePlacement[];
}

/** One store the business tier's aliases are on (`companion.stores.stores[]`). */
export interface StoreEntry {
  readonly name: string;
  /** "OBJECT" or "KV". */
  readonly kind: string;
  /** "" or "NONE" (the default), or "ALLOWED" on a KV store. */
  readonly eviction: string;
  /** The 0.2 variables the companion reads when `W17_STORE_<NAME>_DSN` is unset. */
  readonly legacyEnv: readonly string[];
  /** The companion keeps the store's files encrypted (upload `crypted`). */
  readonly crypted: boolean;
}

/** One store alias the business tier may open (`companion.stores.aliases[]`). */
export interface StoreAlias {
  /** "invoices": the name every call carries. */
  readonly key: string;
  readonly store: string;
  /** Where on the store the alias lives (read by the companion, not here). */
  readonly path: string;
  /** "OBJECT" or "KV": the store's kind. */
  readonly kind: string;
  /** The business tier writes it; one it only reads refuses every write. */
  readonly writable: boolean;
  /** A KV alias's default TTL in milliseconds; 0n = none. */
  readonly defaultTtlMs: bigint;
}

/** One business-written table field on an object alias (`companion.stores.placements[]`). */
export interface StorePlacement {
  /** Full proto name, "app.billing.Invoice.pdf". */
  readonly field: string;
  readonly alias: string;
  readonly bucketPath: string;
  readonly expectedObjects: bigint;
  readonly maxPerBucket: number;
  /** 0n = no cap. */
  readonly maxSizeBytes: bigint;
}

/** The `companion.stores` section: the business tier's store aliases. */
export interface StoreSection {
  readonly service: string;
  /** Every store name of the project (read by the companion, not here). */
  readonly projectStores: readonly string[];
  readonly stores: readonly StoreEntry[];
  readonly aliases: readonly StoreAlias[];
  readonly placements: readonly StorePlacement[];
}

/**
 * The business companion: the Go process that serves this tier the project's
 * egress clients, the domain's file stores and its store aliases over gRPC.
 */
export interface Companion {
  readonly addressEnv: string;
  readonly defaultAddress: string;
  readonly egress: readonly EgressClient[];
  readonly files: FileStorage | null;
  /** `companion.stores`; null when the manifest has none. */
  readonly stores: StoreSection | null;
}

/**
 * One env variable the 0.3 contract renamed: `env` is the name read, `legacy`
 * the names 0.2 read it under, in the order 0.2 preferred them.
 */
export interface EnvLegacy {
  readonly env: string;
  readonly legacy: readonly string[];
}

/**
 * The optional `system_events` section: how this tier's system events are
 * named. Absent or null: the service name is the bundle.
 */
export interface SystemEventsSpec {
  /** The service name batches carry and the topic names (`sysevents.<service>`); "" → the bundle. */
  readonly service: string;
}

export interface Manifest {
  readonly format: number;
  readonly domain: string;
  readonly bundle: string;
  readonly language: string;
  readonly sdkVersion: string;
  readonly envPrefix: string;
  readonly listenEnv: string;
  readonly defaultListenAddr: string;
  readonly reflectionEnv: string;
  /** Milliseconds (the manifest says seconds). */
  readonly shutdownTimeoutMs: number;
  /** Relative to the manifest. */
  readonly descriptorSet: string;
  readonly register: Register;
  readonly services: readonly ServiceSpec[];
  readonly config: readonly ConfigKey[];
  readonly storage: StorageTier | null;
  readonly events: Events | null;
  readonly pluginHooks: readonly PluginHook[];
  readonly companion: Companion | null;
  /** `system_events`; undefined or null when the manifest has none (the service is the bundle). */
  readonly systemEvents?: SystemEventsSpec | null;
  /** The features the manifest needs (`requires`). */
  readonly requires: readonly string[];
  /** The renamed env variables with their 0.2 names (`env_legacy`). */
  readonly envLegacy: readonly EnvLegacy[];
  /**
   * The `redaction` section's plans: message full name → the field numbers
   * left out of a system event's body (`redact.ts`). Undefined or empty: no
   * type has a plan.
   */
  readonly redactionPlans?: ReadonlyMap<string, ReadonlySet<number>>;
  readonly baseDir: string;
  readonly extra: Readonly<Record<string, unknown>>;
}

/**
 * Whether codegen 0.3 or newer wrote the manifest (its 0.3 contract).
 *
 * Codegen 0.3 always writes `format` 2 (the schema major), names a companion
 * in `requires` and lists its renamed variables in `env_legacy`; 0.2 wrote
 * format 1 without a companion and format 2 only with one, never `requires`
 * or `env_legacy`. So: either 0.3 key set, or format 2 without a companion.
 * A 0.3 tier has no OpenTelemetry: its telemetry is the system events.
 */
export function contract03(m: Pick<Manifest, "format" | "companion" | "requires" | "envLegacy">): boolean {
  return m.requires.length > 0 || m.envLegacy.length > 0 || (m.format >= 2 && m.companion === null);
}

/** A path of the manifest, resolved against its directory. */
export function manifestPath(m: Manifest, rel: string): string {
  return isAbsolute(rel) ? rel : normalize(join(m.baseDir, rel));
}

export function emitsOf(m: Manifest): readonly Emit[] {
  return m.events?.emits ?? [];
}

export function invalidatesOf(m: Manifest): readonly Invalidate[] {
  return m.events?.invalidates ?? [];
}

const TOP = new Set([
  "format", "domain", "bundle", "language", "sdk_version", "env_prefix", "listen", "reflection_env",
  "shutdown_timeout_seconds", "descriptor_set", "register", "services", "config", "storage", "events",
  "plugin_hooks", "companion", "requires", "env_legacy", "system_events", "redaction",
]);

type Obj = Record<string, unknown>;

function isObj(v: unknown): v is Obj {
  return typeof v === "object" && v !== null && !Array.isArray(v) && !(v instanceof Number);
}

/** JSON.stringify, writing a bigint (an integer {@link parseJSON} kept exact) as the number it was. */
function json(v: unknown): string {
  const j = JSON as unknown as { rawJSON(s: string): unknown };
  return JSON.stringify(v, (_k, x: unknown) => (typeof x === "bigint" ? j.rawJSON(x.toString()) : x));
}

/** A JSON scalar as text; anything else as its JSON. */
function text(v: unknown): string {
  return typeof v === "string" ? v : typeof v === "number" || typeof v === "boolean" || typeof v === "bigint" ? String(v) : json(v);
}

/**
 * JSON.parse keeping an integer beyond 2^53 exact, as a bigint: a number
 * would round `9007199254740993` to `...992`, and Python's json (and Go's
 * config loader) read it exactly.
 *
 * An integral value written with a fraction or an exponent (`1.0`, `1e2`) is
 * returned as a Number object: Go's encoding/json and Python's json read it
 * as a float, not an integer, and JSON.parse alone would make it
 * indistinguishable from `1` or `100`. It is a number to arithmetic and to
 * text, but no integer field takes it.
 */
export function parseJSON(src: string): unknown {
  const reviver = (_k: string, v: unknown, c?: { source?: string }) => {
    if (typeof v !== "number" || c?.source === undefined) return v;
    if (/^-?\d+$/.test(c.source)) return Number.isSafeInteger(v) ? v : BigInt(c.source);
    return Number.isInteger(v) ? Object(v) : v;
  };
  return JSON.parse(src, reviver);
}

function req(d: Obj, key: string, where: string): string {
  const v = d[key];
  if (v === undefined || v === null || v === "") throw new ManifestError(`manifest: ${where}${key} is required`);
  return text(v);
}

function obj(d: Obj, key: string, where: string): Obj | null {
  const v = d[key];
  if (v === undefined || v === null) return null;
  if (!isObj(v)) throw new ManifestError(`manifest: ${where}${key} must be an object or null`);
  return v;
}

function strs(v: unknown): string[] {
  return Array.isArray(v) ? v.map(text) : [];
}

function str(v: unknown, dflt = ""): string {
  return v === undefined || v === null ? dflt : text(v);
}

/**
 * The manifest types a default as its key's type (25, true); config reads it
 * as the text an env variable would hold, through the same parser.
 */
function defaultText(v: unknown): string {
  if (typeof v === "boolean") return v ? "true" : "false";
  if (v === undefined || v === null) return "";
  return text(v);
}

/** A JSON bool; absent (or null) is false. "false" is not a bool. */
function bool(d: Obj, key: string, where: string): boolean {
  const v = d[key];
  if (v === undefined || v === null) return false;
  if (typeof v !== "boolean") throw new ManifestError(`manifest: ${where}${key} must be true or false, not ${show(v)}`);
  return v;
}

/**
 * A JSON number; absent (or null) is 0 (the caller's default). true and "10"
 * are not; a Number object is how parseJSON keeps `10.0`.
 */
function num(d: Obj, key: string, where: string): number {
  const v = d[key];
  if (v === undefined || v === null) return 0;
  if (typeof v === "number") return v;
  if (v instanceof Number) return v.valueOf();
  if (typeof v === "bigint") return Number(v);
  throw new ManifestError(`manifest: ${where}${key} must be a number, not ${show(v)}`);
}

/** Refuses a value listed twice. */
function unique(values: readonly string[], what: string): void {
  const seen = new Set<string>();
  for (const v of values) {
    if (seen.has(v)) throw new ManifestError(`manifest: ${what} ${v} is listed twice`);
    seen.add(v);
  }
}

// --- the companion section ---------------------------------------------------
//
// The Go companion (bizcompanion.Load) decodes this section into typed structs
// and refuses what does not fit them; these readers refuse the same, so the
// companion and the tier agree on which manifests boot: a string field takes a
// string, an integer one an integer in its Go type's range (uint32, uint64), a
// bool true or false, a list a list, an object an object; null is the field's
// zero value (a null list element an empty object). A key is matched exactly,
// and one Go's encoding/json would match case-insensitively is refused (the Go
// companion refuses it too); any other unknown key is ignored.

/** The only file service a manifest may name (bizcompanion.FilesService). */
export const FILES_SERVICE = "w17.common.files.W17Files";
/** The only store service a manifest may name (bizcompanion.StoresService). */
export const STORES_SERVICE = "w17.common.stores.W17Stores";

const U32 = 4294967295n;
const U64 = 18446744073709551615n;

const COMPANION_KEYS: ReadonlySet<string> = new Set(["address_env", "default_address", "egress", "files", "stores"]);
const EGRESS_KEYS: ReadonlySet<string> = new Set(["client", "service", "dsn_env"]);
const FILES_KEYS: ReadonlySet<string> = new Set(["service", "connections", "placements"]);
const CONNECTION_KEYS: ReadonlySet<string> = new Set(["name", "root_env", "default_root", "writable"]);
const PLACEMENT_KEYS: ReadonlySet<string> = new Set([
  "field", "name", "connection", "bucket_path", "expected_objects", "max_per_bucket", "max_size_bytes",
]);
const STORES_KEYS: ReadonlySet<string> = new Set(["service", "project_stores", "stores", "aliases", "placements"]);
const STORE_KEYS: ReadonlySet<string> = new Set(["name", "kind", "eviction", "legacy_env", "crypted"]);
const ALIAS_KEYS: ReadonlySet<string> = new Set(["key", "store", "path", "kind", "writable", "default_ttl_ms"]);
const STORE_PLACEMENT_KEYS: ReadonlySet<string> = new Set([
  "field", "alias", "bucket_path", "expected_objects", "max_per_bucket", "max_size_bytes",
]);

/** A value for a message: -0 and a {@link parseJSON} float kept apart from the integer they equal. */
function show(v: unknown): string {
  if (Object.is(v, -0)) return "-0";
  if (v instanceof Number) return `${v.valueOf()} written with a fraction or an exponent`;
  return json(v);
}

/**
 * Unicode simple case folding onto the ASCII lowercase field names: A-Z, and
 * U+017F (long s) and U+212A (Kelvin), the two non-ASCII runes that fold to an
 * ASCII letter.
 */
function fold(k: string): string {
  return k.replace(/[A-ZſK]/g, (ch) => (ch === "ſ" ? "s" : ch === "K" ? "k" : ch.toLowerCase()));
}

function exactKeys(d: Obj, names: ReadonlySet<string>, where: string): void {
  for (const k of Object.keys(d)) {
    if (names.has(k)) continue;
    const f = fold(k);
    if (names.has(f)) {
      throw new ManifestError(`manifest: ${where}: key ${JSON.stringify(k)} is not ${JSON.stringify(f)} — keys are matched exactly`);
    }
  }
}

/** A JSON string; absent (or null) is "". */
function cstr(d: Obj, key: string, where: string): string {
  const v = d[key];
  if (v === undefined || v === null) return "";
  if (typeof v !== "string") throw new ManifestError(`manifest: ${where}${key} must be a string, not ${show(v)}`);
  return v;
}

function creq(d: Obj, key: string, where: string): string {
  const v = cstr(d, key, where);
  if (v === "") throw new ManifestError(`manifest: ${where}${key} is required`);
  return v;
}

/**
 * A JSON integer from 0 to max (a number, or a bigint parseJSON kept exact);
 * absent (or null) is 0. 1.0, "1" and -0 are not.
 */
function uint(d: Obj, key: string, where: string, max: bigint): bigint {
  const v = d[key];
  if (v === undefined || v === null) return 0n;
  let n: bigint | undefined;
  if (typeof v === "bigint") n = v;
  else if (typeof v === "number" && Number.isInteger(v) && !Object.is(v, -0)) n = BigInt(v);
  if (n === undefined || n < 0n || n > max) {
    throw new ManifestError(`manifest: ${where}${key} must be an integer from 0 to ${max}, not ${show(v)}`);
  }
  return n;
}

/** A JSON list of strings; absent (or null) is empty, a null element is "". */
function cstrs(d: Obj, key: string, where: string): string[] {
  const v = d[key];
  if (v === undefined || v === null) return [];
  if (!Array.isArray(v)) throw new ManifestError(`manifest: ${where}${key} must be a list or null, not ${show(v)}`);
  return v.map((x: unknown) => {
    if (x === null) return "";
    if (typeof x !== "string") throw new ManifestError(`manifest: ${where}${key}[] must be a string, not ${show(x)}`);
    return x;
  });
}

/** A JSON list of objects; absent (or null) is empty, a null element is {}. */
function objects(d: Obj, key: string, where: string): Obj[] {
  const v = d[key];
  if (v === undefined || v === null) return [];
  if (!Array.isArray(v)) throw new ManifestError(`manifest: ${where}${key} must be a list or null, not ${show(v)}`);
  return v.map((x: unknown) => {
    if (x === null) return {};
    if (!isObj(x)) throw new ManifestError(`manifest: ${where}${key}[] must be an object, not ${show(x)}`);
    return x;
  });
}

// Then what bizcompanion.Companion.check refuses: the required fields, a name
// listed twice, a placement on an unknown connection, a file service other
// than FILES_SERVICE.
function companionOf(d: Obj): Companion | null {
  const c = obj(d, "companion", "");
  if (c === null) return null;
  exactKeys(c, COMPANION_KEYS, "companion");
  const addressEnv = creq(c, "address_env", "companion.");
  const defaultAddress = cstr(c, "default_address", "companion.");
  const egress: EgressClient[] = objects(c, "egress", "companion.").map((e) => {
    exactKeys(e, EGRESS_KEYS, "companion.egress[]");
    return {
      client: creq(e, "client", "companion.egress[]."),
      service: creq(e, "service", "companion.egress[]."),
      dsnEnv: creq(e, "dsn_env", "companion.egress[]."),
    };
  });
  unique(egress.map((e) => e.client), "companion.egress: client");
  unique(egress.map((e) => e.service), "companion.egress: service");
  const f = obj(c, "files", "companion.");
  let files: FileStorage | null = null;
  if (f !== null) {
    exactKeys(f, FILES_KEYS, "companion.files");
    const service = cstr(f, "service", "companion.files.");
    if (service !== FILES_SERVICE) {
      throw new ManifestError(
        `manifest: companion.files.service is ${JSON.stringify(service)}; the companion serves ${FILES_SERVICE}`,
      );
    }
    const connections: FileConnection[] = objects(f, "connections", "companion.files.").map((x) => {
      const w = "companion.files.connections[].";
      exactKeys(x, CONNECTION_KEYS, "companion.files.connections[]");
      return {
        name: creq(x, "name", w),
        rootEnv: creq(x, "root_env", w),
        defaultRoot: cstr(x, "default_root", w),
        writable: bool(x, "writable", w),
      };
    });
    const names = connections.map((x) => x.name);
    unique(names, "companion.files.connections:");
    const placements: FilePlacement[] = objects(f, "placements", "companion.files.").map((x) => {
      const w = "companion.files.placements[].";
      exactKeys(x, PLACEMENT_KEYS, "companion.files.placements[]");
      return {
        field: creq(x, "field", w),
        name: cstr(x, "name", w),
        connection: creq(x, "connection", w),
        bucketPath: cstr(x, "bucket_path", w),
        expectedObjects: uint(x, "expected_objects", w, U64),
        maxPerBucket: Number(uint(x, "max_per_bucket", w, U32)),
        maxSizeBytes: uint(x, "max_size_bytes", w, U64),
      };
    });
    unique(placements.map((x) => x.field), "companion.files.placements:");
    for (const x of placements) {
      if (!names.includes(x.connection)) {
        throw new ManifestError(
          `manifest: companion.files.placements: ${x.field} is on connection ${JSON.stringify(x.connection)}, ` +
            "which is not in companion.files.connections",
        );
      }
    }
    files = { service, connections, placements };
  }
  return { addressEnv, defaultAddress, egress, files, stores: storesOf(c) };
}

/** A store name or alias key the platform keeps for itself: it starts with `w17`, in any case. */
function reservedStoreName(name: string): boolean {
  return /^w17/i.test(name);
}

/**
 * What the companion refuses in one segment of an object key (Go's
 * `storage.checkSegment` past the empty and dot cases): NUL, a backslash,
 * another byte below 0x20, or DEL (0x7F). Undefined when it has none.
 */
export function segmentFault(seg: string): string | undefined {
  for (const ch of seg) {
    const c = ch.codePointAt(0)!;
    if (c === 0) return "a NUL byte";
    if (ch === "\\") return "a backslash";
    if (c < 0x20 || c === 0x7f) return `the control byte 0x${c.toString(16).padStart(2, "0")}`;
  }
  return undefined;
}

// What Go's strings.TrimSpace trims (unicode.IsSpace). String.prototype.trim
// differs: it takes a BOM (U+FEFF) and leaves U+0085.
const GO_SPACE = "[\\t\\n\\v\\f\\r \\u0085\\u00a0\\u1680\\u2000-\\u200a\\u2028\\u2029\\u202f\\u205f\\u3000]*";
const GO_TRIM = new RegExp(`^${GO_SPACE}|${GO_SPACE}$`, "g");

/**
 * An object path normalised as Go's `storage.ObjectPath`: surrounding
 * whitespace, then a leading or trailing `/` ignored; at least one segment,
 * none empty, `.` or `..`, none with a {@link segmentFault}. Throws an Error
 * naming what is wrong.
 */
export function objectPath(p: string): string {
  p = p.replace(GO_TRIM, "").replace(/^\/+|\/+$/g, "");
  if (p === "") throw new Error("an object path needs at least one segment: nothing writes a store's root");
  for (const seg of p.split("/")) {
    const fault = seg === "" ? "an empty segment" : seg === "." || seg === ".." ? `a "${seg}" segment` : segmentFault(seg);
    if (fault !== undefined) throw new Error(`object path ${JSON.stringify(p)}: ${fault}`);
  }
  return p;
}

// `companion.stores`: what bizcompanion.StoreSection.check refuses — a store
// service other than STORES_SERVICE, the required fields, a store name or
// alias key starting with w17 (the platform's), a name listed twice, a kind other than OBJECT or KV, eviction on an object store, an
// alias whose kind is not its store's, a TTL on an object alias, a placement
// on an alias that is not an object alias this tier writes, or whose
// bucket_path is malformed or not under that alias's path.
function storesOf(c: Obj): StoreSection | null {
  const s = obj(c, "stores", "companion.");
  if (s === null) return null;
  const at = "companion.stores";
  exactKeys(s, STORES_KEYS, at);
  const service = cstr(s, "service", `${at}.`);
  if (service !== STORES_SERVICE) {
    throw new ManifestError(`manifest: ${at}.service is ${JSON.stringify(service)}; the companion serves ${STORES_SERVICE}`);
  }
  const projectStores = cstrs(s, "project_stores", `${at}.`);
  const stores: StoreEntry[] = objects(s, "stores", `${at}.`).map((x) => {
    const w = `${at}.stores[].`;
    exactKeys(x, STORE_KEYS, `${at}.stores[]`);
    const e = { name: cstr(x, "name", w), kind: cstr(x, "kind", w), eviction: cstr(x, "eviction", w), legacyEnv: cstrs(x, "legacy_env", w), crypted: bool(x, "crypted", w) };
    if (e.name === "") throw new ManifestError(`manifest: ${at}.stores[]: name is required`);
    if (reservedStoreName(e.name)) {
      throw new ManifestError(`manifest: ${at}.stores: ${e.name} is a reserved name: names starting with w17 are the platform's`);
    }
    return e;
  });
  const kinds = new Map<string, string>();
  for (const st of stores) {
    if (kinds.has(st.name)) throw new ManifestError(`manifest: ${at}.stores: ${st.name} is listed twice`);
    if (st.kind !== "OBJECT" && st.kind !== "KV") {
      throw new ManifestError(`manifest: ${at}.stores: ${st.name} has kind ${JSON.stringify(st.kind)}; want OBJECT or KV`);
    }
    if (st.eviction === "ALLOWED") {
      if (st.kind !== "KV") throw new ManifestError(`manifest: ${at}.stores: ${st.name}: eviction is a KV store's setting`);
    } else if (st.eviction !== "" && st.eviction !== "NONE") {
      throw new ManifestError(`manifest: ${at}.stores: ${st.name} has eviction ${JSON.stringify(st.eviction)}; want NONE or ALLOWED`);
    }
    if (st.legacyEnv.includes("")) {
      throw new ManifestError(`manifest: ${at}.stores: ${st.name}: legacy_env must be a list of variable names`);
    }
    kinds.set(st.name, st.kind);
  }
  const aliases: StoreAlias[] = objects(s, "aliases", `${at}.`).map((x) => {
    const w = `${at}.aliases[].`;
    exactKeys(x, ALIAS_KEYS, `${at}.aliases[]`);
    const a = {
      key: cstr(x, "key", w),
      store: cstr(x, "store", w),
      path: cstr(x, "path", w),
      kind: cstr(x, "kind", w),
      writable: bool(x, "writable", w),
      defaultTtlMs: uint(x, "default_ttl_ms", w, U64),
    };
    if (a.key === "" || a.store === "" || a.path === "") {
      throw new ManifestError(`manifest: ${at}.aliases[]: key, store and path are required`);
    }
    if (reservedStoreName(a.key)) {
      throw new ManifestError(`manifest: ${at}.aliases: ${a.key} is a reserved key: keys starting with w17 are the platform's`);
    }
    return a;
  });
  const byKey = new Map<string, StoreAlias>();
  for (const a of aliases) {
    if (byKey.has(a.key)) throw new ManifestError(`manifest: ${at}.aliases: ${a.key} is listed twice`);
    const kind = kinds.get(a.store);
    if (kind === undefined) {
      throw new ManifestError(`manifest: ${at}.aliases: ${a.key} is on store ${a.store}, which is not in ${at}.stores`);
    }
    if (a.kind !== kind) {
      throw new ManifestError(`manifest: ${at}.aliases: ${a.key} has kind ${JSON.stringify(a.kind)}; its store ${a.store} is ${kind}`);
    }
    if (a.defaultTtlMs !== 0n && kind !== "KV") {
      throw new ManifestError(`manifest: ${at}.aliases: ${a.key}: default_ttl_ms is a KV alias's setting`);
    }
    byKey.set(a.key, a);
  }
  const placements: StorePlacement[] = objects(s, "placements", `${at}.`).map((x) => {
    const w = `${at}.placements[].`;
    exactKeys(x, STORE_PLACEMENT_KEYS, `${at}.placements[]`);
    const p = {
      field: cstr(x, "field", w),
      alias: cstr(x, "alias", w),
      bucketPath: cstr(x, "bucket_path", w),
      expectedObjects: uint(x, "expected_objects", w, U64),
      maxPerBucket: Number(uint(x, "max_per_bucket", w, U32)),
      maxSizeBytes: uint(x, "max_size_bytes", w, U64),
    };
    if (p.field === "" || p.alias === "") throw new ManifestError(`manifest: ${at}.placements[]: field and alias are required`);
    return p;
  });
  const fields = new Set<string>();
  for (const p of placements) {
    if (fields.has(p.field)) throw new ManifestError(`manifest: ${at}.placements: ${p.field} is listed twice`);
    fields.add(p.field);
    const a = byKey.get(p.alias);
    if (a === undefined) {
      throw new ManifestError(`manifest: ${at}.placements: ${p.field} is on alias ${p.alias}, which is not in ${at}.aliases`);
    }
    if (a.kind !== "OBJECT" || !a.writable) {
      throw new ManifestError(
        `manifest: ${at}.placements: ${p.field} is on alias ${p.alias}, which is not an object alias this tier writes`,
      );
    }
    let bucket: string;
    try {
      bucket = objectPath(p.bucketPath);
    } catch (e) {
      throw new ManifestError(`manifest: ${at}.placements: ${p.field} has bucket_path ${JSON.stringify(p.bucketPath)}: ${(e as Error).message}`);
    }
    let aliasPath: string;
    try {
      aliasPath = objectPath(a.path);
    } catch (e) {
      throw new ManifestError(`manifest: ${at}.aliases: ${a.key}: ${(e as Error).message}`);
    }
    if (bucket !== aliasPath && !bucket.startsWith(aliasPath + "/")) {
      throw new ManifestError(
        `manifest: ${at}.placements: ${p.field} has bucket_path ${JSON.stringify(bucket)}, which is not under its alias ${p.alias}'s path ${aliasPath}`,
      );
    }
  }
  return { service, projectStores, stores, aliases, placements };
}

/** A JSON integer that fits a double exactly (a number, or a bigint parseJSON kept); absent (or null) is 0. */
function int(d: Obj, key: string, where: string): number {
  const v = d[key];
  if (v === undefined || v === null) return 0;
  if (typeof v === "bigint" && v >= BigInt(Number.MIN_SAFE_INTEGER) && v <= BigInt(Number.MAX_SAFE_INTEGER)) return Number(v);
  if (typeof v === "number" && Number.isSafeInteger(v)) return v + 0;
  throw new ManifestError(`manifest: ${where}${key} must be an integer, not ${show(v)}`);
}

/**
 * An emit's `delivery`, as `{ delivery }` to spread into the Emit (nothing
 * when absent: delivered at once). A kind this SDK does not know is refused:
 * delivering such an event at once could deliver it early.
 */
function deliveryOf(e: Obj): { delivery?: Delivery } {
  const w = "events.emits[].delivery.";
  const d = obj(e, "delivery", "events.emits[].");
  if (d === null) return {};
  const kind = str(d.kind);
  if (kind !== "delay" && kind !== "at") {
    throw new ManifestError(`manifest: ${w}kind is ${JSON.stringify(kind)}; want "delay" or "at"`);
  }
  const source = str(d.source);
  if (source !== "" && source !== "request" && source !== "response") {
    throw new ManifestError(`manifest: ${w}source is ${JSON.stringify(source)}; want "request" or "response"`);
  }
  const path = strs(d.path);
  if (source === "" && (kind === "at" || path.length)) {
    throw new ManifestError(`manifest: ${w}source is required for ${kind === "at" ? "kind \"at\"" : "a path"}`);
  }
  if (source !== "" && !path.length) throw new ManifestError(`manifest: ${w}path is required with a source`);
  const delayMs = int(d, "delay_ms", w);
  const offsetMs = int(d, "offset_ms", w);
  if (kind === "at" && delayMs) throw new ManifestError(`manifest: ${w}delay_ms is for kind "delay" only`);
  if (kind === "delay" && offsetMs) throw new ManifestError(`manifest: ${w}offset_ms is for kind "at" only`);
  return { delivery: { kind, delayMs, source, path, offsetMs } };
}

const isName = (x: unknown): x is string => typeof x === "string" && x !== "";

/** `requires`: the features the manifest needs; one this SDK does not have is refused. */
function requiresOf(d: Obj): string[] {
  const v = d.requires;
  if (v === undefined || v === null) return [];
  if (!Array.isArray(v) || !v.every(isName)) {
    throw new ManifestError(`manifest: requires must be a list of feature names, not ${show(v)}`);
  }
  unique(v, "requires: feature");
  for (const x of v) {
    if (!KNOWN_FEATURES.has(x)) {
      throw new ManifestError(
        `manifest: requires ${JSON.stringify(x)}, which this SDK does not have — ` +
          "install the @w17/business release of the project's sdk_version",
      );
    }
  }
  return v;
}

/** `env_legacy`: the renamed env variables, each with its 0.2 names. */
function envLegacyOf(d: Obj): EnvLegacy[] {
  const v = d.env_legacy;
  if (v === undefined || v === null) return [];
  if (!Array.isArray(v)) throw new ManifestError(`manifest: env_legacy must be a list or null, not ${show(v)}`);
  const out = v.map((x: unknown): EnvLegacy => {
    if (!isObj(x)) throw new ManifestError(`manifest: env_legacy[] must be an object, not ${show(x)}`);
    const env = x.env;
    if (!isName(env)) {
      throw new ManifestError(`manifest: env_legacy[].env must be a variable name, not ${show(env ?? null)}`);
    }
    const legacy = x.legacy;
    if (!Array.isArray(legacy) || !legacy.every(isName)) {
      throw new ManifestError(
        `manifest: env_legacy[].legacy of ${env} must be a list of variable names, not ${show(legacy ?? null)}`,
      );
    }
    return { env, legacy: [...legacy] };
  });
  unique(out.map((x) => x.env), "env_legacy: env");
  return out;
}

/** The messages {@link applyEnvLegacy} already logged: each is said once per process (as envcompat in Go). */
const envWarned = new Set<string>();

function envWarn(msg: string): void {
  if (envWarned.has(msg)) return;
  envWarned.add(msg);
  logger.warn(msg);
}

/** @internal Forget the warnings already given; tests call it. */
export function resetEnvLegacyWarnings(): void {
  envWarned.clear();
}

/**
 * Fill each renamed variable of `manifest.envLegacy` that is unset (or empty)
 * in `environ` (default `process.env`) from the first of its 0.2 names that is
 * set, warning once to rename it; an old name set beside a set new one is
 * ignored, with a warning. Go's `envcompat.Apply`: call it before anything
 * reads the environment.
 */
export function applyEnvLegacy(
  manifest: Pick<Manifest, "envLegacy">,
  environ: Record<string, string | undefined> = process.env,
): void {
  for (const r of manifest.envLegacy) {
    if (environ[r.env]) {
      for (const old of r.legacy) {
        if (old !== r.env && environ[old]) {
          envWarn(`env: ${old} is ignored: it is the 0.2 name of ${r.env}, which is set — remove ${old}`);
        }
      }
      continue;
    }
    for (const old of r.legacy) {
      if (old === r.env) continue;
      const v = environ[old];
      if (v) {
        envWarn(`env: ${old} is the 0.2 name of ${r.env} — rename it to ${r.env} (w17 0.4 reads only ${r.env})`);
        environ[r.env] = v;
        break;
      }
    }
  }
}

export function fromObject(d: Obj, baseDir = "."): Manifest {
  const fmt = d.format;
  const formats = SUPPORTED_FORMATS.join(" and ");
  if (typeof fmt !== "number" || !Number.isInteger(fmt) || fmt < 1) {
    throw new ManifestError(
      `manifest: format ${json(fmt ?? null)} is not a manifest format version (this SDK reads ${formats})`,
    );
  }
  if (!SUPPORTED_FORMATS.includes(fmt)) {
    throw new ManifestError(
      `manifest: format ${fmt} is a newer manifest schema than this SDK reads (it reads formats ${formats}) — ` +
        "install the @w17/business release of the project's sdk_version",
    );
  }
  // An absent language is Python's default, as the Python SDK reads it.
  const language = str(d.language, "python");
  if (language !== LANGUAGE) {
    throw new ManifestError(
      `manifest: language ${JSON.stringify(language)} is not typescript — this is the TypeScript business SDK`,
    );
  }
  const requires = requiresOf(d);
  const envLegacy = envLegacyOf(d);
  // The keys the Go companion decodes (bizcompanion.Load) are read with its
  // rules, so the two agree on which manifests boot: a string key takes a
  // string (null is ""), domain and env_prefix are required — codegen always
  // writes env_prefix, and a value derived from the domain is a guess that
  // can differ from the one the companion reads.
  const domain = creq(d, "domain", "");
  const prefix = creq(d, "env_prefix", "");
  const bundle = cstr(d, "bundle", "") || `${domain}-business`;
  const descriptorSet = cstr(d, "descriptor_set", "") || "descriptors.binpb";
  const listen = obj(d, "listen", "") ?? {};
  const reg = obj(d, "register", "");
  if (reg === null) throw new ManifestError("manifest: register is required");
  const path = req(reg, "path", "register.");
  const pkg = str(reg.package) || basename(path);
  const register: Register = {
    path,
    package: pkg,
    module: str(reg.module) || "w17.ts",
    function: str(reg.function) || "registerBusiness",
  };
  const services: ServiceSpec[] = objects(d, "services", "").map((s) => {
    const name = req(s, "name", "services[].");
    return {
      name,
      methods: objects(s, "methods", "services[].").map((m) => {
        const mname = req(m, "name", "services[].methods[].");
        return {
          name: mname,
          path: str(m.path) || `/${name}/${mname}`,
          input: str(m.input),
          output: str(m.output),
          clientStreaming: bool(m, "client_streaming", "services[].methods[]."),
          serverStreaming: bool(m, "server_streaming", "services[].methods[]."),
        };
      }),
    };
  });
  const config: ConfigKey[] = objects(d, "config", "").map((c) => {
    const name = req(c, "name", "config[].");
    return {
      name,
      env: str(c.env) || `${prefix}_${name.toUpperCase()}`,
      type: str(c.type) || "string",
      default: defaultText(c.default),
      required: bool(c, "required", "config[]."),
      secret: bool(c, "secret", "config[]."),
      description: str(c.description),
    };
  });
  const st = obj(d, "storage", "");
  let storage: StorageTier | null = null;
  if (st !== null) {
    const dt = st.distributed_transactions;
    storage = {
      addressEnv: req(st, "address_env", "storage."),
      defaultAddress: str(st.default_address),
      services: strs(st.services),
      distributedTransactions: isObj(dt) ? str(dt.service) : "",
    };
  }
  const ev = obj(d, "events", "");
  let events: Events | null = null;
  if (ev !== null) {
    const envelope = str(ev.envelope);
    const nats = isObj(ev.nats) ? ev.nats : {};
    const redis = isObj(ev.redis_streams) ? ev.redis_streams : {};
    const emits: Emit[] = objects(ev, "emits", "events.").map((e) => ({
      method: req(e, "method", "events.emits[]."),
      event: req(e, "event", "events.emits[]."),
      envelope: str(e.envelope) || envelope,
      envelopeField: req(e, "envelope_field", "events.emits[]."),
      channel: req(e, "channel", "events.emits[]."),
      topic: req(e, "topic", "events.emits[]."),
      fields: objects(e, "fields", "events.emits[].").map((f) => ({
        field: req(f, "field", "events.emits[].fields[]."),
        source: str(f.source) || "literal",
        path: strs(f.path),
        value: str(f.value),
      })),
      ...deliveryOf(e),
    }));
    for (const e of emits) {
      if (!e.envelope) throw new ManifestError(`manifest: events.envelope is required for the emit of ${e.method}`);
    }
    const invalidates: Invalidate[] = objects(ev, "invalidates", "events.").map((i) => ({
      method: req(i, "method", "events.invalidates[]."),
      channel: req(i, "channel", "events.invalidates[]."),
      topic: str(i.topic) || "w17.invalidate",
      group: str(i.group),
      entities: strs(i.entities),
    }));
    events = {
      natsDsnEnv: str(nats.dsn_env),
      redisDsnEnv: str(redis.dsn_env),
      redisChannels: strs(redis.channels),
      durablePrefixEnv: str(ev.durable_prefix_env),
      durablePrefixDefault: str(ev.durable_prefix_default),
      envelope,
      emits,
      invalidates,
    };
  }
  const se = obj(d, "system_events", "");
  const systemEvents: SystemEventsSpec | null = se === null ? null : { service: str(se.service) };
  const red = obj(d, "redaction", "");
  let redactionPlans: Map<string, ReadonlySet<number>>;
  try {
    redactionPlans = parsePlans(red === null ? undefined : red.plans);
  } catch (e) {
    throw new ManifestError(`manifest: ${(e as Error).message}`);
  }
  const companion = companionOf(d);
  if (companion !== null && fmt < 2) {
    throw new ManifestError(`manifest: format ${fmt} has no companion section; a manifest with one is format 2`);
  }
  if (requires.includes("companion") && companion === null) {
    throw new ManifestError('manifest: requires "companion" but has no companion section');
  }
  // The `stores` feature and the section go together: either both or neither.
  const hasStores = companion !== null && companion.stores !== null;
  if (hasStores && !requires.includes("stores")) {
    throw new ManifestError('manifest: a companion.stores section needs "stores" in requires');
  }
  if (requires.includes("stores") && !hasStores) {
    throw new ManifestError('manifest: requires "stores" but has no companion.stores section');
  }
  const pluginHooks: PluginHook[] = objects(d, "plugin_hooks", "").map((h) => ({
    plugin: str(h.plugin),
    registeredAs: str(h.registered_as),
    slot: str(h.slot),
    methods: strs(h.methods),
  }));
  const extra: Record<string, unknown> = {};
  for (const [k, v] of Object.entries(d)) if (!TOP.has(k)) extra[k] = v;
  const t = num(d, "shutdown_timeout_seconds", "");
  // An absent, null, zero or negative timeout is the default, as in every SDK.
  const timeout = t > 0 ? t : 10;
  return {
    format: fmt,
    domain,
    bundle,
    language,
    sdkVersion: str(d.sdk_version),
    envPrefix: prefix,
    listenEnv: str(listen.env) || `${prefix}_LISTEN_ADDR`,
    defaultListenAddr: str(listen.default) || ":50051",
    reflectionEnv: str(d.reflection_env) || `${prefix}_GRPC_REFLECTION`,
    shutdownTimeoutMs: timeout * 1000,
    descriptorSet,
    register,
    services,
    config,
    storage,
    events,
    pluginHooks,
    companion,
    systemEvents,
    requires,
    envLegacy,
    redactionPlans,
    baseDir,
    extra,
  };
}

export function load(path: string): Manifest {
  let text: string;
  try {
    text = readFileSync(path, "utf8");
  } catch (e) {
    throw new ManifestError(`manifest: read ${path}: ${(e as Error).message}`);
  }
  let d: unknown;
  try {
    d = parseJSON(text);
  } catch (e) {
    throw new ManifestError(`manifest: ${path} is not JSON: ${(e as Error).message}`);
  }
  if (!isObj(d)) throw new ManifestError(`manifest: ${path} is not a JSON object`);
  return fromObject(d, dirname(path));
}
