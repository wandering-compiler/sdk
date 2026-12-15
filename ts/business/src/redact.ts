/**
 * Redaction: a request or response as a system event may carry it.
 *
 * The compiler decides, per message type, which fields never leave the
 * request (the `(w17.field)` sensitive labels and their automatic rules, and
 * the fields a credential travels in) and writes it into the manifest's
 * `redaction` section as one plan per type: the field numbers left out. This
 * module encodes a message through those plans, exactly as sdk/go's
 * `redact.Set.Append` does (the cross-language vectors in the repository's
 * `testdata/redact` hold the two together): the output decodes, as the same
 * type, to what Go's encoding decodes to.
 *
 * What is never written, whatever the plan says:
 *
 * - a message of a type without a plan, at the top: nothing at all (deny by
 *   default);
 * - a field the plan leaves out, at any depth — in a nested message, a list
 *   of them, a map's values, a oneof;
 * - `google.protobuf.Any`, `Struct`, `Value` and `ListValue` (and a list or
 *   map of them): their content has no declared type, so nothing is known
 *   about its sensitivity;
 * - a nested message of a type without a plan (a list of them is left out
 *   whole; in a map, the entry keeps its key and an empty value — what Go's
 *   entry without its value decodes to); the other well-known types are
 *   plain and written whole;
 * - unknown fields and extensions (which `@bufbuild/protobuf` keeps among
 *   the unknown fields).
 *
 * The process has one set, {@link defaultSet}, as Go's `redact.Default`: the
 * runtime registers the manifest's plans into it at boot and the
 * system-event recorder encodes through it.
 */

import { clone, create, toBinary, type DescField, type DescMessage, type Message } from "@bufbuild/protobuf";
import { reflect, type ReflectMessage } from "@bufbuild/protobuf/reflect";

/** The plans: message full name → the field numbers left out. */
export type Plans = ReadonlyMap<string, ReadonlySet<number>>;

const DENIED: ReadonlySet<string> = new Set([
  "google.protobuf.Any",
  "google.protobuf.Struct",
  "google.protobuf.Value",
  "google.protobuf.ListValue",
]);
const WKT_PREFIX = "google.protobuf.";
const MAX_FIELD = 2 ** 29 - 1;
const EMPTY = new Uint8Array(0);

/**
 * A well-known type other than the denied ones (a timestamp, a duration, a
 * wrapper, a field mask): no classifiable content. Only the top-level
 * messages of `google.protobuf`, as Go's `Parent() == "google.protobuf"`.
 */
function plainWkt(name: string): boolean {
  return name.startsWith(WKT_PREFIX) && !name.slice(WKT_PREFIX.length).includes(".") && !DENIED.has(name);
}

/** The message type of a message, list-of-message or map-of-message field. */
function messageOf(f: DescField): DescMessage | undefined {
  switch (f.fieldKind) {
    case "message":
      return f.message;
    case "list":
      return f.listKind === "message" ? f.message : undefined;
    case "map":
      return f.mapKind === "message" ? f.message : undefined;
    default:
      return undefined;
  }
}

/**
 * The plans of a manifest's `redaction` section (`plans`: message full name
 * → the field numbers left out). Throws on anything else.
 */
export function parsePlans(v: unknown, where = "redaction.plans"): Map<string, ReadonlySet<number>> {
  const out = new Map<string, ReadonlySet<number>>();
  if (v === undefined || v === null) return out;
  if (typeof v !== "object" || Array.isArray(v)) {
    throw new Error(`${where} must be an object of message names to field numbers`);
  }
  for (const [name, raw] of Object.entries(v as Record<string, unknown>)) {
    const bare = name.replace(/^\.+/, "");
    if (bare === "") throw new Error(`${where}: a plan's key must be a message's full name, not ${JSON.stringify(name)}`);
    const nums = raw ?? [];
    if (!Array.isArray(nums)) throw new Error(`${where}[${name}] must be a list of field numbers`);
    for (const n of nums) {
      if (typeof n !== "number" || !Number.isInteger(n) || n < 1 || n > MAX_FIELD) {
        throw new Error(`${where}[${name}]: ${JSON.stringify(n)} is not a field number`);
      }
    }
    out.set(bare, new Set(nums as number[]));
  }
  return out;
}

/** A collection of plans, by message full name. */
export class RedactSet {
  private plans: Map<string, ReadonlySet<number>> = new Map();

  constructor(plans?: Plans | Record<string, Iterable<number>>) {
    if (plans) this.register(plans);
  }

  /**
   * Add plans, keyed by full name with or without a leading dot; a name
   * already present is replaced. (The map is swapped, not written in place.)
   */
  register(plans: Plans | Record<string, Iterable<number>>): void {
    const next = new Map(this.plans);
    const entries = plans instanceof Map ? plans.entries() : Object.entries(plans as Record<string, Iterable<number>>);
    for (const [name, skip] of entries) next.set(name.replace(/^\.+/, ""), new Set(skip));
    this.plans = next;
  }

  has(name: string): boolean {
    return this.plans.has(name);
  }

  /**
   * `msg`'s redacted encoding; empty for a message of a type without a plan
   * or one that does not encode: what is not known to be safe to keep is not
   * written.
   */
  encode(schema: DescMessage, msg: Message): Uint8Array {
    const plans = this.plans;
    if (!plans.has(schema.typeName)) return EMPTY;
    try {
      const c = clone(schema, msg);
      prune(reflect(schema, c), plans);
      return toBinary(schema, c, { writeUnknownFields: false });
    } catch {
      return EMPTY;
    }
  }
}

/**
 * A nested message is written when the set has its plan or it is a plain
 * well-known type; any other type is left out.
 */
function writable(desc: DescMessage, plans: Plans): boolean {
  return plans.has(desc.typeName) || plainWkt(desc.typeName);
}

/**
 * Clear, in place, what the plans leave out of `r` (whose type is writable)
 * and of every message under it.
 */
function prune(r: ReflectMessage, plans: Plans): void {
  const skip = plans.get(r.desc.typeName);
  for (const f of r.fields) {
    if (!r.isSet(f)) continue;
    const mt = messageOf(f);
    if (skip?.has(f.number) || (mt !== undefined && DENIED.has(mt.typeName))) {
      r.clear(f);
      continue;
    }
    if (mt === undefined) continue;
    switch (f.fieldKind) {
      case "message":
        if (!writable(mt, plans)) r.clear(f);
        else {
          const v = r.get(f);
          prune(v, plans);
          // A wrapper is unwrapped on the message: write the pruned copy back.
          r.set(f, v);
        }
        break;
      case "list": {
        if (!writable(mt, plans)) {
          r.clear(f);
          break;
        }
        const l = r.get(f);
        for (let i = 0; i < l.size; i++) {
          const e = l.get(i) as ReflectMessage;
          prune(e, plans);
          l.set(i, e);
        }
        break;
      }
      case "map": {
        const m = r.get(f);
        const keep = writable(mt, plans);
        for (const [k, v] of [...m.entries()]) {
          if (keep) {
            prune(v as ReflectMessage, plans);
            m.set(k, v);
          } else {
            m.set(k, reflect(mt, create(mt)));
          }
        }
        break;
      }
    }
  }
}

/** The process's set: the runtime registers the manifest's plans into it. */
export const defaultSet = new RedactSet();

/** Add plans to {@link defaultSet}. */
export function register(plans: Plans | Record<string, Iterable<number>>): void {
  defaultSet.register(plans);
}
