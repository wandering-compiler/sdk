// Redaction: the bodies a system event carries are what sdk/go's
// redact.Set.Append writes (the cross-language vectors, testdata/redact).

import { readFileSync } from "node:fs";
import { join, resolve } from "node:path";
import { createFileRegistry, equals, fromBinary, toBinary, type DescMessage, type Message } from "@bufbuild/protobuf";
import { FileDescriptorSetSchema } from "@bufbuild/protobuf/wkt";
import { describe, expect, it } from "vitest";
import { Context, Metadata } from "../src/context.ts";
import type { AnyMessage } from "../src/descriptors.ts";
import { fromObject } from "../src/manifest.ts";
import * as redact from "../src/redact.ts";
import * as sysevents from "../src/sysevents.ts";
import { MANIFEST, msg, pool } from "./helpers.ts";

const VECTORS = join(process.env.W17_SDK_TESTDATA || resolve(import.meta.dirname, "../../../testdata"), "redact");

interface Case {
  name: string;
  type: string;
  input: string;
  want: string;
  secrets: string[];
}

const registry = createFileRegistry(fromBinary(FileDescriptorSetSchema, readFileSync(join(VECTORS, "descriptors.binpb"))));
const plans = redact.parsePlans((JSON.parse(readFileSync(join(VECTORS, "plans.json"), "utf8")) as { plans: unknown }).plans);
const cases = (JSON.parse(readFileSync(join(VECTORS, "vectors.json"), "utf8")) as { cases: Case[] }).cases;
const b64 = (s: string) => new Uint8Array(Buffer.from(s, "base64"));

function schema(name: string): DescMessage {
  const d = registry.getMessage(name);
  if (!d) throw new Error(`no message ${name} in the vectors' descriptor set`);
  return d;
}

// An extension is read into the unknown fields (no registry resolves it here).
const decode = (s: DescMessage, b: Uint8Array) => fromBinary(s, b);

describe("redaction vectors", () => {
  it("the bodies are what Go writes", () => {
    expect(cases.length).toBeGreaterThan(0);
    const set = new redact.RedactSet(plans);
    for (const c of cases) {
      const s = schema(c.type);
      const got = set.encode(s, decode(s, b64(c.input)));
      const want = b64(c.want);
      for (const secret of c.secrets) expect(Buffer.from(got).includes(secret), `${c.name}: ${secret}`).toBe(false);
      if (want.length === 0) {
        expect(got, c.name).toHaveLength(0);
        continue;
      }
      expect(equals(s, decode(s, got), decode(s, want)), c.name).toBe(true);
    }
  });

  it("encoding leaves the message alone", () => {
    const c = cases.find((x) => x.name === "every shape at once")!;
    const s = schema(c.type);
    const m = decode(s, b64(c.input));
    const before = toBinary(s, m);
    expect(new redact.RedactSet(plans).encode(s, m).length).toBeGreaterThan(0);
    expect(Buffer.from(toBinary(s, m)).equals(Buffer.from(before))).toBe(true);
  });

  it("no plan, nothing; a leading dot is the same name; register replaces a plan", () => {
    const s = schema("redactfx.v1.Login");
    const login = decode(s, b64(cases[0]!.input)) as Message & { password: string };
    expect(new redact.RedactSet().encode(s, login)).toHaveLength(0);
    const set = new redact.RedactSet({ ".redactfx.v1.Login": [] });
    expect(Buffer.from(set.encode(s, login)).includes(login.password)).toBe(true);
    set.register({ "redactfx.v1.Login": [2, 4] });
    expect(Buffer.from(set.encode(s, login)).includes(login.password)).toBe(false);
    expect(set.has("redactfx.v1.Login") && !set.has("redactfx.v1.Item")).toBe(true);
  });

  it("parsePlans", () => {
    expect(redact.parsePlans(undefined).size).toBe(0);
    expect(redact.parsePlans(null).size).toBe(0);
    const p = redact.parsePlans({ ".a.B": [1, 2], "a.C": [], "a.D": null });
    expect([...p.keys()]).toEqual(["a.B", "a.C", "a.D"]);
    expect([...p.get("a.B")!]).toEqual([1, 2]);
    expect(p.get("a.D")!.size).toBe(0);
    for (const bad of [[], "x", { "": [1] }, { "a.B": 1 }, { "a.B": [0] }, { "a.B": [true] }, { "a.B": ["1"] }, { "a.B": [2 ** 29] }, { "a.B": [1.5] }]) {
      expect(() => redact.parsePlans(bad), JSON.stringify(bad)).toThrow();
    }
  });
});

describe("the manifest's redaction section", () => {
  const base = JSON.parse(readFileSync(MANIFEST, "utf8")) as Record<string, unknown>;

  it("carries the plans; absent, none", () => {
    const m = fromObject(base);
    expect([...m.redactionPlans!.get("conformance.v1.WhoamiResponse")!]).toEqual([9]);
    expect(m.redactionPlans!.get("conformance.v1.Note")!.size).toBe(0);
    expect(m.extra.redaction).toBeUndefined();
    const { redaction: _, ...rest } = base;
    expect(fromObject(rest).redactionPlans!.size).toBe(0);
    expect([...fromObject({ ...base, redaction: { plans: { "a.B": [3] }, later: true } }).redactionPlans!.keys()]).toEqual(["a.B"]);
  });

  it("refuses one that is not plans", () => {
    for (const bad of [[], { plans: [] }, { plans: { "a.B": ["x"] } }]) {
      expect(() => fromObject({ ...base, redaction: bad }), JSON.stringify(bad)).toThrow(/manifest: /);
    }
  });
});

describe("the recorder writes bodies through the default set", () => {
  it("an unplanned type writes nothing, a skipped field is left out", async () => {
    redact.register({ "conformance.v1.WhoamiResponse": [9] });
    const batches: AnyMessage[] = [];
    const SystemEvents = pool().message("w17.sysevents.SystemEvents");
    const r = new sysevents.Recorder({ service: "s", origin: "business", batchWaitMs: 5 }, {
      write: async (b: Uint8Array) => {
        batches.push(SystemEvents.fromBinary(b));
      },
    });
    const md = new Metadata();
    const a = await r.admit("/conformance.v1.NoteService/Whoami", new Context({ incoming: md }));
    r.enqueue(a, {
      kind: sysevents.KIND_UNARY,
      req: msg("CreateNoteRequest")({ text: "unplanned-SECRET" }),
      reqSchema: msg("CreateNoteRequest").schema,
      resp: msg("WhoamiResponse")({ userId: "u-1", tokenRepr: "token-SECRET" }),
      respSchema: msg("WhoamiResponse").schema,
      md,
      code: 0,
      error: "",
      in: 0,
      out: 0,
    });
    expect(await r.close(2000)).toBe(true);
    const ev = batches.flatMap((b) => b.events as AnyMessage[])[0]!;
    expect(ev.request).toHaveLength(0);
    const back = msg("WhoamiResponse").fromBinary(ev.response);
    expect(back.userId).toBe("u-1");
    expect(back.tokenRepr).toBe("");
    const written = Buffer.concat(batches.map((b) => Buffer.from(SystemEvents.toBinary(b))));
    expect(written.includes("SECRET")).toBe(false);
  });
});
