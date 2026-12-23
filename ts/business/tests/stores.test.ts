// The companion's store aliases (`companion.stores`, W17Stores): the manifest
// section with every refusal the Go companion makes (StoreSection.check,
// checkStoresRequired), the object and KV alias handles over a real grpc-js
// server standing in for the Go companion, and the client-side refusals that
// send nothing.

import { readFileSync } from "node:fs";
import { BinaryWriter, WireType } from "@bufbuild/protobuf/wire";
import { Server, ServerCredentials } from "@grpc/grpc-js";
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { Context } from "../src/context.ts";
import type { AnyMessage } from "../src/descriptors.ts";
import { Code, StatusError, encodeRpcStatus, errorInfo } from "../src/errors.ts";
import * as w from "../src/index.ts";
import { KNOWN_FEATURES, ManifestError, STORES_SERVICE, fromObject, parseJSON } from "../src/manifest.ts";
import { BootError, Clients } from "../src/runtime.ts";
import { Registry, toServiceError } from "../src/server.ts";
import * as stores from "../src/stores.ts";
import { MANIFEST, pool } from "./helpers.ts";

type Obj = Record<string, any>;

/** The section of the spec (and of the Go companion's stores_test.go). */
function storesSection(): Obj {
  return {
    service: STORES_SERVICE,
    project_stores: ["media", "cache"],
    stores: [
      { name: "media", kind: "OBJECT", legacy_env: ["NOTES_GATEWAY_UPLOAD_MEDIA_ROOT"] },
      { name: "cache", kind: "KV", eviction: "ALLOWED" },
    ],
    aliases: [
      { key: "invoices", store: "media", path: "billing/invoices", kind: "OBJECT", writable: true },
      { key: "avatars", store: "media", path: "avatars", kind: "OBJECT" },
      { key: "rates", store: "cache", path: "billing:rates", kind: "KV", writable: true, default_ttl_ms: 900000 },
      { key: "fx", store: "cache", path: "fx", kind: "KV" },
    ],
    placements: [
      {
        field: "notes.billing.Invoice.pdf",
        alias: "invoices",
        bucket_path: "/billing/invoices/pdf",
        expected_objects: 1000,
        max_per_bucket: 100,
        max_size_bytes: 1024,
      },
    ],
  };
}

/** The conformance manifest with a stores section and the feature that goes with it. */
function manifest(edit?: (s: Obj) => void, requires: unknown = ["companion", "stores"]): Obj {
  const d = parseJSON(readFileSync(MANIFEST, "utf8")) as Obj;
  const s = storesSection();
  edit?.(s);
  d.companion.stores = s;
  d.requires = requires;
  return d;
}

describe("manifest companion.stores", () => {
  it("reads the section", () => {
    expect(KNOWN_FEATURES.has("stores")).toBe(true);
    const m = fromObject(manifest());
    const s = m.companion!.stores!;
    expect(s.service).toBe(STORES_SERVICE);
    expect(s.projectStores).toEqual(["media", "cache"]);
    expect(s.stores).toEqual([
      { name: "media", kind: "OBJECT", eviction: "", legacyEnv: ["NOTES_GATEWAY_UPLOAD_MEDIA_ROOT"], crypted: false },
      { name: "cache", kind: "KV", eviction: "ALLOWED", legacyEnv: [], crypted: false },
    ]);
    expect(s.aliases.map((a) => [a.key, a.store, a.path, a.kind, a.writable, a.defaultTtlMs])).toEqual([
      ["invoices", "media", "billing/invoices", "OBJECT", true, 0n],
      ["avatars", "media", "avatars", "OBJECT", false, 0n],
      ["rates", "cache", "billing:rates", "KV", true, 900000n],
      ["fx", "cache", "fx", "KV", false, 0n],
    ]);
    expect(s.placements).toEqual([
      {
        field: "notes.billing.Invoice.pdf",
        alias: "invoices",
        bucketPath: "/billing/invoices/pdf",
        expectedObjects: 1000n,
        maxPerBucket: 100,
        maxSizeBytes: 1024n,
      },
    ]);
    // The files section is untouched beside it.
    expect(m.companion!.files!.connections.map((c) => c.name)).toEqual(["notes-files", "notes-media"]);
    // Null and absent lists are empty; NONE is a valid eviction.
    const n = fromObject(
      manifest((x) => {
        x.project_stores = null;
        x.placements = null;
        x.stores[0].eviction = "NONE";
        x.stores[0].legacy_env = null;
      }),
    ).companion!.stores!;
    expect([n.projectStores, n.placements, n.stores[0]!.legacyEnv, n.stores[0]!.eviction]).toEqual([[], [], [], "NONE"]);
    // No section: null, and no feature needed.
    const d = manifest(undefined, ["companion"]);
    d.companion.stores = null;
    expect(fromObject(d).companion!.stores).toBeNull();
  });

  // Every refusal of Go's StoreSection.check and checkStoresRequired.
  const at = (list: string, i: number, edit: (x: Obj) => void) => (s: Obj) => edit(s[list][i]);
  const REFUSED: [string, ((s: Obj) => void) | null, unknown, RegExp][] = [
    ["no feature", (_s) => {}, ["companion"], /a companion\.stores section needs "stores" in requires/],
    ["feature, no section", null, ["companion", "stores"], /requires "stores" but has no companion\.stores section/],
    ["wrong service", (s) => (s.service = "w17.common.files.W17Files"), undefined, /companion\.stores\.service is .*the companion serves w17\.common\.stores\.W17Stores/],
    ["no service", (s) => delete s.service, undefined, /companion\.stores\.service is ""/],
    ["store without name", at("stores", 0, (x) => delete x.name), undefined, /stores\[\]: name is required/],
    ["reserved store name", at("stores", 0, (x) => (x.name = "w17-dpop")), undefined, /manifest: companion\.stores\.stores: w17-dpop is a reserved name: names starting with w17 are the platform's/],
    ["reserved store name, folded", at("stores", 1, (x) => (x.name = "W17cache")), undefined, /stores\.stores: W17cache is a reserved name/],
    ["store twice", (s) => s.stores.push({ name: "media", kind: "OBJECT" }), undefined, /stores\.stores: media is listed twice/],
    ["store kind", at("stores", 0, (x) => (x.kind = "BLOB")), undefined, /media has kind "BLOB"; want OBJECT or KV/],
    ["store without kind", at("stores", 0, (x) => delete x.kind), undefined, /media has kind ""; want OBJECT or KV/],
    ["eviction value", at("stores", 1, (x) => (x.eviction = "LRU")), undefined, /cache has eviction "LRU"; want NONE or ALLOWED/],
    ["eviction on object", at("stores", 0, (x) => (x.eviction = "ALLOWED")), undefined, /media: eviction is a KV store's setting/],
    ["empty legacy_env", at("stores", 0, (x) => x.legacy_env.push("")), undefined, /media: legacy_env must be a list of variable names/],
    ["alias without key", at("aliases", 0, (x) => delete x.key), undefined, /aliases\[\]: key, store and path are required/],
    ["alias without store", at("aliases", 0, (x) => (x.store = "")), undefined, /aliases\[\]: key, store and path are required/],
    ["alias without path", at("aliases", 1, (x) => delete x.path), undefined, /aliases\[\]: key, store and path are required/],
    ["reserved alias key", at("aliases", 0, (x) => (x.key = "W17x")), undefined, /manifest: companion\.stores\.aliases: W17x is a reserved key: keys starting with w17 are the platform's/],
    ["reserved alias key, lower", at("aliases", 3, (x) => (x.key = "w17")), undefined, /stores\.aliases: w17 is a reserved key/],
    ["alias twice", (s) => s.aliases.push({ ...s.aliases[0] }), undefined, /aliases: invoices is listed twice/],
    ["alias on unknown store", at("aliases", 0, (x) => (x.store = "nope")), undefined, /invoices is on store nope, which is not in companion\.stores\.stores/],
    ["alias kind", at("aliases", 0, (x) => (x.kind = "KV")), undefined, /invoices has kind "KV"; its store media is OBJECT/],
    ["ttl on object", at("aliases", 0, (x) => (x.default_ttl_ms = 5)), undefined, /invoices: default_ttl_ms is a KV alias's setting/],
    ["placement without field", at("placements", 0, (x) => delete x.field), undefined, /placements\[\]: field and alias are required/],
    ["placement without alias", at("placements", 0, (x) => delete x.alias), undefined, /placements\[\]: field and alias are required/],
    ["placement twice", (s) => s.placements.push({ ...s.placements[0] }), undefined, /placements: notes\.billing\.Invoice\.pdf is listed twice/],
    ["placement unknown", at("placements", 0, (x) => (x.alias = "nope")), undefined, /on alias nope, which is not in companion\.stores\.aliases/],
    ["placement on a reader", at("placements", 0, (x) => (x.alias = "avatars")), undefined, /not an object alias this tier writes/],
    ["placement on KV", at("placements", 0, (x) => (x.alias = "rates")), undefined, /not an object alias this tier writes/],
    // The bucket path lies under its alias's path, both normalised as Go's storage.ObjectPath.
    ["placement outside its alias", at("placements", 0, (x) => (x.bucket_path = " /billing/other/pdf/ ")), undefined,
      /^manifest: companion\.stores\.placements: notes\.billing\.Invoice\.pdf has bucket_path "billing\/other\/pdf", which is not under its alias invoices's path billing\/invoices$/],
    ["placement outside its alias, its path normalised", (s) => ((s.aliases[0].path = "/billing/invoices/"), (s.placements[0].bucket_path = "avatars/pdf")), undefined,
      /^manifest: companion\.stores\.placements: notes\.billing\.Invoice\.pdf has bucket_path "avatars\/pdf", which is not under its alias invoices's path billing\/invoices$/],
    ["placement on an alias with a malformed path", at("aliases", 0, (x) => (x.path = "billing/../invoices")), undefined,
      /^manifest: companion\.stores\.aliases: invoices: object path "billing\/\.\.\/invoices": a "\.\." segment$/],
    ["placement on a sibling prefix", at("placements", 0, (x) => (x.bucket_path = "billing/invoicesX/pdf")), undefined,
      /has bucket_path "billing\/invoicesX\/pdf", which is not under its alias invoices's path/],
    ["placement above its alias", at("placements", 0, (x) => (x.bucket_path = "billing")), undefined, /has bucket_path "billing", which is not under/],
    ["placement without bucket_path", at("placements", 0, (x) => delete x.bucket_path), undefined,
      /^manifest: companion\.stores\.placements: notes\.billing\.Invoice\.pdf has bucket_path "": /],
    ["placement bucket_path root", at("placements", 0, (x) => (x.bucket_path = " / ")), undefined, /has bucket_path " \/ ": /],
    ["placement dot-dot", at("placements", 0, (x) => (x.bucket_path = "billing/invoices/../x")), undefined, /has bucket_path "billing\/invoices\/\.\.\/x": /],
    ["placement dot", at("placements", 0, (x) => (x.bucket_path = "billing/invoices/./x")), undefined, /has bucket_path .*: /],
    ["placement empty segment", at("placements", 0, (x) => (x.bucket_path = "billing/invoices//x")), undefined, /has bucket_path .*: /],
    ["placement backslash", at("placements", 0, (x) => (x.bucket_path = "billing/invoices/a\\b")), undefined, /has bucket_path .*: /],
    ["placement control byte", at("placements", 0, (x) => (x.bucket_path = "billing/invoices/a\x01b")), undefined, /has bucket_path .*: /],
    ["placement NUL", at("placements", 0, (x) => (x.bucket_path = "billing/invoices/a\0b")), undefined, /has bucket_path .*: /],
    ["placement DEL", at("placements", 0, (x) => (x.bucket_path = "billing/invoices/a\x7fb")), undefined, /has bucket_path .*: /],
    ["placement 0x1f is not space", at("placements", 0, (x) => (x.bucket_path = "billing/invoices/x\x1f")), undefined, /has bucket_path .*: /],
    ["placement BOM is not space", at("placements", 0, (x) => (x.bucket_path = "﻿billing/invoices/x")), undefined, /which is not under/],
    // The value types, as the Go companion decodes them into typed structs.
    ["writable a string", at("aliases", 0, (x) => (x.writable = "true")), undefined, /aliases\[\]\.writable must be true or false/],
    ["ttl negative", at("aliases", 2, (x) => (x.default_ttl_ms = -1)), undefined, /default_ttl_ms must be an integer from 0/],
    ["ttl fractional", at("aliases", 2, (x) => (x.default_ttl_ms = 1.5)), undefined, /default_ttl_ms must be an integer from 0/],
    ["max_per_bucket u32", at("placements", 0, (x) => (x.max_per_bucket = 2 ** 32)), undefined, /max_per_bucket must be an integer from 0 to 4294967295/],
    ["expected_objects a string", at("placements", 0, (x) => (x.expected_objects = "1")), undefined, /expected_objects must be an integer/],
    ["max_size_bytes negative", at("placements", 0, (x) => (x.max_size_bytes = -1)), undefined, /max_size_bytes must be an integer/],
    ["key a number", at("aliases", 0, (x) => (x.key = 5)), undefined, /aliases\[\]\.key must be a string/],
    ["legacy_env a string", at("stores", 0, (x) => (x.legacy_env = "X")), undefined, /legacy_env must be a list/],
    ["legacy_env of numbers", at("stores", 0, (x) => (x.legacy_env = [1])), undefined, /legacy_env\[\] must be a string/],
    ["project_stores an object", (s) => (s.project_stores = {}), undefined, /project_stores must be a list/],
    ["aliases an object", (s) => (s.aliases = {}), undefined, /companion\.stores\.aliases must be a list/],
    ["section a list", (s) => (s.__replace = true), undefined, /companion\.stores must be an object/],
    // A key Go's encoding/json would match case-insensitively is refused.
    ["folded key", (s) => (s.Aliases = []), undefined, /key "Aliases" is not "aliases"/],
    ["folded alias key", at("aliases", 0, (x) => (x.Writable = true)), undefined, /key "Writable" is not "writable"/],
    ["folded placement key", at("placements", 0, (x) => (x["bucKet_path"] = "/x")), undefined, /key "bucKet_path" is not "bucket_path"/],
  ];
  it.each(REFUSED)("refuses %s", (_name, edit, requires, want) => {
    const d = manifest(edit ?? undefined, requires ?? ["companion", "stores"]);
    if (edit === null) d.companion.stores = null;
    if (d.companion.stores?.__replace) d.companion.stores = [];
    expect(() => fromObject(d)).toThrow(ManifestError);
    expect(() => fromObject(d)).toThrow(want);
  });

  it("refuses a reserved name in Go's order", () => {
    // Right after "name is required": before the kind of the same store is looked at.
    const st = manifest(at("stores", 0, (x) => ((x.name = "w17media"), (x.kind = "BLOB"))));
    expect(() => fromObject(st)).toThrow(/w17media is a reserved name/);
    // Right after "key, store and path are required": before the store is looked up.
    const al = manifest(at("aliases", 0, (x) => ((x.key = "w17inv"), (x.store = "nope"))));
    expect(() => fromObject(al)).toThrow(/w17inv is a reserved key/);
    // Only a prefix is reserved.
    const ok = manifest((s) => {
      s.stores[0].name = "my-w17";
      for (const a of s.aliases) if (a.store === "media") a.store = "my-w17";
      s.aliases[1].key = "x-w17";
    });
    expect(fromObject(ok).companion!.stores!.aliases[1]!.key).toBe("x-w17");
  });

  it.each(["billing/invoices", "/billing/invoices/", "  /billing/invoices/pdf/  ", " billing/invoices/2026/pdf　"])(
    "accepts a placement under its alias: %j",
    (bp) => {
      // Normalised as Go's storage.ObjectPath: whitespace (Go's), then a leading or trailing "/" ignored.
      const d = manifest((s) => {
        s.aliases[0].path = "/billing/invoices/";
        s.placements[0].bucket_path = bp;
      });
      expect(fromObject(d).companion!.stores!.placements[0]!.bucketPath).toBe(bp);
    },
  );

  it("refuses the feature without a companion at all", () => {
    const d = manifest(undefined, ["stores"]);
    d.companion = null;
    expect(() => fromObject(d)).toThrow(/requires "stores" but has no companion\.stores section/);
  });

  it("ignores an unknown key of the section", () => {
    const d = manifest((s) => {
      s.unknown = 1;
      s.aliases[0].later = "x";
    });
    expect(fromObject(d).companion!.stores!.aliases).toHaveLength(4);
  });
});

function errorInfoBytes(domain: string, reason: string): Uint8Array {
  const wr = new BinaryWriter();
  wr.tag(1, WireType.LengthDelimited).string(reason);
  wr.tag(2, WireType.LengthDelimited).string(domain);
  return wr.finish();
}

function withInfo(code: Code, message: string, reason: string, domain = stores.DOMAIN): StatusError {
  const details = encodeRpcStatus({
    code,
    message,
    details: [{ typeUrl: "type.googleapis.com/google.rpc.ErrorInfo", value: errorInfoBytes(domain, reason) }],
  });
  return new StatusError(code, message, details);
}

/** The Go companion's W17Stores, as far as the SDK can see it; records every request. */
class FakeStores {
  calls: [string, AnyMessage][] = [];
  objects = new Map<string, Uint8Array>();
  kv = new Map<string, Uint8Array>();
  putChunks: number[] = [];
  putEnds: bigint[] = [];
  M = (name: string, init: Record<string, unknown> = {}) => pool().message("w17.common.stores." + name)(init);

  async Put(_ctx: Context, reqs: AsyncIterable<AnyMessage>): Promise<AnyMessage> {
    let header: AnyMessage | undefined;
    let ended = false;
    const parts: Uint8Array[] = [];
    for await (const r of reqs) {
      if (r.part.case === "header") header = r.part.value;
      else if (r.part.case === "end") {
        this.putEnds.push(r.part.value.size);
        ended = r.part.value.size === BigInt(Buffer.concat(parts).length);
      } else {
        this.putChunks.push(r.part.value.length);
        parts.push(r.part.value);
      }
    }
    this.calls.push(["Put", header!]);
    if (!ended) throw withInfo(Code.INVALID_ARGUMENT, "w17.stores: no end marker", "BAD_REQUEST");
    const t = header!.target;
    const handle = t.case === "field" ? `billing/invoices/pdf/${this.objects.size}` : `${header!.alias}/${t.value}`;
    this.objects.set(handle, Buffer.concat(parts));
    return this.M("PutResponse", { handle });
  }

  async *Open(_ctx: Context, req: AnyMessage): AsyncGenerator<AnyMessage> {
    this.calls.push(["Open", req]);
    const body = this.objects.get(req.handle);
    if (body === undefined) throw withInfo(Code.NOT_FOUND, "w17.stores: no stored object", "NOT_FOUND");
    for (let i = 0; i < body.length; i += 64 << 10) yield this.M("OpenResponse", { chunk: body.subarray(i, i + (64 << 10)) });
  }

  async Stat(_ctx: Context, req: AnyMessage): Promise<AnyMessage> {
    this.calls.push(["Stat", req]);
    const body = this.objects.get(req.handle);
    if (body === undefined) throw withInfo(Code.NOT_FOUND, "w17.stores: no stored object", "NOT_FOUND");
    return this.M("StatResponse", { size: BigInt(body.length), modTime: { seconds: 1_700_000_000n, nanos: 5_000_000 } });
  }

  async Delete(_ctx: Context, req: AnyMessage): Promise<AnyMessage> {
    this.calls.push(["Delete", req]);
    this.objects.delete(req.handle);
    return this.M("DeleteResponse");
  }

  async KvGet(_ctx: Context, req: AnyMessage): Promise<AnyMessage> {
    this.calls.push(["KvGet", req]);
    const v = this.kv.get(`${req.alias}:${req.key}`);
    return this.M("KvGetResponse", v === undefined ? {} : { found: true, value: v });
  }

  async KvSet(_ctx: Context, req: AnyMessage): Promise<AnyMessage> {
    this.calls.push(["KvSet", req]);
    if (req.ttl === undefined && !req.noExpiry && req.alias !== "rates") {
      throw withInfo(Code.FAILED_PRECONDITION, "w17.stores: a TTL is required", "TTL_REQUIRED");
    }
    this.kv.set(`${req.alias}:${req.key}`, req.value);
    return this.M("KvSetResponse");
  }

  async KvDelete(_ctx: Context, req: AnyMessage): Promise<AnyMessage> {
    this.calls.push(["KvDelete", req]);
    this.kv.delete(`${req.alias}:${req.key}`);
    return this.M("KvDeleteResponse");
  }
}

describe("store aliases over the wire", () => {
  let fake: FakeStores;
  let clients: Clients;
  let server: Server;
  let addr: string;

  beforeAll(async () => {
    const p = pool();
    fake = new FakeStores();
    const reg = new Registry(p);
    reg.register(stores.SERVICE, fake);
    server = new Server();
    reg.addTo(server);
    const port = await new Promise<number>((res, rej) =>
      server.bindAsync("127.0.0.1:0", ServerCredentials.createInsecure(), (e, n) => (e ? rej(e) : res(n))),
    );
    addr = `127.0.0.1:${port}`;
    clients = new Clients(p, fromObject(manifest()), {
      NOTES_COMPANION_ADDR: addr,
      NOTES_STORAGE_BACKEND_ADDR: "127.0.0.1:1",
    });
  });

  afterAll(async () => {
    clients.close();
    await new Promise<void>((r) => server.tryShutdown(() => r()));
  });

  beforeEach(() => {
    fake.calls = [];
    fake.putChunks = [];
    fake.putEnds = [];
  });

  it("unknown and wrong-kind aliases are refused naming the known ones", () => {
    expect(() => clients.objectAlias("nope")).toThrow(/no object alias "nope" \(have: avatars, invoices\)/);
    expect(() => clients.objectAlias("rates")).toThrow(/no object alias "rates"; "rates" is a KV alias \(have: avatars, invoices\)/);
    expect(() => clients.kvAlias("nope")).toThrow(/no KV alias "nope" \(have: fx, rates\)/);
    expect(() => clients.kvAlias("invoices")).toThrow(/no KV alias "invoices"; "invoices" is an object alias \(have: fx, rates\)/);
    // The 0.2 file stores are still there.
    expect(clients.store("notes-files").name).toBe("notes-files");
  });

  it("an object round trip by field", async () => {
    const inv = clients.objectAlias("invoices");
    expect([inv.key, inv.alias, inv.writable]).toEqual(["invoices", "invoices", true]);
    expect(clients.objectAlias("invoices")).toBe(inv);
    const body = new Uint8Array(150 << 10).map((_, i) => i % 251);
    const ctx = new Context();
    const handle = await inv.putField(ctx, "notes.billing.Invoice.pdf", body);
    const [method, header] = fake.calls[0]!;
    expect(method).toBe("Put");
    expect([header.alias, header.target.case, header.target.value]).toEqual(["invoices", "field", "notes.billing.Invoice.pdf"]);
    expect(fake.putChunks).toEqual([64 << 10, 64 << 10, 22 << 10]);
    expect(fake.putEnds).toEqual([BigInt(150 << 10)]);
    // A short field name resolves when unambiguous.
    await inv.putField(ctx, "Invoice.pdf", new Uint8Array([1]));
    expect(fake.calls[1]![1].target.value).toBe("notes.billing.Invoice.pdf");

    const info = await inv.stat(ctx, handle);
    expect(info.size).toBe(BigInt(body.length));
    expect(info.modTime.getTime()).toBe(1_700_000_000_005);
    expect(Buffer.compare(await inv.read(ctx, handle), body)).toBe(0);
    const chunks: Uint8Array[] = [];
    for await (const c of inv.open(ctx, handle)) chunks.push(c);
    expect(chunks.map((c) => c.length)).toEqual([64 << 10, 64 << 10, 22 << 10]);
    await inv.delete(ctx, handle);
    const sent = fake.calls.filter(([m]) => m !== "Put").map(([m, r]) => [m, r.alias, r.handle]);
    expect(sent).toEqual([
      ["Stat", "invoices", handle],
      ["Open", "invoices", handle],
      ["Open", "invoices", handle],
      ["Delete", "invoices", handle],
    ]);
    const e = await inv.read(ctx, handle).catch((x: unknown) => x);
    expect(stores.isNotFound(e)).toBe(true);
    expect(w.stores.isNotFound(await inv.stat(ctx, handle).catch((x: unknown) => x))).toBe(true);
  });

  it("an object put by name, with an iterable body", async () => {
    const inv = clients.objectAlias("invoices");
    async function* parts() {
      yield new Uint8Array(70_000).fill(1);
      yield new Uint8Array(10).fill(2);
    }
    const handle = await inv.put(new Context(), "2026/12/report.pdf", parts());
    expect(handle).toBe("invoices/2026/12/report.pdf");
    const header = fake.calls[0]![1];
    expect([header.alias, header.target.case, header.target.value]).toEqual(["invoices", "name", "2026/12/report.pdf"]);
    expect(fake.putChunks).toEqual([64 << 10, 70_010 - (64 << 10)]);
    expect(fake.putEnds).toEqual([70_010n]);
    // An empty body still sends its end marker.
    await inv.put(new Context(), "empty", new Uint8Array());
    expect(fake.putEnds).toEqual([70_010n, 0n]);
  });

  it("object refusals send nothing", async () => {
    const avatars = clients.objectAlias("avatars");
    expect(avatars.writable).toBe(false);
    const ctx = new Context();
    await expect(avatars.put(ctx, "a.png", new Uint8Array(1))).rejects.toThrow(/put "a\.png" on avatars: this tier only reads this alias/);
    await expect(avatars.delete(ctx, "avatars/a.png")).rejects.toThrow(stores.StoreRefusedError);
    await expect(avatars.putField(ctx, "notes.billing.Invoice.pdf", new Uint8Array(1))).rejects.toThrow(
      /notes\.billing\.Invoice\.pdf is stored on alias invoices, not on avatars/,
    );
    const inv = clients.objectAlias("invoices");
    await expect(inv.putField(ctx, "Nope.file", new Uint8Array(1))).rejects.toThrow(
      /"Nope\.file" is not a field this tier writes objects for \(have: notes\.billing\.Invoice\.pdf\)/,
    );
    await expect(inv.put(ctx, "x", "text" as never)).rejects.toThrow(/stores: a body is a Uint8Array/);
    function* broken(): Generator<Uint8Array> {
      yield new Uint8Array(1);
      throw new Error("the author's file is gone");
    }
    await expect(inv.put(ctx, "x", broken())).rejects.toThrow(/the author's file is gone/);
    await new Promise((r) => setTimeout(r, 100));
    // A failed body never sends the end marker; nothing else reached the companion.
    expect(fake.putEnds).toEqual([]);
    expect(fake.calls.filter(([m]) => m !== "Put")).toEqual([]);
    // Reading an alias this tier only reads is a call.
    fake.objects.set("avatars/a.png", new Uint8Array([7]));
    expect([...(await avatars.read(ctx, "avatars/a.png"))]).toEqual([7]);
  });

  it("a KV round trip", async () => {
    const rates = clients.kvAlias("rates");
    expect([rates.key, rates.alias, rates.writable, rates.defaultTtl]).toEqual(["rates", "rates", true, 900]);
    expect(clients.kvAlias("fx").defaultTtl).toBeUndefined();
    expect("defaultTtlMs" in rates).toBe(false);
    const ctx = new Context();
    expect(await rates.get(ctx, "EUR")).toBeUndefined();
    await rates.set(ctx, "EUR", new Uint8Array([1, 2]));
    expect([...(await rates.get(ctx, "EUR"))!]).toEqual([1, 2]);
    await rates.set(ctx, "USD", new Uint8Array([3]), { ttl: 1.5 });
    await rates.set(ctx, "CZK", new Uint8Array([4]), { noExpiry: true });
    await rates.delete(ctx, "EUR");
    expect(await rates.get(ctx, "EUR")).toBeUndefined();
    const sent = fake.calls.map(([m, r]) => {
      const out: unknown[] = [m, r.alias, r.key];
      if (m === "KvSet") out.push([...(r.value as Uint8Array)], r.ttl === undefined ? null : [r.ttl.seconds, r.ttl.nanos], r.noExpiry);
      return out;
    });
    expect(sent).toEqual([
      ["KvGet", "rates", "EUR"],
      ["KvSet", "rates", "EUR", [1, 2], null, false],
      ["KvGet", "rates", "EUR"],
      ["KvSet", "rates", "USD", [3], [1n, 500_000_000], false],
      ["KvSet", "rates", "CZK", [4], null, true],
      ["KvDelete", "rates", "EUR"],
      ["KvGet", "rates", "EUR"],
    ]);
  });

  it("KV refusals", async () => {
    const ctx = new Context();
    const fx = clients.kvAlias("fx");
    expect(fx.writable).toBe(false);
    await expect(fx.set(ctx, "k", new Uint8Array(1))).rejects.toThrow(/set on fx: this tier only reads this alias/);
    await expect(fx.delete(ctx, "k")).rejects.toThrow(stores.StoreRefusedError);
    const rates = clients.kvAlias("rates");
    await expect(rates.set(ctx, "k", new Uint8Array(1), { ttl: 10, noExpiry: true })).rejects.toThrow(/a ttl and noExpiry exclude each other/);
    for (const bad of [0, -1, Number.NaN, Infinity, 1e-10, 4e-10]) {
      const e = await rates.set(ctx, "k", new Uint8Array(1), { ttl: bad }).catch((x: unknown) => x);
      expect(e).toBeInstanceOf(stores.StoreRefusedError);
      expect((e as Error).message).toMatch(/set on rates: ttl must be a positive number of seconds/);
    }
    // A ttl or noExpiry of the wrong type is a programming error: a TypeError, not a refusal.
    for (const bad of ["5", 5n, null, true, { seconds: 5 }]) {
      const e = await rates.set(ctx, "k", new Uint8Array(1), { ttl: bad as never }).catch((x: unknown) => x);
      expect(e).toBeInstanceOf(TypeError);
      expect(e).not.toBeInstanceOf(stores.StoreRefusedError);
      expect((e as Error).message).toMatch(/stores: a ttl is a number of seconds, not /);
    }
    for (const bad of ["yes", 1, null]) {
      const e = await rates.set(ctx, "k", new Uint8Array(1), { noExpiry: bad as never }).catch((x: unknown) => x);
      expect(e).toBeInstanceOf(TypeError);
      expect((e as Error).message).toMatch(/stores: noExpiry is a boolean, not /);
    }
    // ttlMs (the old option) is named; any other key is refused; nothing is sent.
    const old = await rates.set(ctx, "k", new Uint8Array(1), { ttlMs: 60_000 } as never).catch((x: unknown) => x);
    expect(old).toBeInstanceOf(stores.StoreRefusedError);
    expect((old as Error).message).toMatch(/set on rates: ttlMs is now ttl, in seconds/);
    const unknown = await rates.set(ctx, "k", new Uint8Array(1), { ttl: 5, expire: true } as never).catch((x: unknown) => x);
    expect(unknown).toBeInstanceOf(stores.StoreRefusedError);
    expect((unknown as Error).message).toMatch(/set on rates: unknown option "expire" \(want ttl or noExpiry\)/);
    await expect(rates.set(ctx, "k", "v" as never)).rejects.toThrow(TypeError);
    expect(fake.calls).toEqual([]);
    // Reading an alias this tier only reads is a call; the companion's
    // TTL_REQUIRED passes through with its ErrorInfo.
    expect(await fx.get(ctx, "k")).toBeUndefined();
    expect(fake.calls.map(([m]) => m)).toEqual(["KvGet"]);
  });

  it("a reader alias refuses a write before looking at its arguments", async () => {
    // The same bad call on an alias this tier only reads answers the
    // read-only refusal in every SDK: writability is checked first.
    const ctx = new Context();
    const avatars = clients.objectAlias("avatars");
    const fx = clients.kvAlias("fx");
    const v = new Uint8Array(1);
    const cases: (() => Promise<unknown>)[] = [
      () => avatars.put(ctx, "a\\b", v),
      () => avatars.delete(ctx, "a\x01b"),
      () => fx.set(ctx, "k", v, { ttl: 0 }),
      () => fx.set(ctx, "k", v, { ttl: -1 }),
      () => fx.set(ctx, "k", v, { ttl: Number.NaN }),
      () => fx.set(ctx, "k", v, { ttl: 5, noExpiry: true }),
      () => fx.set(ctx, "k", v, { ttl: "5" as never }),
      () => fx.set(ctx, "k", v, { noExpiry: "yes" as never }),
      () => fx.set(ctx, "k", v, { ttlMs: 5000 } as never),
      () => fx.set(ctx, "k", "text" as never),
    ];
    for (const call of cases) {
      const e = await call().catch((x: unknown) => x);
      expect(e).toBeInstanceOf(stores.StoreRefusedError);
      expect((e as Error).message).toMatch(/ on (avatars|fx): this tier only reads this alias$/);
    }
    expect(fake.calls).toEqual([]);
  });

  it("the default ttl is in seconds, fractions kept", () => {
    const d = manifest((s) => (s.aliases[2].default_ttl_ms = 1500));
    const c = new Clients(pool(), fromObject(d), { NOTES_COMPANION_ADDR: addr });
    try {
      expect(c.kvAlias("rates").defaultTtl).toBe(1.5);
    } finally {
      c.close();
    }
  });

  it("a ttl in seconds is sent exactly", async () => {
    const rates = clients.kvAlias("rates");
    const ctx = new Context();
    const cases: [number, [bigint, number]][] = [
      [1.5, [1n, 500_000_000]],
      [60, [60n, 0]],
      [86_400 * 365, [31_536_000n, 0]],
      [2 ** 53, [2n ** 53n, 0]],
      [0.001, [0n, 1_000_000]],
      [0.1, [0n, 100_000_000]],
      [1e-9, [0n, 1]],
      [7e-10, [0n, 1]],
      [0.9999999999, [1n, 0]],
      [2.9999999999999, [3n, 0]],
      [1.123456789, [1n, 123_456_789]],
    ];
    for (const [ttl] of cases) await rates.set(ctx, "k", new Uint8Array(1), { ttl });
    const sent = fake.calls.map(([, r]) => [r.ttl.seconds, r.ttl.nanos]);
    expect(sent).toEqual(cases.map(([, want]) => want));
    for (const [, nanos] of sent) expect(nanos as number).toBeLessThanOrEqual(999_999_999);
  });

  it("an object name or handle with a backslash or a control character is refused, sending nothing", async () => {
    const inv = clients.objectAlias("invoices");
    const ctx = new Context();
    fake.objects.set("invoices/ok", new Uint8Array([1]));
    for (const bad of ["a\\b", "a\r\nb", "\x01", "x\x7f", "a\0b", "\t"]) {
      const q = JSON.stringify(bad).replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
      const calls: [string, () => Promise<unknown>][] = [
        ["put", () => inv.put(ctx, bad, new Uint8Array(1))],
        ["open", () => inv.open(ctx, bad).next()],
        ["read", () => inv.read(ctx, bad)],
        ["stat", () => inv.stat(ctx, bad)],
        ["delete", () => inv.delete(ctx, bad)],
      ];
      for (const [op, call] of calls) {
        const e = await call().catch((x: unknown) => x);
        expect(e).toBeInstanceOf(stores.StoreRefusedError);
        const what = op === "put" ? "name" : "handle";
        expect((e as Error).message).toMatch(new RegExp(`^stores: ${op} on invoices: ${what} ${q} has a backslash or a control character$`));
        expect(toServiceError(e, "/conformance.v1.Notes/Export", new Context()).code).toBe(Code.FAILED_PRECONDITION);
      }
    }
    await new Promise((r) => setTimeout(r, 50));
    expect(fake.calls).toEqual([]);
    expect(fake.putEnds).toEqual([]);
    // A name with any other character still goes through.
    expect(await inv.put(ctx, "2026/é ~.pdf", new Uint8Array(1))).toBe("invoices/2026/é ~.pdf");
  });

  it("the companion's refusals pass through with their ErrorInfo", async () => {
    // A KV alias with no default and no TTL: the fake answers as the companion does.
    const d = manifest((s) => (s.aliases[3].writable = true));
    const c = new Clients(pool(), fromObject(d), { NOTES_COMPANION_ADDR: addr });
    try {
      const e = await c.kvAlias("fx").set(new Context(), "k", new Uint8Array(1)).catch((x: unknown) => x);
      expect((e as StatusError).code).toBe(Code.FAILED_PRECONDITION);
      expect(errorInfo(e)).toEqual({ domain: "w17.stores", reason: "TTL_REQUIRED", metadata: {} });
      expect(stores.isNotFound(e)).toBe(false);
    } finally {
      c.close();
    }
  });
});

describe("isNotFound", () => {
  it("is the stores domain's NOT_FOUND only", () => {
    expect(stores.isNotFound(withInfo(Code.NOT_FOUND, "x", "NOT_FOUND"))).toBe(true);
    expect(stores.isNotFound(withInfo(Code.NOT_FOUND, "x", "FILE_NOT_FOUND", "w17.files"))).toBe(false);
    expect(stores.isNotFound(withInfo(Code.NOT_FOUND, "x", "NOT_FOUND", "w17.files"))).toBe(false);
    expect(stores.isNotFound(new StatusError(Code.NOT_FOUND, "x"))).toBe(false);
    expect(stores.isNotFound(new RangeError("x"))).toBe(false);
  });
});

it("a refused store call answers FAILED_PRECONDITION", async () => {
  const s = fromObject(manifest()).companion!.stores!;
  const avatars = new stores.ObjectAlias(undefined as never, s.aliases[1]!, s.placements);
  const fx = new stores.KvAlias(undefined as never, s.aliases[3]!);
  const refusals: unknown[] = [];
  for (const p of [
    avatars.put(new Context(), "a", new Uint8Array(1)),
    avatars.delete(new Context(), "a"),
    fx.set(new Context(), "k", new Uint8Array(1)),
    fx.delete(new Context(), "k"),
  ]) {
    await p.catch((e: unknown) => refusals.push(e));
  }
  try {
    stores.resolveField("Nope.file", s.placements);
  } catch (e) {
    refusals.push(e);
  }
  expect(refusals).toHaveLength(5);
  for (const e of refusals) {
    expect(e).toBeInstanceOf(stores.StoreRefusedError);
    expect(toServiceError(e, "/conformance.v1.Notes/Export", new Context()).code).toBe(Code.FAILED_PRECONDITION);
  }
});

it("boot refuses a stores service missing from the descriptor set", () => {
  const empty = { service: () => { throw new Error("no"); } } as never;
  const m = fromObject(manifest());
  const noFiles = { ...m, storage: null, companion: { ...m.companion!, egress: [], files: null } };
  expect(() => new Clients(empty, noFiles, { NOTES_COMPANION_ADDR: "127.0.0.1:1" })).toThrow(BootError);
  expect(() => new Clients(empty, noFiles, { NOTES_COMPANION_ADDR: "127.0.0.1:1" })).toThrow(/companion: stores: service/);
});

it("the public API exports the stores namespace", () => {
  expect(Object.keys(w.stores).sort()).toEqual(["DOMAIN", "KvAlias", "ObjectAlias", "StoreRefusedError", "isNotFound"]);
  expect(w.ObjectAlias).toBe(stores.ObjectAlias);
  expect(w.KvAlias).toBe(stores.KvAlias);
  expect(w.StoreRefusedError).toBe(stores.StoreRefusedError);
});
