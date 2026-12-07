// The companion's SDK half: manifest format 2, the companion connection (no
// retries, no transaction or paging headers, the principal relayed), the
// egress clients and the file stores — over a real grpc-js server standing in
// for the Go companion (the conformance suite runs the real one).

import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import { BinaryWriter, WireType } from "@bufbuild/protobuf/wire";
import { Metadata as GrpcMetadata, Server, ServerCredentials } from "@grpc/grpc-js";
import { afterAll, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { CompanionConn, stripCompanionMetadata } from "../src/client.ts";
import { Context } from "../src/context.ts";
import type { AnyMessage } from "../src/descriptors.ts";
import * as egress from "../src/egress.ts";
import { Code, StatusError, encodeRpcStatus, errorInfo } from "../src/errors.ts";
import * as files from "../src/files.ts";
import { ManifestError, applyEnvLegacy, contract03, fromObject, load, parseJSON, resetEnvLegacyWarnings } from "../src/manifest.ts";
import { BootError, Clients } from "../src/runtime.ts";
import { Registry, toServiceError } from "../src/server.ts";
import * as sysevents from "../src/sysevents.ts";
import { MANIFEST, pool } from "./helpers.ts";

type Obj = Record<string, any>;

const conformance = (): Obj => parseJSON(readFileSync(MANIFEST, "utf8")) as Obj;

function errorInfoBytes(domain: string, reason: string, meta: Record<string, string> = {}): Uint8Array {
  const w = new BinaryWriter();
  w.tag(1, WireType.LengthDelimited).string(reason);
  w.tag(2, WireType.LengthDelimited).string(domain);
  for (const [k, v] of Object.entries(meta)) {
    w.tag(3, WireType.LengthDelimited).fork();
    w.tag(1, WireType.LengthDelimited).string(k);
    w.tag(2, WireType.LengthDelimited).string(v);
    w.join();
  }
  return w.finish();
}

function withInfo(code: Code, message: string, domain: string, reason: string, meta: Record<string, string> = {}): StatusError {
  const details = encodeRpcStatus({
    code,
    message,
    details: [{ typeUrl: "type.googleapis.com/google.rpc.ErrorInfo", value: errorInfoBytes(domain, reason, meta) }],
  });
  return new StatusError(code, message, details);
}

describe("manifest format 2", () => {
  it("reads the companion section", () => {
    const m = load(MANIFEST);
    const c = m.companion!;
    expect(m.format).toBe(2);
    expect([c.addressEnv, c.defaultAddress]).toEqual(["NOTES_COMPANION_ADDR", "notes-business-companion:50051"]);
    expect(c.egress).toEqual([{ client: "echo", service: "clients.echo.EchoApi", dsnEnv: "W17_CLIENT_ECHO_DSN" }]);
    expect(c.files!.service).toBe(files.SERVICE);
    expect(c.files!.connections.map((x) => [x.name, x.writable])).toEqual([["notes-files", true], ["notes-media", false]]);
    expect(c.files!.placements).toEqual([
      {
        field: "conformance.v1.NoteFile.file",
        name: "NoteFileFile",
        connection: "notes-files",
        bucketPath: "/note-files",
        expectedObjects: 100000n,
        maxPerBucket: 100,
        maxSizeBytes: 262144n,
      },
    ]);
    expect("companion" in m.extra).toBe(false);
  });

  it("reads a 64-bit count exactly", () => {
    const src = readFileSync(MANIFEST, "utf8").replace('"expected_objects": 100000', '"expected_objects": 18446744073709551615');
    const m = fromObject(parseJSON(src) as Obj);
    expect(m.companion!.files!.placements[0]!.expectedObjects).toBe(18446744073709551615n);
  });

  it("refuses what it does not read", () => {
    let d = conformance();
    delete d.requires;
    d.format = 3;
    expect(() => fromObject(d)).toThrow(/format 3 is a newer manifest schema .*reads formats 1 and 2/);
    d.format = 1;
    expect(() => fromObject(d)).toThrow(/format 1 has no companion section/);
    d.companion = null;
    expect(fromObject(d).companion).toBeNull();
    d = conformance();
    d.companion.files.placements[0].connection = "nope";
    expect(() => fromObject(d)).toThrow(/not in companion.files.connections/);
    d = conformance();
    delete d.companion.egress[0].dsn_env;
    expect(() => fromObject(d)).toThrow(ManifestError);
  });

  it("reads requires", () => {
    const d = conformance();
    delete d.requires;
    expect(fromObject(d).requires).toEqual([]);
    d.requires = null;
    expect(fromObject(d).requires).toEqual([]);
    d.requires = ["companion"];
    expect(fromObject(d).requires).toEqual(["companion"]);
    expect("requires" in fromObject(d).extra).toBe(false);
    const bad: [unknown, RegExp][] = [
      [["telepathy"], /requires "telepathy", which this SDK does not have — install the @w17\/business release/],
      ["companion", /requires must be a list/],
      [[""], /requires must be a list/],
      [[1], /requires must be a list/],
      [["companion", "companion"], /companion is listed twice/],
    ];
    for (const [v, want] of bad) {
      d.requires = v;
      expect(() => fromObject(d)).toThrow(want);
    }
    d.requires = ["companion"];
    d.companion = null;
    expect(() => fromObject(d)).toThrow('manifest: requires "companion" but has no companion section');
  });

  it("contract03 tells a manifest codegen 0.3 wrote", () => {
    const d = conformance();
    delete d.requires;
    expect(contract03(fromObject(d))).toBe(false); // 0.2: format 2 only with a companion, no requires
    expect(contract03(fromObject({ ...d, requires: ["companion"] }))).toBe(true);
    expect(contract03(fromObject({ ...d, env_legacy: [{ env: "A_B", legacy: ["C"] }] }))).toBe(true);
    // 0.3 writes format 2 with no companion; 0.2 never did.
    expect(contract03(fromObject({ ...d, companion: null }))).toBe(true);
    expect(contract03(fromObject({ ...d, companion: null, format: 1 }))).toBe(false);
  });

  it("reads env_legacy", () => {
    const d = conformance();
    expect(fromObject(d).envLegacy).toEqual([]);
    d.env_legacy = [{ env: "NOTES_BUSINESS_LISTEN_ADDR", legacy: ["NOTES_LISTEN_ADDR"] }];
    expect(fromObject(d).envLegacy).toEqual([{ env: "NOTES_BUSINESS_LISTEN_ADDR", legacy: ["NOTES_LISTEN_ADDR"] }]);
    expect("env_legacy" in fromObject(d).extra).toBe(false);
    const bad: [unknown, RegExp][] = [
      [{}, /env_legacy must be a list/],
      [["X"], /env_legacy\[\] must be an object/],
      [[{ legacy: ["A"] }], /env_legacy\[\]\.env must be a variable name/],
      [[{ env: "", legacy: ["A"] }], /env_legacy\[\]\.env must be a variable name/],
      [[{ env: "N", legacy: "A" }], /env_legacy\[\]\.legacy of N must be a list/],
      [[{ env: "N" }], /env_legacy\[\]\.legacy of N must be a list/],
      [[{ env: "N", legacy: [""] }], /env_legacy\[\]\.legacy of N must be a list/],
      [[{ env: "N", legacy: ["A"] }, { env: "N", legacy: ["B"] }], /N is listed twice/],
    ];
    for (const [v, want] of bad) {
      d.env_legacy = v;
      expect(() => fromObject(d)).toThrow(want);
    }
  });

  it("applyEnvLegacy fills the new names from the 0.2 ones, saying so once", () => {
    resetEnvLegacyWarnings();
    const spy = vi.spyOn(console, "error").mockImplementation(() => {});
    try {
      const m = {
        envLegacy: [
          { env: "NEW_A", legacy: ["OLD_A1", "OLD_A2"] },
          { env: "NEW_B", legacy: ["OLD_B"] },
          { env: "NEW_C", legacy: ["OLD_C"] },
        ],
      };
      for (let i = 0; i < 2; i++) {
        // a second environment like it: each warning once per process
        const env: Record<string, string | undefined> = { OLD_A1: "", OLD_A2: "a2", NEW_B: "b", OLD_B: "old-b" };
        applyEnvLegacy(m, env);
        expect([env.NEW_A, env.NEW_B, "NEW_C" in env]).toEqual(["a2", "b", false]);
      }
      const msgs = spy.mock.calls.map((c) => String(c[0]).replace(/^.* w17_business: /, ""));
      expect(msgs).toEqual([
        "env: OLD_A2 is the 0.2 name of NEW_A — rename it to NEW_A (w17 0.4 reads only NEW_A)",
        "env: OLD_B is ignored: it is the 0.2 name of NEW_B, which is set — remove OLD_B",
      ]);
      // The process environment by default.
      process.env.OLD_C = "c";
      delete process.env.NEW_C;
      applyEnvLegacy(m);
      expect(process.env.NEW_C).toBe("c");
    } finally {
      delete process.env.OLD_C;
      delete process.env.NEW_C;
      spy.mockRestore();
    }
  });

  it("refuses what the Go companion refuses", () => {
    const refused = (edit: (c: Obj) => void, want: RegExp) => {
      const d = conformance();
      edit(d.companion);
      expect(() => fromObject(d)).toThrow(want);
    };
    refused((c) => {
      for (const k of Object.keys(c)) delete c[k];
    }, /companion\.address_env is required/);
    refused((c) => {
      c.address_env = "";
    }, /companion\.address_env is required/);
    refused((c) => {
      c.files.placements.push({ ...c.files.placements[0] });
    }, /companion\.files\.placements: conformance\.v1\.NoteFile\.file is listed twice/);
    refused((c) => {
      c.egress.push({ ...c.egress[0] });
    }, /companion\.egress: client echo is listed twice/);
    refused((c) => {
      c.egress.push({ ...c.egress[0], client: "echo2", dsn_env: "W17_CLIENT_ECHO2_DSN" });
    }, /companion\.egress: service clients\.echo\.EchoApi is listed twice/);
    for (const bad of ["false", "true", 0, 1, []]) {
      refused((c) => {
        c.files.connections[0].writable = bad;
      }, /companion\.files\.connections\[\]\.writable must be true or false/);
    }
    // Absent or null is false; a JSON bool is read as it is.
    const d = conformance();
    d.companion.files.connections[0].writable = null;
    delete d.companion.files.connections[1].writable;
    expect(fromObject(d).companion!.files!.connections.map((c) => c.writable)).toEqual([false, false]);

    refused((c) => {
      c.files.service = "w17.common.files.W17Files ";
    }, /the companion serves w17\.common\.files\.W17Files/);
    refused((c) => {
      c.ADDRESS_ENV = c.address_env;
    }, /key "ADDRESS_ENV" is not "address_env"/);
    // Go's encoding/json folds U+017F (long s) to s and U+212A (Kelvin) to k.
    refused((c) => {
      c.egress[0]["ſervice"] = "x";
    }, /key "ſervice" is not "service"/);
    refused((c) => {
      c.files.placements[0]["bucKet_path"] = "/x";
    }, /key "bucKet_path" is not "bucket_path"/);
  });

  // Every field refuses a value of another JSON type, and an integer one
  // anything but an integer in its Go type's range — the set the Go
  // companion's TestLoadRefusals carries (bizcompanion decodes into typed
  // structs).
  const STRINGS: [string[], string[]][] = [
    [[], ["address_env", "default_address"]],
    [["egress", "0"], ["client", "service", "dsn_env"]],
    [["files"], ["service"]],
    [["files", "connections", "0"], ["name", "root_env", "default_root"]],
    [["files", "placements", "0"], ["field", "name", "connection", "bucket_path"]],
  ];
  const P = ["files", "placements", "0"];
  const BAD: [string[], string, unknown, RegExp][] = [
    ...STRINGS.flatMap(([where, fs]) =>
      fs.flatMap((f) => [5, true, [], {}].map((bad): [string[], string, unknown, RegExp] => [where, f, bad, /must be a string/])),
    ),
    ...["false", 0, []].map((bad): [string[], string, unknown, RegExp] => [
      ["files", "connections", "0"],
      "writable",
      bad,
      /must be true or false/,
    ]),
    ...["expected_objects", "max_size_bytes"].flatMap((f) =>
      [-1, -0, "100", 1.5, true, 18446744073709551616n, 2 ** 64].map((bad): [string[], string, unknown, RegExp] => [
        P,
        f,
        bad,
        /must be an integer from 0 to 18446744073709551615/,
      ]),
    ),
    ...[-1, -0, 2 ** 32, 2 ** 33, "1"].map((bad): [string[], string, unknown, RegExp] => [
      P,
      "max_per_bucket",
      bad,
      /must be an integer from 0 to 4294967295/,
    ]),
    [[], "egress", {}, /companion\.egress must be a list/],
    [[], "egress", ["echo"], /companion\.egress\[\] must be an object/],
    [[], "egress", [null], /companion\.egress\[\]\.client is required/],
    [[], "files", [], /companion\.files must be an object/],
    [["files"], "connections", {}, /companion\.files\.connections must be a list/],
    [["files"], "connections", [null], /companion\.files\.connections\[\]\.name is required/],
    [["files"], "placements", "x", /companion\.files\.placements must be a list/],
    [["files"], "placements", [null], /companion\.files\.placements\[\]\.field is required/],
  ];
  it.each(BAD)("refuses %s.%s = %s as the Go companion does", (where, key, bad, want) => {
    const d = conformance();
    let at: Obj = d.companion;
    for (const step of where) at = at[step];
    at[key] = bad;
    expect(() => fromObject(d)).toThrow(want);
  });

  it("refuses a companion section that is not an object", () => {
    const d = conformance();
    d.companion = "egress";
    expect(() => fromObject(d)).toThrow(/companion must be an object/);
  });

  it.each(["-0", "1.0", "1e2", "100.00", "18446744073709551616", "-1"])(
    "reads only an integer literal into an integer field (%s)",
    (literal) => {
      // As Go's encoding/json: -0, 1.0 and 1e2 are not unsigned integers.
      const src = readFileSync(MANIFEST, "utf8").replace('"max_size_bytes": 262144', `"max_size_bytes": ${literal}`);
      expect(src).toContain(literal);
      expect(() => fromObject(parseJSON(src) as Obj)).toThrow(/max_size_bytes must be an integer/);
    },
  );

  it("reads the section as the Go companion does", () => {
    // A key's last occurrence wins (the Go companion reads it so too), null
    // is a field's zero value, an unknown key is ignored.
    const src = readFileSync(MANIFEST, "utf8").replace(
      '"companion": {',
      '"companion": {"address_env": 5, "egress": {}, "files": {"service": 1},',
    );
    let c = fromObject(parseJSON(src) as Obj).companion!;
    expect([c.addressEnv, c.egress.length, c.files!.service]).toEqual(["NOTES_COMPANION_ADDR", 1, files.SERVICE]);
    const d = conformance();
    d.companion.default_address = null;
    d.companion.Unknown = 5;
    Object.assign(d.companion.files.connections[0], { default_root: null, writable: null });
    const p = d.companion.files.placements[0];
    for (const k of ["name", "bucket_path", "expected_objects", "max_per_bucket", "max_size_bytes"]) p[k] = null;
    c = fromObject(d).companion!;
    expect([c.defaultAddress, c.files!.connections[0]!.defaultRoot]).toEqual(["", ""]);
    expect(c.files!.placements[0]).toEqual({
      field: "conformance.v1.NoteFile.file",
      name: "",
      connection: "notes-files",
      bucketPath: "",
      expectedObjects: 0n,
      maxPerBucket: 0,
      maxSizeBytes: 0n,
    });
    d.companion.egress = null;
    d.companion.files = null;
    c = fromObject(d).companion!;
    expect([c.egress, c.files]).toEqual([[], null]);
  });
});

describe("ErrorInfo", () => {
  it("is decoded by hand from the status details", () => {
    const e = withInfo(Code.NOT_FOUND, "echo: upstream answered HTTP 404", "echo", "UPSTREAM_HTTP_404", { http_status: "404", attempts: "1" });
    expect(egress.errorInfo(e)).toEqual({ domain: "echo", reason: "UPSTREAM_HTTP_404", metadata: { http_status: "404", attempts: "1" } });
    expect(egress.upstreamStatus(e)).toBe(404);
    expect(egress.upstreamStatus(withInfo(Code.UNAVAILABLE, "echo: unreachable", "echo", "UPSTREAM_UNREACHABLE"))).toBeUndefined();
    expect(egress.upstreamStatus(new Error("not a status"))).toBeUndefined();
    expect(errorInfo(new StatusError(Code.NOT_FOUND, "no details"))).toBeUndefined();
    expect(errorInfo(new Error("not a status"))).toBeUndefined();
    expect(errorInfo(undefined)).toBeUndefined();
    const broken = encodeRpcStatus({ code: 13, message: "x", details: [{ typeUrl: "type.googleapis.com/google.rpc.ErrorInfo", value: new Uint8Array([0x0a, 0xff]) }] });
    expect(errorInfo(new StatusError(Code.INTERNAL, "x", broken))).toBeUndefined();
  });

  it("isNotFound is the files reason only", () => {
    expect(files.isNotFound(withInfo(Code.NOT_FOUND, "x", files.DOMAIN, "FILE_NOT_FOUND", { connection: "c" }))).toBe(true);
    expect(files.isNotFound(withInfo(Code.NOT_FOUND, "x", "echo", "UPSTREAM_HTTP_404"))).toBe(false);
    expect(files.isNotFound(new StatusError(Code.NOT_FOUND, "x"))).toBe(false);
    expect(files.isNotFound(new RangeError("x"))).toBe(false);
  });
});

it("the companion metadata loses the transaction and paging headers", () => {
  const md = new GrpcMetadata();
  for (const [k, v] of [
    ["x-w17-user", "u"],
    ["w17-tx-id", "t"],
    ["w17-conn-id", "c"],
    ["x-w17-paging-limit", "2"],
    ["w17-language", "cs"],
  ] as const) md.add(k, v);
  md.add("x-w17-paging-boundaries-bin", Buffer.from("b"));
  expect(Object.keys(stripCompanionMetadata(md).getMap()).sort()).toEqual(["w17-language", "x-w17-user"]);
});

/** The Go companion's behaviour, as far as the SDK can see it. */
class FakeCompanion {
  calls: [string, Context][] = [];
  objects = new Map<string, Uint8Array>();
  putChunks: number[] = [];
  /** The size of every end marker a Put sent. */
  putEnds: bigint[] = [];
  unavailable = 0;
  n = 0;
  M = (name: string, init: Record<string, unknown> = {}) => pool().message(name)(init);

  async GetEcho(ctx: Context, req: AnyMessage): Promise<AnyMessage> {
    this.calls.push(["GetEcho", ctx]);
    if (this.unavailable) {
      this.unavailable--;
      throw withInfo(Code.UNAVAILABLE, "echo: upstream answered HTTP 503", "echo", "UPSTREAM_HTTP_503");
    }
    if (req.id === "missing") throw withInfo(Code.NOT_FOUND, "echo: upstream answered HTTP 404", "echo", "UPSTREAM_HTTP_404", { http_status: "404" });
    return this.M("clients.echo.Echo", { id: req.id, message: `echo ${req.id}` });
  }

  #notFound(conn: string): StatusError {
    return withInfo(Code.NOT_FOUND, "w17.files: no stored file", files.DOMAIN, "FILE_NOT_FOUND", { connection: conn });
  }

  async Put(ctx: Context, reqs: AsyncIterable<AnyMessage>): Promise<AnyMessage> {
    this.calls.push(["Put", ctx]);
    let field = "";
    let ended = false;
    const parts: Uint8Array[] = [];
    for await (const r of reqs) {
      if (r.part.case === "header") field = r.part.value.field;
      else if (r.part.case === "end") {
        this.putEnds.push(r.part.value.size);
        ended = r.part.value.size === BigInt(Buffer.concat(parts).length);
      } else {
        this.putChunks.push(r.part.value.length);
        parts.push(r.part.value);
      }
    }
    const body = Buffer.concat(parts);
    if (body.length > 262144) {
      throw withInfo(Code.INVALID_ARGUMENT, "w17.files: too large", files.DOMAIN, "FILE_TOO_LARGE", { field, limit_bytes: "262144" });
    }
    // As kvfsgrpc: only the end marker commits.
    if (!ended) throw withInfo(Code.INVALID_ARGUMENT, "w17.files: no end marker", files.DOMAIN, "BAD_REQUEST");
    this.n++;
    const handle = `note-files/${createHash("sha256").update(body).digest("hex")}-${this.n.toString(16).padStart(32, "0")}`;
    this.objects.set(handle, body);
    return this.M("w17.common.files.PutResponse", { handle });
  }

  async *Open(ctx: Context, req: AnyMessage): AsyncGenerator<AnyMessage> {
    this.calls.push(["Open", ctx]);
    const body = this.objects.get(req.handle);
    if (body === undefined) throw this.#notFound(req.connection);
    for (let i = 0; i < body.length; i += 64 << 10) yield this.M("w17.common.files.OpenResponse", { chunk: body.subarray(i, i + (64 << 10)) });
  }

  async Stat(ctx: Context, req: AnyMessage): Promise<AnyMessage> {
    this.calls.push(["Stat", ctx]);
    const body = this.objects.get(req.handle);
    if (body === undefined) throw this.#notFound(req.connection);
    return this.M("w17.common.files.StatResponse", { size: BigInt(body.length), modTime: { seconds: 1_700_000_000n, nanos: 123_456_789 } });
  }

  async Delete(ctx: Context, req: AnyMessage): Promise<AnyMessage> {
    this.calls.push(["Delete", ctx]);
    this.objects.delete(req.handle);
    return this.M("w17.common.files.DeleteResponse");
  }
}

describe("over the wire", () => {
  let fake: FakeCompanion;
  let clients: Clients;
  let server: Server;

  beforeAll(async () => {
    const p = pool();
    fake = new FakeCompanion();
    const reg = new Registry(p);
    reg.register("clients.echo.EchoApi", fake);
    reg.register(files.SERVICE, fake);
    server = new Server();
    reg.addTo(server);
    const port = await new Promise<number>((res, rej) =>
      server.bindAsync("127.0.0.1:0", ServerCredentials.createInsecure(), (e, n) => (e ? rej(e) : res(n))),
    );
    clients = new Clients(p, load(MANIFEST), { NOTES_COMPANION_ADDR: `127.0.0.1:${port}`, NOTES_STORAGE_BACKEND_ADDR: "127.0.0.1:1" });
  });

  afterAll(async () => {
    clients.close();
    await new Promise<void>((r) => server.tryShutdown(() => r()));
  });

  beforeEach(() => {
    fake.calls = [];
    fake.putChunks = [];
  });

  const principalB64 = () => Buffer.from(pool().message("conformance.v1.AuthResp").toBinary(pool().message("conformance.v1.AuthResp")({ userId: "u-1" }))).toString("base64");
  const getEcho = (id: string) => pool().message("clients.echo.GetEchoRequest")({ id });

  it("an egress call relays the principal and nothing transactional", async () => {
    const ctx = new Context({
      incoming: { "x-w17-user": principalB64(), "w17-label-tenant": "t-1" },
      outgoing: { "w17-tx-id": "tx-9", "w17-conn-id": "c-9", "x-w17-paging-limit": "5", "w17-language": "cs" },
    }).withTimeout(5000);
    const echo = clients.egress("echo");
    expect(clients.egress("clients.echo.EchoApi")).toBe(echo);
    const reply = await echo.GetEcho(ctx, getEcho("42"));
    expect(reply.message).toBe("echo 42");
    const [method, seen] = fake.calls.at(-1)!;
    expect(method).toBe("GetEcho");
    expect(seen.incoming.first("x-w17-user")).toBe(principalB64());
    expect(seen.incoming.first("w17-label-tenant")).toBe("t-1");
    expect(seen.incoming.first("w17-language")).toBe("cs");
    for (const k of ["w17-tx-id", "w17-conn-id", "x-w17-paging-limit"]) expect(seen.incoming.first(k)).toBeUndefined();
    const rem = seen.timeRemaining();
    expect(rem !== undefined && rem > 0 && rem <= 5000).toBe(true);
  });

  it("egress errors pass through with their ErrorInfo", async () => {
    const e = await clients.egress("echo").GetEcho(new Context(), getEcho("missing")).catch((x: unknown) => x);
    expect(e).toBeInstanceOf(StatusError);
    expect((e as StatusError).code).toBe(Code.NOT_FOUND);
    expect(egress.errorInfo(e)).toEqual({ domain: "echo", reason: "UPSTREAM_HTTP_404", metadata: { http_status: "404" } });
  });

  it("the companion connection does not retry", async () => {
    fake.unavailable = 1;
    const e = await clients.egress("echo").GetEcho(new Context(), getEcho("1")).catch((x: unknown) => x);
    expect((e as StatusError).code).toBe(Code.UNAVAILABLE);
    expect(fake.calls.map((c) => c[0])).toEqual(["GetEcho"]);
  });

  it("a done context is refused before sending", async () => {
    const e = await clients.egress("echo").GetEcho(new Context().withTimeout(0), getEcho("1")).catch((x: unknown) => x);
    expect((e as StatusError).code).toBe(Code.DEADLINE_EXCEEDED);
    expect(fake.calls).toEqual([]);
  });

  it("unknown names are refused naming the known ones", () => {
    expect(() => clients.egress("nope")).toThrow(/have: echo/);
    expect(() => clients.store("nope")).toThrow(/have: notes-files, notes-media/);
  });

  it("a file round trip", async () => {
    const store = clients.store("notes-files");
    expect([store.name, store.writable]).toEqual(["notes-files", true]);
    const body = new Uint8Array(200 << 10).map((_, i) => i % 251);
    const ctx = new Context({ outgoing: { "w17-tx-id": "tx-1" } });
    fake.putEnds = [];
    const handle = await store.put(ctx, "conformance.v1.NoteFile.file", body);
    expect(fake.putChunks).toEqual([64 << 10, 64 << 10, 64 << 10, 8 << 10]);
    expect(fake.putEnds).toEqual([BigInt(200 << 10)]); // the end marker, last, with the body's size
    expect(handle.startsWith("note-files/" + createHash("sha256").update(body).digest("hex"))).toBe(true);
    const info = await store.stat(ctx, handle);
    expect(info.size).toBe(BigInt(body.length));
    expect(info.modTime.getTime()).toBe(1_700_000_000_123);
    expect(Buffer.compare(await store.read(ctx, handle), body)).toBe(0);
    const chunks: Uint8Array[] = [];
    for await (const c of store.open(ctx, handle)) chunks.push(c);
    expect(chunks.length).toBe(4);
    await store.delete(ctx, handle);
    const e1 = await store.read(ctx, handle).catch((x: unknown) => x);
    expect(files.isNotFound(e1)).toBe(true);
    const e2 = await store.stat(ctx, handle).catch((x: unknown) => x);
    expect(files.isNotFound(e2)).toBe(true);
    for (const [, seen] of fake.calls) expect(seen.incoming.first("w17-tx-id")).toBeUndefined();
  });

  it("put bodies are re-chunked", async () => {
    const store = clients.store("notes-files");
    const parts = () => [new Uint8Array(100_000).fill(97), Buffer.alloc(30_000, 98), new Uint8Array(10).fill(99)];
    async function* aparts() {
      for (const p of parts()) yield p;
    }
    const want = Buffer.concat(parts());
    for (const body of [parts(), aparts()]) {
      fake.putChunks = [];
      const handle = await store.put(new Context(), "NoteFile.file", body);
      expect(fake.putChunks).toEqual([64 << 10, 130_010 - (64 << 10)]);
      expect(Buffer.compare(await store.read(new Context(), handle), want)).toBe(0);
    }
    fake.putChunks = [];
    fake.putEnds = [];
    const handle = await store.put(new Context(), "NoteFile.file", new Uint8Array());
    expect(fake.putChunks).toEqual([]);
    expect(fake.putEnds).toEqual([0n]);
    expect((await store.read(new Context(), handle)).length).toBe(0);
  });

  it("companion calls are outbound calls of the system events", async () => {
    const sink = new sysevents.MemorySink();
    const rec = new sysevents.Recorder({ service: "notes-business", origin: "business", batchWaitMs: 10 }, sink);
    const restore = sysevents.setProcess(rec);
    let call: sysevents.Admitted;
    try {
      call = await rec.admit("/conformance.v1.NoteService/Echo", new Context());
      const ctx = sysevents.withTrace(new Context(), call.trace);
      await clients.egress("echo").GetEcho(ctx, getEcho("7"));
      await expect(clients.egress("echo").GetEcho(ctx, getEcho("missing"))).rejects.toThrow(StatusError);
      const store = clients.store("notes-files");
      const handle = await store.put(ctx, "conformance.v1.NoteFile.file", new Uint8Array([1, 2, 3]));
      expect([...(await store.read(ctx, handle))]).toEqual([1, 2, 3]);
    } finally {
      restore();
    }
    await rec.close(1000);
    const evs = sink.batches
      .flatMap((b) => pool().message("w17.sysevents.SystemEvents").fromBinary(b).events as AnyMessage[])
      .filter((e) => e.kind === sysevents.KIND_CLIENT);
    expect(evs.map((e) => [e.outbound.peer, e.outbound.name, e.code])).toEqual([
      ["echo", "echo GetEcho", 0],
      ["echo", "echo GetEcho", Code.NOT_FOUND],
      ["notes-files", "notes-files Put", 0],
      ["notes-files", "notes-files Open", 0],
    ]);
    expect(evs[1]!.outbound.httpStatus).toBe(404);
    expect(evs[1]!.error).toBe("echo: upstream answered HTTP 404");
    const hex = (b: Uint8Array) => Buffer.from(b).toString("hex");
    for (const e of evs) {
      expect(hex(e.traceId)).toBe(hex(call.trace.traceId));
      expect(hex(e.parentSpanId)).toBe(hex(call.trace.spanId));
      expect(e.outbound.attempts).toBe(1);
      expect(e.outbound.attributes["rpc.method"]).toMatch(/^\//);
    }
    // The companion saw each outbound call's own span as the parent.
    expect(fake.calls.slice(-4).map(([, c]) => c.incoming.first("traceparent"))).toEqual(
      evs.map((e) => `00-${hex(e.traceId)}-${hex(e.spanId)}-01`),
    );
  });

  it("put refusals", async () => {
    const store = clients.store("notes-files");
    const e = await store.put(new Context(), "NoteFile.file", new Uint8Array(262144 + 1)).catch((x: unknown) => x);
    expect((e as StatusError).code).toBe(Code.INVALID_ARGUMENT);
    expect(errorInfo(e)?.reason).toBe("FILE_TOO_LARGE");
    await expect(store.put(new Context(), "Nope.file", new Uint8Array(1))).rejects.toThrow(/not a field this tier writes files for/);
    const media = clients.store("notes-media");
    expect(media.writable).toBe(false);
    await expect(media.put(new Context(), "NoteFile.file", new Uint8Array(1))).rejects.toThrow(/stored on notes-files, not on notes-media/);
    const n = fake.calls.length;
    await expect(media.delete(new Context(), "any")).rejects.toThrow(/notes-media/);
    expect(fake.calls.length).toBe(n);
    await expect(store.put(new Context(), "NoteFile.file", "text" as never)).rejects.toThrow(TypeError);
    function* broken(): Generator<Uint8Array> {
      yield new Uint8Array(1);
      throw new Error("the author's file is gone");
    }
    const stored = fake.objects.size;
    fake.putEnds = [];
    await expect(store.put(new Context(), "NoteFile.file", broken())).rejects.toThrow(/the author's file is gone/);
    await new Promise((r) => setTimeout(r, 100));
    // A failed body never sends the end marker, so the companion stores nothing.
    expect(fake.putEnds).toEqual([]);
    expect(fake.objects.size).toBe(stored);
  });
});

it("a short field name must be unambiguous", () => {
  const ps = load(MANIFEST).companion!.files!.placements;
  const other = { ...ps[0]!, field: "other.v1.NoteFile.file" };
  expect(files.resolveField("NoteFile.file", ps).field).toBe("conformance.v1.NoteFile.file");
  expect(() => files.resolveField("NoteFile.file", [...ps, other])).toThrow(/ambiguous/);
  expect(() => files.resolveField("file", ps)).toThrow(files.FileRefusedError);
});

it("boot refusals", () => {
  const p = pool();
  let d = conformance();
  d.companion.egress[0].service = "clients.nope.NopeApi";
  expect(() => new Clients(p, fromObject(d), { NOTES_COMPANION_ADDR: "127.0.0.1:1" })).toThrow(BootError);
  d = conformance();
  d.companion.default_address = "";
  expect(() => new Clients(p, fromObject(d), {})).toThrow(/NOTES_COMPANION_ADDR is not set/);
  expect(() => new Clients(p, load(MANIFEST), { NOTES_COMPANION_ADDR: "nowhere" })).toThrow(/has no port/);
  const c = new Clients(p, load(MANIFEST), {});
  expect(c.egress("echo").conn).toBeInstanceOf(CompanionConn);
  expect(c.egress("echo").conn.addr).toBe("notes-business-companion:50051");
  c.close();
});

it("a refused file call answers FAILED_PRECONDITION, not a panic", async () => {
  // The SDK refuses before any call (an unknown field, a field stored on
  // another connection, a write to a connection the gateway writes). A
  // handler that lets the refusal through answers FAILED_PRECONDITION, as the
  // Rust tier (files::Error::Refused) and the companion (D18.2) do.
  const m = load(MANIFEST);
  const ps = m.companion!.files!.placements;
  const refusals: unknown[] = [];
  try {
    files.resolveField("Nope.file", ps);
  } catch (e) {
    refusals.push(e);
  }
  const conns = m.companion!.files!.connections;
  const media = new files.FileStore(undefined as never, conns.find((c) => !c.writable)!, ps);
  for (const p of [media.put(new Context(), "NoteFile.file", new Uint8Array(1)), media.delete(new Context(), "any")]) {
    try {
      await p;
    } catch (e) {
      refusals.push(e);
    }
  }
  expect(refusals).toHaveLength(3);
  for (const e of refusals) {
    expect(toServiceError(e, "/conformance.v1.Notes/Export", new Context()).code).toBe(Code.FAILED_PRECONDITION);
  }
});
