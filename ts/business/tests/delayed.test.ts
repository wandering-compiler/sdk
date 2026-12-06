// Delayed events (`(w17.event_emit)` with `delay` / `deliver_at`): the
// manifest's `delivery`, the due time read from the request or response, and
// what each broker is handed — the names and bytes Go's eventbus/delayed.go,
// nats_delayed.go and redis_delayed.go use, since a Go subscriber forwards
// what this runtime schedules.

import { create, toBinary } from "@bufbuild/protobuf";
import {
  FieldDescriptorProto_Label,
  FieldDescriptorProto_Type,
  FileDescriptorProtoSchema,
  FileDescriptorSetSchema,
} from "@bufbuild/protobuf/wkt";
import { readFileSync } from "node:fs";
import { afterEach, describe, expect, it, vi } from "vitest";
import { Context } from "../src/context.ts";
import { type AnyMessage, Pool } from "../src/descriptors.ts";
import { Code, StatusError } from "../src/errors.ts";
import * as events from "../src/events.ts";
import { type Delivery, type Emit, ManifestError, fromObject, parseJSON } from "../src/manifest.ts";
import { Registry } from "../src/server.ts";
import { MANIFEST, msg, pool } from "./helpers.ts";

type Obj = Record<string, any>;

afterEach(() => vi.restoreAllMocks());

const EMPTY = new Uint8Array();

// --- the manifest ------------------------------------------------------------

function withDelivery(delivery: unknown): Obj {
  const d = parseJSON(readFileSync(MANIFEST, "utf8")) as Obj;
  d.events.emits[0].delivery = delivery;
  return d;
}

describe("manifest delivery", () => {
  it("absent: delivered at once", () => {
    const m = fromObject(withDelivery(undefined));
    expect(m.events!.emits[0]!.delivery).toBeUndefined();
    expect("delivery" in m.events!.emits[0]!).toBe(false);
  });

  it("reads each kind", () => {
    expect(fromObject(withDelivery({ kind: "delay", delay_ms: 900000 })).events!.emits[0]!.delivery).toEqual({
      kind: "delay", delayMs: 900000, source: "", path: [], offsetMs: 0,
    });
    expect(fromObject(withDelivery({ kind: "delay", source: "request", path: ["wait"] })).events!.emits[0]!.delivery).toEqual({
      kind: "delay", delayMs: 0, source: "request", path: ["wait"], offsetMs: 0,
    });
    expect(
      fromObject(withDelivery({ kind: "at", source: "response", path: ["booking", "starts_at"], offset_ms: -7200000 })).events!.emits[0]!.delivery,
    ).toEqual({ kind: "at", delayMs: 0, source: "response", path: ["booking", "starts_at"], offsetMs: -7200000 });
  });

  it.each([
    [{ kind: "later" }, /kind is "later"/],
    [{}, /kind is ""/],
    [{ kind: "at" }, /source is required/],
    [{ kind: "at", source: "header", path: ["x"] }, /source is "header"/],
    [{ kind: "at", source: "request" }, /path is required/],
    [{ kind: "delay", delay_ms: 1.5 }, /delay_ms must be an integer/],
    [{ kind: "delay", delay_ms: "15m" }, /delay_ms must be an integer/],
    [{ kind: "at", source: "request", path: ["t"], delay_ms: 5 }, /delay_ms is for kind "delay" only/],
    [{ kind: "delay", delay_ms: 5, offset_ms: 5 }, /offset_ms is for kind "at" only/],
    ["soon", /must be an object/],
  ])("refuses %j", (delivery, want) => {
    expect(() => fromObject(withDelivery(delivery))).toThrow(ManifestError);
    expect(() => fromObject(withDelivery(delivery))).toThrow(want);
  });
});

// --- the due time ------------------------------------------------------------

const msgField = (name: string, number: number, typeName: string) =>
  ({ name, number, label: FieldDescriptorProto_Label.OPTIONAL, type: FieldDescriptorProto_Type.MESSAGE, typeName, jsonName: name });

/** delayt.Booker/Book: a request with a Duration and a Booking (a Timestamp), a response with a Booking. */
function bookingPool(): Pool {
  const file = create(FileDescriptorProtoSchema, {
    name: "delayt/booking.proto",
    package: "delayt",
    syntax: "proto3",
    dependency: ["google/protobuf/timestamp.proto", "google/protobuf/duration.proto"],
    messageType: [
      { name: "Booking", field: [msgField("starts_at", 1, ".google.protobuf.Timestamp"), msgField("hold", 2, ".google.protobuf.Duration")] },
      { name: "BookRequest", field: [msgField("booking", 1, ".delayt.Booking"), msgField("wait", 2, ".google.protobuf.Duration")] },
      { name: "BookResponse", field: [msgField("booking", 1, ".delayt.Booking")] },
    ],
    service: [{ name: "Booker", method: [{ name: "Book", inputType: ".delayt.BookRequest", outputType: ".delayt.BookResponse" }] }],
  });
  const p = new Pool();
  p.addSet(toBinary(FileDescriptorSetSchema, create(FileDescriptorSetSchema, { file: [file] })));
  return p;
}

const BP = bookingPool();
const req = (init: Obj = {}) => create(BP.schema("delayt.BookRequest"), init) as AnyMessage;
const resp = (init: Obj = {}) => create(BP.schema("delayt.BookResponse"), init) as AnyMessage;
const NOW = 1_800_000_000_000;
const due = (d: Delivery | undefined, rq = req(), rs = resp()) => events.dueTime(BP, d, rq, rs, NOW);
const D = (d: Partial<Delivery>): Delivery => ({ kind: "delay", delayMs: 0, source: "", path: [], offsetMs: 0, ...d });

describe("due time", () => {
  it("no delivery: at once", () => expect(due(undefined)).toBeUndefined());

  it("a literal delay: now + delay", () => expect(due(D({ delayMs: 900000 }))).toBe(NOW + 900000));

  it("a Duration field: now + its value; unset: at once", () => {
    const d = D({ source: "request", path: ["wait"] });
    expect(due(d, req({ wait: { seconds: 90n, nanos: 250_000_000 } }))).toBe(NOW + 90_250);
    // A fraction of a millisecond rounds up: never early.
    expect(due(d, req({ wait: { seconds: 0n, nanos: 1 } }))).toBe(NOW + 1);
    expect(due(d, req())).toBeUndefined();
    // Through a message: an unset message on the way is an unset field.
    expect(due(D({ source: "response", path: ["booking", "hold"] }), req(), resp())).toBeUndefined();
    expect(due(D({ source: "response", path: ["booking", "hold"] }), req(), resp({ booking: { hold: { seconds: 5n } } }))).toBe(NOW + 5000);
  });

  it("a Timestamp field: its time plus the offset; unset: at once", () => {
    const d = D({ kind: "at", source: "response", path: ["booking", "starts_at"], offsetMs: -7_200_000 });
    const starts = 1_900_000_000n;
    expect(due(d, req(), resp({ booking: { startsAt: { seconds: starts, nanos: 0 } } }))).toBe(Number(starts) * 1000 - 7_200_000);
    expect(due(d, req(), resp({ booking: {} }))).toBeUndefined();
    expect(due(d, req(), resp())).toBeUndefined();
    expect(due({ ...d, offsetMs: 0, source: "request" }, req({ booking: { startsAt: { seconds: 10n, nanos: 1_500_000 } } }))).toBe(10_002);
  });

  it("a field of the wrong type is refused", () => {
    expect(() => due(D({ kind: "at", source: "request", path: ["wait"] }))).toThrow(/want a google.protobuf.Timestamp/);
    expect(() => due(D({ source: "request", path: ["nope"] }))).toThrow(/no field "nope"/);
  });

  it("a bad delivery path stops the boot", () => {
    const conf = (delivery: Delivery): Emit => ({
      method: "/conformance.v1.NoteService/CreateNote", channel: "notes", topic: "note.created",
      envelope: "conformance.events.Event", envelopeField: "v1_note_created", event: "conformance.v1.NoteCreated",
      fields: [], delivery,
    });
    expect(() => new events.EnvelopeBuilder(pool(), conf(D({ source: "request", path: ["text"] })))).toThrow(/is not a google.protobuf.Duration/);
    expect(() => new events.EnvelopeBuilder(pool(), conf(D({ source: "request", path: ["nope"] })))).toThrow(/has no field "nope"/);
    expect(() => new events.EnvelopeBuilder(pool(), conf(D({ delayMs: 5 })))).not.toThrow();
  });
});

// --- brokers -------------------------------------------------------------------

class FakeJS implements events.JetStreamLike {
  streams = new Map<string, events.StreamSpec>();
  api: [string, Record<string, unknown>][] = [];
  sched = new Map<string, Record<string, unknown>>();
  published: [string, Uint8Array, Record<string, string> | undefined][] = [];
  apiError: { code: number; err_code: number; description: string } | undefined;
  /** A nats-server before 2.12: it ignores the schedules setting and answers a config without it. */
  legacy = false;
  async updateStream(cfg: events.StreamSpec) {
    if (!this.streams.has(cfg.name)) throw new events.StreamMissingError("not found");
    this.streams.set(cfg.name, cfg);
  }
  async addStream(cfg: events.StreamSpec) {
    this.streams.set(cfg.name, cfg);
  }
  async apiRequest(subject: string, body: object) {
    const cfg = body as Record<string, unknown>;
    this.api.push([subject, cfg]);
    if (this.apiError) return { error: this.apiError };
    const name = cfg.name as string;
    if (subject.startsWith("$JS.API.STREAM.UPDATE.") && !this.sched.has(name)) {
      return { error: { code: 404, err_code: 10059, description: "stream not found" } };
    }
    this.sched.set(name, cfg);
    const config = { ...cfg };
    if (this.legacy) delete config.allow_msg_schedules;
    return { config };
  }
  async publish(subject: string, payload: Uint8Array, _timeoutMs: number, headers?: Record<string, string>) {
    this.published.push([subject, payload, headers]);
  }
  isClosed() {
    return false;
  }
  async close() {}
}

describe("nats", () => {
  it("schedules in the channel's schedule stream, as Go does", async () => {
    const js = new FakeJS();
    const pub = new events.NatsPublisher(js, { domain: "billing" });
    const raw = new Uint8Array([1, 2, 3]);
    // 2050-01-01T00:00:00.250Z: rounds up to the next whole second.
    const at = Date.UTC(2050, 0, 1, 0, 0, 0, 250);
    await pub.dispatchAt(new Context(), "bookings", "booking.reminder", raw, at);
    const want = {
      name: "_w17sched_bookings", subjects: ["_w17sched.bookings.>"], retention: "workqueue", discard: "old",
      allow_msg_schedules: true, allow_rollup_hdrs: true,
    };
    expect(js.api).toEqual([
      ["$JS.API.STREAM.UPDATE._w17sched_bookings", want],
      ["$JS.API.STREAM.CREATE._w17sched_bookings", want],
    ]);
    expect(js.streams.size).toBe(0); // the channel's own stream is never touched
    expect(js.published.length).toBe(1);
    const [subject, payload, headers] = js.published[0]!;
    const id = headers![events.DELAYED_ID_HEADER]!;
    expect(id).toMatch(/^[0-9a-f]{32}$/);
    expect(subject).toBe(`_w17sched.bookings.at.${id}`);
    expect(payload).toBe(raw);
    expect(headers).toEqual({
      "Nats-Schedule": "@at 2050-01-01T00:00:01Z",
      "Nats-Schedule-Target": "_w17sched.bookings.fire.booking.reminder",
      "W17-Delayed-Id": id,
      "W17-Domain": "billing",
    });
    // Once per channel; a whole second stays as it is; no domain, no stamp.
    await pub.dispatchAt(new Context(), "bookings", "t", EMPTY, Date.UTC(2050, 0, 1));
    expect(js.api.length).toBe(2);
    expect(js.published[1]![2]!["Nats-Schedule"]).toBe("@at 2050-01-01T00:00:00Z");
    const plain = new FakeJS();
    await new events.NatsPublisher(plain).dispatchAt(new Context(), "bookings", "t", EMPTY, at);
    expect("W17-Domain" in plain.published[0]![2]!).toBe(false);
    expect(js.published[0]![2]!["W17-Delayed-Id"]).not.toBe(js.published[1]![2]!["W17-Delayed-Id"]);
  });

  it("an existing schedule stream is updated, not created", async () => {
    const js = new FakeJS();
    js.sched.set("_w17sched_c", {});
    await new events.NatsPublisher(js).dispatchAt(new Context(), "c", "t", EMPTY, Date.now() + 60_000);
    expect(js.api.map(([s]) => s)).toEqual(["$JS.API.STREAM.UPDATE._w17sched_c"]);
  });

  it("an API error fails the publish", async () => {
    const js = new FakeJS();
    js.apiError = { code: 500, err_code: 10052, description: "schedules not supported" };
    await expect(new events.NatsPublisher(js).dispatchAt(new Context(), "c", "t", EMPTY, Date.now() + 60_000)).rejects.toThrow(
      /schedules not supported/,
    );
    expect(js.published).toEqual([]);
  });

  it("a server without message schedules is refused, nothing published", async () => {
    // It would keep the scheduled message for ever, never firing it.
    const js = new FakeJS();
    js.legacy = true;
    const err = await new events.NatsPublisher(js).dispatchAt(new Context(), "c", "t", EMPTY, Date.now() + 60_000).catch((e: unknown) => e);
    expect(err).toBeInstanceOf(events.NoMessageSchedulesError);
    expect(String(err)).toMatch(/2\.12/);
    expect(js.published).toEqual([]);
  });

  it("a due time already past dispatches at once", async () => {
    const js = new FakeJS();
    await new events.NatsPublisher(js).dispatchAt(new Context(), "c", "t", EMPTY, Date.now() - 1);
    expect(js.api).toEqual([]);
    expect(js.published).toEqual([["c.t", EMPTY, undefined]]);
  });

  it("names are validated", async () => {
    await expect(new events.NatsPublisher(new FakeJS()).dispatchAt(new Context(), "w17", "t", EMPTY, Date.now() + 60_000)).rejects.toThrow(
      events.InvalidChannelError,
    );
  });
});

class FakeRedis implements events.RedisLike {
  calls: unknown[][] = [];
  async xadd(...args: unknown[]) {
    this.calls.push(["xadd", ...args]);
  }
  async xtrim(...args: unknown[]) {
    this.calls.push(["xtrim", ...args]);
  }
  async zadd(...args: unknown[]) {
    this.calls.push(["zadd", ...args]);
  }
  async quit() {}
}

describe("redis", () => {
  it("adds Go's member to the delayed set, scored by the due time", async () => {
    const r = new FakeRedis();
    const now = 1_000_000_000;
    const raw = new Uint8Array([0, 10, 255]);
    await new events.RedisPublisher(r, { clock: () => now, domain: "billing" }).dispatchAt(new Context(), "audit", "row.kept", raw, now + 5000);
    expect(r.calls.length).toBe(1);
    const [op, key, score, member] = r.calls[0] as [string, string, number, Buffer];
    expect([op, key, score]).toEqual(["zadd", "_w17:delayed:{audit}", now + 5000]);
    const id = member.subarray(6, 38).toString();
    expect(id).toMatch(/^[0-9a-f]{32}$/);
    expect(member).toEqual(Buffer.concat([Buffer.from(`w17d1\n${id}\nrow.kept\nbilling\n`), Buffer.from(raw)]));
  });

  it("no domain: an empty line", async () => {
    const r = new FakeRedis();
    await new events.RedisPublisher(r, { clock: () => 0 }).dispatchAt(new Context(), "audit", "t", new Uint8Array([7]), 10);
    const member = r.calls[0]![3] as Buffer;
    expect(member.subarray(38)).toEqual(Buffer.from("\nt\n\n\x07"));
  });

  it("a due time already past dispatches at once", async () => {
    const r = new FakeRedis();
    await new events.RedisPublisher(r, { clock: () => 100, maxAgeMs: -1 }).dispatchAt(new Context(), "audit", "t", EMPTY, 100);
    expect(r.calls[0]![0]).toBe("xadd");
  });
});

// --- routing and fire --------------------------------------------------------

describe("route and fire", () => {
  const rec = () => {
    const got: [string, string, number][] = [];
    return {
      got,
      dispatch: async () => {},
      dispatchAt: async (_c: Context, ch: string, t: string, _p: Uint8Array, due: number) => void got.push([ch, t, due]),
      close: async () => {},
    };
  };

  it("the router sends a delayed event to its channel's bus", async () => {
    const nats = rec();
    const redis = rec();
    const r = new events.Router(nats, redis, ["audit"]);
    const due = Date.now() + 60_000;
    await r.dispatchAt(new Context(), "audit", "t", EMPTY, due);
    await r.dispatchAt(new Context(), "notes", "t", EMPTY, due);
    expect(redis.got).toEqual([["audit", "t", due]]);
    expect(nats.got).toEqual([["notes", "t", due]]);
    await new events.Router(nats, undefined, ["audit"]).dispatchAt(new Context(), "audit", "t", EMPTY, due);
    expect(nats.got.length).toBe(1);
  });

  it("fire holds the event; a dispatcher that cannot is reported, never delivered early", async () => {
    const pub = new events.MemoryPublisher();
    const due = Date.now() + 60_000;
    await events.fire(pub, new Context(), "notes", "t", EMPTY, "", due);
    expect(pub.delayed).toEqual([["notes", "t", EMPTY, due]]);
    expect(pub.published).toEqual([]);

    const errors = vi.spyOn(console, "error").mockImplementation(() => undefined);
    const sent: string[] = [];
    const plain: events.Dispatcher = { dispatch: async (_c, ch) => void sent.push(ch), close: async () => {} };
    await events.fire(plain, new Context(), "notes", "t", EMPTY, "/a.S/M", due);
    expect(sent).toEqual([]);
    expect(errors.mock.calls.flat().join(" ")).toMatch(/cannot hold an event until a time/);
    // Through a router too.
    await events.fire(new events.Router(plain, undefined), new Context(), "notes", "t", EMPTY, "", due);
    expect(sent).toEqual([]);
    // Due already: delivered at once by either.
    await events.fire(plain, new Context(), "notes", "t", EMPTY, "", Date.now() - 1);
    expect(sent).toEqual(["notes"]);
  });
});

// --- the emit path -------------------------------------------------------------

class Notes {
  async CreateNote(_ctx: Context, r: AnyMessage) {
    return msg("Note")({ id: 7n, text: r.text });
  }
  async CreateNotes(): Promise<AnyMessage> {
    throw new StatusError(Code.UNIMPLEMENTED, "not here");
  }
  async ListNotes(): Promise<AnyMessage> {
    throw new StatusError(Code.UNIMPLEMENTED, "not here");
  }
  async Inspect(): Promise<AnyMessage> {
    throw new StatusError(Code.UNIMPLEMENTED, "not here");
  }
  async Refuse(): Promise<AnyMessage> {
    throw new StatusError(Code.UNIMPLEMENTED, "not here");
  }
  async Sleep(): Promise<AnyMessage> {
    throw new StatusError(Code.UNIMPLEMENTED, "not here");
  }
  async TxErrors(): Promise<AnyMessage> {
    throw new StatusError(Code.UNIMPLEMENTED, "not here");
  }
  async Whoami(): Promise<AnyMessage> {
    throw new StatusError(Code.UNIMPLEMENTED, "not here");
  }
  async Echo(): Promise<AnyMessage> {
    throw new StatusError(Code.UNIMPLEMENTED, "not here");
  }
  async AttachFile(): Promise<AnyMessage> {
    throw new StatusError(Code.UNIMPLEMENTED, "not here");
  }
  // eslint-disable-next-line require-yield
  async *Relay(): AsyncGenerator<AnyMessage> {
    throw new StatusError(Code.UNIMPLEMENTED, "not here");
  }
}

describe("the emit path", () => {
  const EMIT: Emit = {
    method: "/conformance.v1.NoteService/CreateNote",
    channel: "notes",
    topic: "note.created",
    envelope: "conformance.events.Event",
    envelopeField: "v1_note_created",
    event: "conformance.v1.NoteCreated",
    fields: [{ field: "id", source: "response", path: ["id"], value: "" }],
  };

  async function call(emit: Emit) {
    const pub = new events.MemoryPublisher();
    const reg = new Registry(pool(), { emits: [emit], dispatcher: pub });
    reg.register("conformance.v1.NoteService", new Notes());
    const before = Date.now();
    await reg.self("NoteService").CreateNote(new Context(), msg("CreateNoteRequest")({ text: "x" }));
    return { pub, before, after: Date.now() };
  }

  it("an emit with a delivery is held until its due time", async () => {
    const { pub, before, after } = await call({ ...EMIT, delivery: D({ delayMs: 900_000 }) });
    expect(pub.published).toEqual([]);
    expect(pub.delayed.length).toBe(1);
    const [channel, topic, payload, dueMs] = pub.delayed[0]!;
    expect([channel, topic]).toEqual(["notes", "note.created"]);
    expect(dueMs).toBeGreaterThanOrEqual(before + 900_000);
    expect(dueMs).toBeLessThanOrEqual(after + 900_000);
    const Event = pool().message("conformance.events.Event");
    expect(Event.fromBinary(payload).payload.value.id).toBe(7n);
  });

  it("an emit without one is published at once", async () => {
    const { pub } = await call(EMIT);
    expect(pub.published.length).toBe(1);
    expect(pub.delayed).toEqual([]);
  });
});
