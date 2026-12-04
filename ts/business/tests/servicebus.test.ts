// Azure Service Bus as the durable broker of NATS-transport channels: the
// DSN that selects it, the exact message it sends (byte-identical to Go's
// eventbus.ServiceBusBus), scheduled messages for delayed events, topic
// creation, the runtime's choice — and, when W17_TEST_SERVICEBUS_DSN names an
// emulator, a real round trip (topology: go/lib/eventbus/testdata/servicebus-emulator.json).

import { afterEach, describe, expect, it, vi } from "vitest";
import { Context } from "../src/context.ts";
import * as events from "../src/events.ts";
import { load } from "../src/manifest.ts";
import { App } from "../src/runtime.ts";
import type { Env } from "../src/secrets.ts";
import { MANIFEST, PROJECT } from "./helpers.ts";

vi.mock("@sentry/node", () => ({
  init: vi.fn(),
  flush: vi.fn(async () => true),
  captureException: vi.fn(),
  captureMessage: vi.fn(),
}));

afterEach(() => vi.restoreAllMocks());

const PAYLOAD = new Uint8Array([0x0a, 0x03, 0x61, 0x62, 0x63, 0x00, 0xff]);
const AZURE = "Endpoint=sb://ns.servicebus.windows.net/;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=c2VjcmV0";
const EMULATOR = "Endpoint=sb://localhost;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;";

type Sent = { topic: string; message: events.ServiceBusMessageLike; at?: Date };

class FakeClient implements events.ServiceBusClientLike {
  readonly sent: Sent[] = [];
  readonly created: string[] = [];
  closed = false;
  sendersClosed = 0;
  fail: Error | undefined;

  createSender(topic: string): events.ServiceBusSenderLike {
    this.created.push(topic);
    return {
      sendMessages: async (message) => {
        if (this.fail) throw this.fail;
        this.sent.push({ topic, message });
      },
      scheduleMessages: async (message, at) => {
        if (this.fail) throw this.fail;
        this.sent.push({ topic, message, at });
        return [1n];
      },
      close: async () => void this.sendersClosed++,
    };
  }

  async close(): Promise<void> {
    this.closed = true;
  }
}

class FakeAdmin implements events.ServiceBusAdminLike {
  readonly existing = new Set<string>();
  readonly created: [string, events.ServiceBusTopicSpec][] = [];
  conflict = false;
  checks = 0;

  async topicExists(name: string): Promise<boolean> {
    this.checks++;
    return this.existing.has(name);
  }

  async createTopic(name: string, spec: events.ServiceBusTopicSpec): Promise<unknown> {
    if (this.conflict) throw Object.assign(new Error("exists"), { statusCode: 409, code: "MessageEntityAlreadyExistsError" });
    this.created.push([name, spec]);
    this.existing.add(name);
    return {};
  }
}

describe("service bus DSN", () => {
  it("detects a connection string, case-insensitively and trimmed", () => {
    expect(events.isServiceBusDsn(AZURE)).toBe(true);
    expect(events.isServiceBusDsn(EMULATOR)).toBe(true);
    expect(events.isServiceBusDsn("  endpoint=SB://ns.servicebus.windows.net/;SharedAccessKeyName=k;SharedAccessKey=v")).toBe(true);
    expect(events.isServiceBusDsn("ENDPOINT=sb://x")).toBe(true);
  });

  it("does not take a NATS, Redis or other DSN", () => {
    for (const dsn of ["nats://localhost:4222", "tls://nats:4222", "redis://r:6379", "rediss://r", "", "Endpoint=https://x", "sb://ns"]) {
      expect(events.isServiceBusDsn(dsn)).toBe(false);
    }
  });

  it("tells the emulator apart and redacts the key", () => {
    expect(events.isServiceBusEmulator(EMULATOR)).toBe(true);
    expect(events.isServiceBusEmulator(AZURE)).toBe(false);
    expect(events.redactServiceBus(`bad: ${AZURE}`)).not.toContain("c2VjcmV0");
    expect(events.redactServiceBus(`bad: ${AZURE}`)).toContain("SharedAccessKey=REDACTED");
  });

  it("connect refuses another DSN", async () => {
    await expect(events.ServiceBusPublisher.connect("nats://x:4222")).rejects.toThrow(/Endpoint=sb:\/\//);
  });
});

describe("ServiceBusPublisher", () => {
  it("sends the envelope to the channel's topic as Go does", async () => {
    const c = new FakeClient();
    await new events.ServiceBusPublisher(c, undefined, { domain: "billing" }).dispatch(new Context(), "orders", "order.created", PAYLOAD);
    expect(c.sent).toHaveLength(1);
    const { topic, message, at } = c.sent[0]!;
    expect(topic).toBe("orders");
    expect(at).toBeUndefined();
    expect(Buffer.isBuffer(message.body)).toBe(true);
    expect([...message.body]).toEqual([...PAYLOAD]);
    expect(message.subject).toBe("order.created");
    expect(message.applicationProperties).toEqual({ "w17-topic": "order.created", "W17-Domain": "billing" });
    expect(Object.keys(message).sort()).toEqual(["applicationProperties", "body", "subject"]); // no message id
  });

  it("stamps no domain when it has none", async () => {
    const c = new FakeClient();
    await new events.ServiceBusPublisher(c, undefined).dispatch(new Context(), "orders", "order.created", PAYLOAD);
    expect(c.sent[0]!.message.applicationProperties).toEqual({ "w17-topic": "order.created" });
  });

  it("keeps one sender per channel and closes them", async () => {
    const c = new FakeClient();
    const p = new events.ServiceBusPublisher(c, undefined);
    await p.dispatch(new Context(), "a", "t", PAYLOAD);
    await p.dispatch(new Context(), "a", "t", PAYLOAD);
    await p.dispatch(new Context(), "b", "t", PAYLOAD);
    expect(c.created).toEqual(["a", "b"]);
    await p.close();
    expect([c.closed, c.sendersClosed]).toEqual([true, 2]);
    await expect(p.dispatch(new Context(), "a", "t", PAYLOAD)).rejects.toThrow(/closed/);
  });

  it("validates channel and topic", async () => {
    const p = new events.ServiceBusPublisher(new FakeClient(), undefined);
    await expect(p.dispatch(new Context(), "w17", "t", PAYLOAD)).rejects.toBeInstanceOf(events.InvalidChannelError);
    await expect(p.dispatch(new Context(), "c", "a.>", PAYLOAD)).rejects.toBeInstanceOf(events.InvalidTopicError);
    await expect(p.dispatchAt(new Context(), "c", "", PAYLOAD, Date.now() + 60_000)).rejects.toBeInstanceOf(events.InvalidTopicError);
  });

  it("dispatchAt schedules the same message at the due time", async () => {
    const c = new FakeClient();
    const due = Date.now() + 90_000 + 123;
    await new events.ServiceBusPublisher(c, undefined, { domain: "billing" }).dispatchAt(new Context(), "bookings", "booking.remind", PAYLOAD, due);
    const { topic, message, at } = c.sent[0]!;
    expect(topic).toBe("bookings");
    expect(at?.getTime()).toBe(due); // precise, not rounded
    expect(message.subject).toBe("booking.remind");
    expect(message.applicationProperties).toEqual({ "w17-topic": "booking.remind", "W17-Domain": "billing" });
    expect([...message.body]).toEqual([...PAYLOAD]);
  });

  it("dispatchAt with a due time not after now sends at once", async () => {
    const c = new FakeClient();
    await new events.ServiceBusPublisher(c, undefined).dispatchAt(new Context(), "c", "t", PAYLOAD, Date.now() - 1);
    expect(c.sent[0]!.at).toBeUndefined();
  });

  it("is bounded by the publish timeout", async () => {
    const c = new FakeClient();
    c.createSender = () => ({ sendMessages: () => new Promise(() => undefined), scheduleMessages: async () => [], close: async () => undefined });
    await expect(new events.ServiceBusPublisher(c, undefined, { publishTimeoutMs: 30 }).dispatch(new Context(), "c", "t", PAYLOAD)).rejects.toThrow(
      /timed out/,
    );
  });

  it("reports a failure through fire, with the key redacted", async () => {
    const c = new FakeClient();
    c.fail = new Error(`unauthorized for ${AZURE}`);
    const p = new events.ServiceBusPublisher(c, undefined);
    await expect(p.dispatch(new Context(), "c", "t", PAYLOAD)).rejects.toThrow(/SharedAccessKey=REDACTED/);
    await events.fire(new events.Router(p, undefined), new Context(), "c", "t", PAYLOAD); // reported, not thrown
  });

  it("creates a missing topic once, with Go's settings", async () => {
    const c = new FakeClient();
    const a = new FakeAdmin();
    const p = new events.ServiceBusPublisher(c, a);
    await p.dispatch(new Context(), "orders", "t", PAYLOAD);
    await p.dispatchAt(new Context(), "orders", "t", PAYLOAD, Date.now() + 60_000);
    expect(a.created).toEqual([
      ["orders", { requiresDuplicateDetection: true, duplicateDetectionHistoryTimeWindow: "PT600S", defaultMessageTimeToLive: "PT604800S" }],
    ]);
    expect(a.checks).toBe(1);
    expect(c.sent).toHaveLength(2);
  });

  it("keeps an existing topic and takes a lost creation race", async () => {
    const a = new FakeAdmin();
    a.existing.add("orders");
    const c = new FakeClient();
    await new events.ServiceBusPublisher(c, a).dispatch(new Context(), "orders", "t", PAYLOAD);
    expect(a.created).toEqual([]);
    const raced = new FakeAdmin();
    raced.conflict = true;
    await new events.ServiceBusPublisher(c, raced).dispatch(new Context(), "audit", "t", PAYLOAD);
    expect(c.sent.map((s) => s.topic)).toEqual(["orders", "audit"]);
  });

  it("emulator: never calls the administration API", async () => {
    const p = await events.ServiceBusPublisher.connect(EMULATOR);
    expect(p.admin).toBeUndefined();
    await p.close();
    const q = await events.ServiceBusPublisher.connect(AZURE);
    expect(q.admin).toBeDefined();
    await q.close();
  });

  it("sits in the Router's NATS slot", async () => {
    const c = new FakeClient();
    const r = new events.Router(new events.ServiceBusPublisher(c, undefined), undefined, ["audit"]);
    await r.dispatch(new Context(), "notes", "t", PAYLOAD);
    await r.dispatch(new Context(), "audit", "t", PAYLOAD); // a Redis channel without Redis: dropped
    expect(c.sent.map((s) => s.topic)).toEqual(["notes"]);
  });
});

describe("runtime", () => {
  const env = (kw: Record<string, string>): Env => ({
    NOTES_API_TOKEN: "t0ken",
    NOTES_LISTEN_ADDR: "127.0.0.1:0",
    NOTES_STORAGE_BACKEND_ADDR: "127.0.0.1:1",
    ...kw,
  });

  it("a Service Bus DSN in the NATS env builds the Service Bus publisher", async () => {
    const app = new App(load(MANIFEST), { projectRoot: PROJECT, environ: env({ NOTES_EVENTBUS_NATS_DSN: EMULATOR }) });
    await app.boot();
    try {
      const r = app.dispatcher as events.Router;
      expect(r).toBeInstanceOf(events.Router);
      expect(r.nats).toBeInstanceOf(events.ServiceBusPublisher);
      expect((r.nats as events.ServiceBusPublisher).domain).toBe("notes");
      expect(r.redis).toBeUndefined();
    } finally {
      await app.dispatcher?.close();
    }
  });
});

const EMU_DSN = process.env.W17_TEST_SERVICEBUS_DSN ?? "";

describe.skipIf(!EMU_DSN)("service bus emulator", () => {
  it("publishes to sb-basic; app-sb-basic receives it with Go's properties", async () => {
    const { ServiceBusClient } = await import("@azure/service-bus");
    const client = new ServiceBusClient(EMU_DSN);
    const receiver = client.createReceiver("sb-basic", "app-sb-basic", { receiveMode: "receiveAndDelete" });
    const pub = await events.ServiceBusPublisher.connect(EMU_DSN, { domain: "billing", publishTimeoutMs: 30_000 });
    const marker = new Uint8Array([...PAYLOAD, ...Buffer.from(`ts-${Date.now()}-${Math.random()}`)]);
    try {
      await pub.dispatch(new Context(), "sb-basic", "order.created", marker);
      const due = Date.now() + 2000;
      await pub.dispatchAt(new Context(), "sb-basic", "order.later", marker, due);
      const got: { subject?: string; props: Record<string, unknown>; body: Buffer; at: number }[] = [];
      const deadline = Date.now() + 30_000;
      while (got.length < 2 && Date.now() < deadline) {
        for (const m of await receiver.receiveMessages(10, { maxWaitTimeInMs: 2000 })) {
          // Only this run's: an earlier run (or another language's) may have left some.
          if (!Buffer.isBuffer(m.body) || !m.body.equals(Buffer.from(marker))) continue;
          got.push({ subject: m.subject, props: { ...m.applicationProperties }, body: m.body, at: Date.now() });
        }
      }
      expect(got.map((g) => g.subject)).toEqual(["order.created", "order.later"]);
      for (const g of got) {
        expect(Buffer.isBuffer(g.body)).toBe(true);
        expect([...g.body]).toEqual([...marker]);
        expect(g.props).toEqual({ "w17-topic": g.subject, "W17-Domain": "billing" });
      }
      expect(got[1]!.at).toBeGreaterThanOrEqual(due - 1000);
    } finally {
      await pub.close();
      await receiver.close();
      await client.close();
    }
  }, 60_000);
});
