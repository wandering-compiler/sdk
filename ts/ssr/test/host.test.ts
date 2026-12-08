import { afterEach, describe, expect, it } from "vitest";
import { hasHost, hostFetch, renderSignal, type HostResponse, type W17Host } from "../src/host";

interface Call {
  method: string;
  url: string;
  headers: Record<string, string>;
  body: string | null;
}

type G = { __w17_host?: W17Host; __w17_render_signal?: AbortSignal };
const g = globalThis as unknown as G;

function stubHost(answer: (c: Call) => HostResponse | Promise<HostResponse> = () => ({ status: 200, headers: {}, body: "" })): Call[] {
  const calls: Call[] = [];
  g.__w17_host = {
    fetch(method, url, headers, body) {
      const c = { method, url, headers, body };
      calls.push(c);
      return Promise.resolve(answer(c));
    },
  };
  return calls;
}

afterEach(() => {
  delete g.__w17_host;
  delete g.__w17_render_signal;
});

describe("hostFetch", () => {
  // Break-proof: a render is anonymous. Whatever the app's client puts on a
  // request (a bearer token, a DPoP proof, a cookie, the client header, a
  // forwarded address), only Accept, Content-Type and Accept-Language reach
  // the host.
  it("never sends a credential to the host, only Accept, Content-Type and Accept-Language", async () => {
    const calls = stubHost();
    const forbidden = {
      Authorization: "Bearer secret",
      DPoP: "proof",
      Cookie: "__Host-session=1",
      "W17-Client": "web",
      "X-Forwarded-For": "203.0.113.9",
      "X-Api-Key": "k",
    };
    const allowed = { Accept: "application/json", "Content-Type": "application/json", "Accept-Language": "cs" };
    await hostFetch("/api/v1/a", { headers: { ...forbidden, ...allowed } });
    await hostFetch("/api/v1/b", { headers: new Headers({ ...forbidden, ...allowed }) });
    await hostFetch("/api/v1/c", { headers: Object.entries({ ...forbidden, ...allowed }) });
    await hostFetch({ url: "/api/v1/d", headers: forbidden }, { headers: allowed });
    const want = { accept: "application/json", "content-type": "application/json", "accept-language": "cs" };
    expect(calls.map((c) => c.headers)).toEqual([want, want, want, want]);
  });

  it("passes the method, a relative URL as it is, and a string body", async () => {
    const calls = stubHost();
    await hostFetch("/api/v1/widgets?page=1");
    await hostFetch(new URL("https://example.test/api/x"), { method: "head" });
    await hostFetch("/api/v1/q", { method: "POST", body: '{"a":1}' });
    expect(calls.map((c) => [c.method, c.url, c.body])).toEqual([
      ["GET", "/api/v1/widgets?page=1", null],
      ["HEAD", "https://example.test/api/x", null],
      ["POST", "/api/v1/q", '{"a":1}'],
    ]);
    await expect(hostFetch("/api/v1/q", { method: "POST", body: new Uint8Array([1]) })).rejects.toThrow(/string body/);
  });

  it("answers a Response-like object whose body methods settle at once", async () => {
    stubHost(() => ({ status: 404, headers: { "Content-Type": "application/json" }, body: '{"code":"NOT_FOUND"}' }));
    const r = await hostFetch("/api/v1/missing");
    expect([r.ok, r.status, r.url, r.redirected, r.type]).toEqual([false, 404, "/api/v1/missing", false, "basic"]);
    expect(r.headers.get("content-type")).toBe("application/json");
    expect(r.headers.has("CONTENT-TYPE")).toBe(true);
    const c = r.clone();
    expect(await r.json()).toEqual({ code: "NOT_FOUND" });
    expect(r.bodyUsed).toBe(true);
    await expect(r.text()).rejects.toThrow(TypeError);
    expect(await c.text()).toBe('{"code":"NOT_FOUND"}');
    stubHost(() => ({ status: 204, headers: {}, body: "" }));
    expect((await hostFetch("/x")).ok).toBe(true);
  });

  it("refuses an aborted signal without calling the host, and rejects on an abort while waiting", async () => {
    const calls = stubHost();
    const a = new AbortController();
    a.abort();
    await expect(hostFetch("/api/x", { signal: a.signal })).rejects.toMatchObject({ name: "AbortError" });
    expect(calls).toHaveLength(0);

    g.__w17_host = { fetch: () => new Promise<HostResponse>(() => {}) };
    const b = new AbortController();
    const p = hostFetch("/api/y", { signal: b.signal });
    b.abort();
    await expect(p).rejects.toMatchObject({ name: "AbortError" });
  });

  it("rejects outside the engine", async () => {
    expect(hasHost()).toBe(false);
    await expect(hostFetch("/api/x")).rejects.toThrow(/no w17 host/);
    stubHost();
    expect(hasHost()).toBe(true);
  });
});

describe("renderSignal", () => {
  it("is the engine's signal for the render, or one that never aborts", () => {
    const s = renderSignal();
    expect(s.aborted).toBe(false);
    expect(renderSignal()).toBe(s);
    const c = new AbortController();
    g.__w17_render_signal = c.signal;
    expect(renderSignal()).toBe(c.signal);
  });
});
