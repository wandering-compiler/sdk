import { afterEach, describe, expect, it } from "vitest";
import { hostFetch, type HostResponse, type W17Host } from "@w17/ssr";
import { createRender, type RenderContext } from "../src/index";
import Widget from "./Widget.svelte";
import Missing from "./Missing.svelte";

interface Call {
  url: string;
  headers: Record<string, string>;
}
type G = { __w17_host?: W17Host; __w17_render_signal?: AbortSignal };
const g = globalThis as unknown as G;
let inflight = 0;

// The engine's host: answers a widget and its owner, asynchronously.
function stubHost(): Call[] {
  const calls: Call[] = [];
  g.__w17_host = {
    fetch(_method, url, headers): Promise<HostResponse> {
      calls.push({ url, headers });
      inflight++;
      const id = url.split("/").pop();
      const body = url.startsWith("/api/v1/owners/")
        ? { name: "Ada" }
        : { id, name: `Widget ${id}` };
      return new Promise((resolve) =>
        setTimeout(() => {
          inflight--;
          resolve({
            status: 200,
            headers: { "content-type": "application/json" },
            body: JSON.stringify(body),
          });
        }, 1),
      );
    },
  };
  return calls;
}

// What the generated client does over ssrClientConfig(): its reads go
// through hostFetch, carrying the render's signal. A credential the app
// sets is dropped on the way.
async function get<T>(ctx: RenderContext, path: string): Promise<T> {
  const r = await hostFetch(path, {
    signal: ctx.signal,
    headers: { Authorization: "Bearer leaked", Accept: "application/json" },
  });
  return (await r.json()) as T;
}

type WidgetProps = {
  widget?: { id: string; name: string };
  owner?: { name: string };
};

const render = createRender<WidgetProps>({
  app: Widget,
  props: async (ctx) => {
    if (ctx.url.pathname === "/old") {
      ctx.redirect("/");
      return {};
    }
    const id = /^\/widgets\/(\w+)$/.exec(ctx.url.pathname)?.[1] ?? "w1";
    if (ctx.signal.aborted) return {};
    const widget = await get<{ id: string; name: string }>(
      ctx,
      `/api/v1/widgets/${id}`,
    );
    // A read that depends on an earlier one: the loader awaits both.
    const owner = await get<{ name: string }>(
      ctx,
      `/api/v1/owners/of/${widget.id}`,
    );
    return { widget, owner };
  },
  head: () => '<link rel="canonical" href="/x">',
});

afterEach(() => {
  delete g.__w17_host;
  delete g.__w17_render_signal;
});

describe("createRender (Svelte)", () => {
  it("renders the root with the data its loader read through the host", async () => {
    const calls = stubHost();
    const r = await render("https://www.example.test/widgets/w7");
    expect(r.status).toBe(200);
    expect(r.html).toContain("<article><h1>Widget w7</h1><p>Ada</p></article>");
    // ctx.head first, then <svelte:head>, then the extra head.
    expect(r.head).toMatch(
      /^<title>Widget w7<\/title><meta property="og:title" content="Widget w7">.*<meta name="description" content="A widget"\/?>.*<link rel="canonical" href="\/x">$/s,
    );
    expect(calls.map((c) => c.url)).toEqual([
      "/api/v1/widgets/w7",
      "/api/v1/owners/of/w7",
    ]);
    expect(inflight).toBe(0);
  });

  it("sends no credential to the host", async () => {
    const calls = stubHost();
    await render("/widgets/w1");
    expect(calls.length).toBeGreaterThan(0);
    for (const c of calls)
      expect(c.headers).toEqual({ accept: "application/json" });
  });

  it("passes a 404 set by a component and a redirect set by the loader through", async () => {
    stubHost();
    const missing = createRender({
      app: Missing,
      props: () => ({ what: "/nope" }),
      context: () => new Map([["extra", "ctx"]]),
    });
    expect(await missing("/nope")).toMatchObject({
      status: 404,
      head: "<title>Not found</title>",
    });
    expect((await missing("/nope")).html).toContain(
      "<p>not found: /nope (ctx)</p>",
    );
    expect(await render("/old")).toEqual({
      html: "",
      head: '<link rel="canonical" href="/x">',
      status: 307,
      location: "/",
    });
  });

  it("gives every render a fresh context", async () => {
    stubHost();
    await render("/old");
    const r = await render("/widgets/w2");
    expect([r.status, r.location, r.head?.includes("Widget w2")]).toEqual([
      200,
      undefined,
      true,
    ]);
  });

  it("renders what the loader has once the engine's deadline signal fired", async () => {
    const calls = stubHost();
    const c = new AbortController();
    c.abort();
    g.__w17_render_signal = c.signal;
    const r = await render("/widgets/w3");
    expect(r.html).toContain("<article><h1>…</h1><p>-</p></article>");
    expect(calls).toHaveLength(0);
  });

  it("rejects when the loader or the app throws", async () => {
    stubHost();
    const badLoad = createRender({
      app: Widget,
      props: () => {
        throw new Error("load failed");
      },
    });
    await expect(badLoad("/")).rejects.toThrow("load failed");
    const badApp = createRender({
      app: () => {
        throw new Error("boom");
      },
    });
    await expect(badApp("/")).rejects.toThrow("boom");
  });
});
