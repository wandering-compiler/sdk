import { createSSRApp, defineComponent, h, inject, onServerPrefetch, ref, type App, type InjectionKey, type Ref } from "vue";
import { afterEach, describe, expect, it } from "vitest";
import { hostFetch, type HostResponse, type W17Host } from "@w17/ssr";
import { createRender, type RenderContext, type RenderWithData } from "../src/index";

// A stand-in for the generated Vue client's renderWithData: each pass builds
// a fresh app; a composable that finds no answer fetches within the pass
// (onServerPrefetch, which the renderer awaits); a pass that fetched nothing
// ends the loop.
type Answer = { ok: true; value: unknown } | { ok: false; error: unknown };
class Data {
  answers = new Map<string, Answer>();
  fetched = 0;
  constructor(readonly signal: AbortSignal) {}
}
const DataKey: InjectionKey<Data> = Symbol("data");
const CtxKey: InjectionKey<RenderContext> = Symbol("ctx");
const passes: number[] = [];
const renderWithData: RenderWithData = async (render, options) => {
  const max = options?.maxPasses ?? 3;
  const data = new Data(options?.signal ?? new AbortController().signal);
  for (let pass = 1; ; pass++) {
    const before = data.fetched;
    const out = await render((app) => app.provide(DataKey, data));
    if (pass >= max || data.fetched === before || data.signal.aborted) {
      passes.push(pass);
      return out;
    }
  }
};

function useQuery<T>(path: () => string | null): Ref<T | undefined> {
  const data = inject(DataKey)!;
  const out = ref<T>();
  const p = path();
  if (p === null) return out;
  const a = data.answers.get(p);
  if (a?.ok) out.value = a.value as T;
  else if (!a && !data.signal.aborted) {
    onServerPrefetch(async () => {
      data.fetched++;
      try {
        const r = await hostFetch(p, { signal: data.signal, headers: { Authorization: "Bearer leaked", DPoP: "x", Accept: "application/json" } });
        const v = (await r.json()) as T;
        data.answers.set(p, { ok: true, value: v });
        out.value = v;
      } catch (error) {
        data.answers.set(p, { ok: false, error });
      }
    });
  }
  return out;
}

const WidgetCard = defineComponent({
  props: { id: { type: String, required: true } },
  setup(props) {
    const w = useQuery<{ id: string; name: string }>(() => `/api/v1/widgets/${props.id}`);
    const owner = useQuery<{ name: string }>(() => (w.value ? `/api/v1/owners/of/${w.value.id}` : null));
    return () => h("article", [h("h1", w.value ? w.value.name : "…"), h("p", owner.value ? owner.value.name : "-")]);
  },
});

const Root = defineComponent({
  setup() {
    const ctx = inject(CtxKey)!;
    const path = ctx.url.pathname;
    if (path === "/old") {
      ctx.redirect("/");
      return () => null;
    }
    const m = /^\/widgets\/(\w+)$/.exec(path);
    if (!m) {
      ctx.status(404);
      ctx.head.title("Not found");
      return () => h("p", "not found");
    }
    ctx.head.title(`Widget ${m[1]}`).meta({ property: "og:title", content: `Widget ${m[1]}` });
    return () => h(WidgetCard, { id: m[1]! });
  },
});

let apps = 0;
function app(ctx: RenderContext): App {
  apps++;
  const a = createSSRApp(Root);
  a.provide(CtxKey, ctx);
  return a;
}

interface Call {
  url: string;
  headers: Record<string, string>;
}
type G = { __w17_host?: W17Host; __w17_render_signal?: AbortSignal };
const g = globalThis as unknown as G;
let inflight = 0;
function stubHost(): Call[] {
  const calls: Call[] = [];
  g.__w17_host = {
    fetch(_method, url, headers): Promise<HostResponse> {
      calls.push({ url, headers });
      inflight++;
      const body = url.startsWith("/api/v1/owners/") ? { name: "Ada" } : { id: url.split("/").pop(), name: `Widget ${url.split("/").pop()}` };
      return new Promise((resolve) =>
        setTimeout(() => {
          inflight--;
          resolve({ status: 200, headers: { "content-type": "application/json" }, body: JSON.stringify(body) });
        }, 1),
      );
    },
  };
  return calls;
}

afterEach(() => {
  delete g.__w17_host;
  delete g.__w17_render_signal;
  passes.length = 0;
  apps = 0;
});

const render = createRender({ app, renderWithData, head: () => '<link rel="canonical" href="/x">' });

describe("createRender (Vue)", () => {
  it("renders with the data its queries fetched, a fresh app per pass", async () => {
    const calls = stubHost();
    const r = await render("https://www.example.test/widgets/w7");
    expect(r).toEqual({
      html: "<article><h1>Widget w7</h1><p>Ada</p></article>",
      head: '<title>Widget w7</title><meta property="og:title" content="Widget w7"><link rel="canonical" href="/x">',
      status: 200,
    });
    expect(calls.map((c) => c.url)).toEqual(["/api/v1/widgets/w7", "/api/v1/owners/of/w7"]);
    expect(passes).toEqual([3]);
    expect(apps).toBe(3);
    expect(inflight).toBe(0);
  });

  it("sends no credential to the host", async () => {
    const calls = stubHost();
    await render("/widgets/w1");
    expect(calls.length).toBeGreaterThan(0);
    for (const c of calls) expect(c.headers).toEqual({ accept: "application/json" });
  });

  it("passes a 404 and a redirect through", async () => {
    stubHost();
    expect(await render("/nope")).toEqual({ html: "<p>not found</p>", head: '<title>Not found</title><link rel="canonical" href="/x">', status: 404 });
    expect(await render("/old")).toMatchObject({ html: "<!---->", status: 307, location: "/" });
  });

  it("gives every render a fresh context", async () => {
    stubHost();
    await render("/nope");
    const r = await render("/widgets/w2");
    expect([r.status, r.location, r.head?.includes("Not found")]).toEqual([200, undefined, false]);
  });

  it("stops at the engine's deadline signal and at maxPasses", async () => {
    const calls = stubHost();
    const c = new AbortController();
    c.abort();
    g.__w17_render_signal = c.signal;
    expect((await render("/widgets/w3")).html).toBe("<article><h1>…</h1><p>-</p></article>");
    expect(calls).toHaveLength(0);
    delete g.__w17_render_signal;
    const one = createRender({ app, renderWithData, maxPasses: 1 });
    expect((await one("/widgets/w4")).html).toBe("<article><h1>Widget w4</h1><p>-</p></article>");
  });

  it("rejects when the app throws", async () => {
    stubHost();
    const bad = createRender({
      app: () => {
        throw new Error("boom");
      },
      renderWithData,
    });
    await expect(bad("/")).rejects.toThrow("boom");
  });
});
