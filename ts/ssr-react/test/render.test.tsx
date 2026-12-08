import { createContext, createElement, useContext, type ReactElement, type ReactNode } from "react";
import { afterEach, describe, expect, it } from "vitest";
import { hostFetch, type HostResponse, type W17Host } from "@w17/ssr";
import { createRender, type RenderContext, type RenderWithData } from "../src/index";

// A stand-in for the generated client's renderWithData with the same
// semantics: render, fetch what the hooks recorded, render again, until a
// pass records nothing new, maxPasses is reached or the signal aborts.
type Answer = { ok: true; value: unknown } | { ok: false; error: unknown };
class Data {
  answers = new Map<string, Answer>();
  wanted = new Map<string, (s: AbortSignal) => Promise<unknown>>();
  want(key: string, fire: (s: AbortSignal) => Promise<unknown>) {
    if (!this.answers.has(key) && !this.wanted.has(key)) this.wanted.set(key, fire);
  }
  async fetch(signal: AbortSignal) {
    const w = this.wanted;
    this.wanted = new Map();
    await Promise.all(
      [...w].map(([k, fire]) =>
        fire(signal).then(
          (value) => void this.answers.set(k, { ok: true, value }),
          (error: unknown) => void this.answers.set(k, { ok: false, error }),
        ),
      ),
    );
  }
}
const DataContext = createContext<Data | null>(null);
const passes: number[] = [];
const renderWithData: RenderWithData = async (render, options) => {
  const max = options?.maxPasses ?? 3;
  const data = new Data();
  const signal = options?.signal ?? new AbortController().signal;
  const wrap = (children: ReactNode): ReactElement => createElement(DataContext.Provider, { value: data }, children);
  for (let pass = 1; ; pass++) {
    const out = await render(wrap);
    if (pass >= max || data.wanted.size === 0 || signal.aborted) {
      passes.push(pass);
      return out;
    }
    await data.fetch(signal);
  }
};

// The app's "client": a query hook that reads an answer or records a fetch.
function useQuery<T>(path: string): T | undefined {
  const data = useContext(DataContext)!;
  const a = data.answers.get(path);
  if (a?.ok) return a.value as T;
  if (!a)
    data.want(path, (signal) =>
      hostFetch(path, { signal, headers: { Authorization: "Bearer leaked", Cookie: "s=1", Accept: "application/json" } }).then((r) => r.json()),
    );
  return undefined;
}

interface Widget {
  id: string;
  name: string;
}
function WidgetCard({ id }: { id: string }) {
  const w = useQuery<Widget>(`/api/v1/widgets/${id}`);
  const owner = useQuery<{ name: string }>(w ? `/api/v1/owners/of/${w.id}` : "/never");
  return (
    <article>
      <h1>{w ? w.name : "…"}</h1>
      <p>{owner && w ? owner.name : "-"}</p>
    </article>
  );
}

function App({ ctx }: { ctx: RenderContext }) {
  const path = ctx.url.pathname;
  if (path === "/old") {
    ctx.redirect("/");
    return null;
  }
  const m = /^\/widgets\/(\w+)$/.exec(path);
  if (!m) {
    ctx.status(404);
    ctx.head.title("Not found");
    return <p>not found</p>;
  }
  ctx.head.title(`Widget ${m[1]}`).meta({ property: "og:title", content: `Widget ${m[1]}` });
  return <WidgetCard id={m[1]!} />;
}

interface Call {
  method: string;
  url: string;
  headers: Record<string, string>;
}
type G = { __w17_host?: W17Host; __w17_render_signal?: AbortSignal };
const g = globalThis as unknown as G;
let inflight = 0;
function stubHost(): Call[] {
  const calls: Call[] = [];
  g.__w17_host = {
    fetch(method, url, headers): Promise<HostResponse> {
      calls.push({ method, url, headers });
      inflight++;
      const body = url.startsWith("/api/v1/owners/")
        ? { name: "Ada" }
        : url === "/never"
          ? null
          : { id: url.split("/").pop(), name: `Widget ${url.split("/").pop()}` };
      return new Promise((resolve) =>
        setTimeout(() => {
          inflight--;
          resolve({ status: body ? 200 : 404, headers: { "content-type": "application/json" }, body: JSON.stringify(body ?? {}) });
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
});

const render = createRender({ app: (ctx) => <App ctx={ctx} />, renderWithData, head: () => '<link rel="canonical" href="/x">' });

describe("createRender (React)", () => {
  it("renders with the data its queries fetched, a dependent query included", async () => {
    const calls = stubHost();
    const r = await render("https://www.example.test/widgets/w7?x=1");
    expect(r).toEqual({
      html: "<article><h1>Widget w7</h1><p>Ada</p></article>",
      head: '<title>Widget w7</title><meta property="og:title" content="Widget w7"><link rel="canonical" href="/x">',
      status: 200,
    });
    expect(calls.map((c) => c.url)).toEqual(["/api/v1/widgets/w7", "/never", "/api/v1/owners/of/w7"]);
    expect(passes).toEqual([3]);
    expect(inflight).toBe(0); // nothing it started is still running
  });

  // A render is anonymous: the app's client may set a credential, the
  // host never sees one.
  it("sends no credential to the host", async () => {
    const calls = stubHost();
    await render("/widgets/w1");
    expect(calls.length).toBeGreaterThan(0);
    for (const c of calls) expect(c.headers).toEqual({ accept: "application/json" });
  });

  it("passes a 404 and a redirect through", async () => {
    stubHost();
    expect(await render("/nope")).toEqual({ html: "<p>not found</p>", head: '<title>Not found</title><link rel="canonical" href="/x">', status: 404 });
    expect(await render("/old")).toMatchObject({ html: "", status: 307, location: "/" });
  });

  it("gives every render a fresh context: nothing of one render is in the next", async () => {
    stubHost();
    await render("/nope");
    const r = await render("/widgets/w2");
    expect(r.status).toBe(200);
    expect(r.head).not.toContain("Not found");
    expect(r.location).toBeUndefined();
  });

  it("stops at the engine's deadline signal and at maxPasses", async () => {
    const calls = stubHost();
    const c = new AbortController();
    c.abort();
    g.__w17_render_signal = c.signal;
    expect((await render("/widgets/w3")).html).toBe("<article><h1>…</h1><p>-</p></article>");
    expect(calls).toHaveLength(0);
    delete g.__w17_render_signal;
    const two = createRender({ app: (ctx) => <App ctx={ctx} />, renderWithData, maxPasses: 2 });
    expect((await two("/widgets/w4")).html).toBe("<article><h1>Widget w4</h1><p>-</p></article>");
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
    function Throws(): ReactNode {
      throw new Error("in render");
    }
    const bad2 = createRender({ app: () => <Throws />, renderWithData });
    await expect(bad2("/")).rejects.toThrow("in render");
  });
});
