import { readFileSync } from "node:fs";
import vm from "node:vm";
import { transformWithEsbuild } from "vite";
import { describe, expect, it } from "vitest";

// The polyfills as the engine runs them: compiled to one classic script and
// evaluated in a fresh vm context, which has the ECMAScript builtins and none
// of the web globals (no console, timers, TextEncoder, MessageChannel …).
const src = readFileSync(new URL("../src/polyfills.ts", import.meta.url), "utf8");
const compiled = (await transformWithEsbuild(src, "polyfills.ts", { format: "iife", target: "es2022" })).code;

type Ctx = Record<string, unknown> & {
  __ssr_runTimer: () => boolean;
  __ssr_clearTimers: () => void;
  __ssr_polyfilled: string[];
};

function bare(extra: Record<string, unknown> = {}): Ctx {
  const ctx = vm.createContext({ ...extra }) as Ctx;
  // V8 gives every context a console that writes nowhere; an engine has none.
  vm.runInContext("delete globalThis.console", ctx);
  vm.runInContext(compiled, ctx);
  return ctx;
}

function run(ctx: Ctx, code: string): unknown {
  return vm.runInContext(code, ctx);
}

describe("polyfills in an engine without web globals", () => {
  it("installs what is missing and says so", () => {
    const ctx = bare();
    for (const name of ["setTimeout", "clearTimeout", "setInterval", "setImmediate", "TextEncoder", "TextDecoder", "AbortController", "AbortSignal", "Event", "EventTarget", "MessageChannel", "performance"]) {
      expect(ctx.__ssr_polyfilled, name).toContain(name);
    }
    expect(typeof ctx.__ssr_runTimer).toBe("function");
    expect(run(ctx, "new TextDecoder().decode(new TextEncoder().encode('žluťoučký 🐎'))")).toBe("žluťoučký 🐎");
  });

  it("sends console to the host's log", () => {
    const got: [number, string][] = [];
    const ctx = bare({ __w17_host: { log: (l: number, m: string) => got.push([l, m]) } });
    run(ctx, "console.log('a', {b: 1}); console.warn('w'); console.error('e')");
    expect(got).toEqual([
      [0, 'a {"b":1}'],
      [1, "w"],
      [2, "e"],
    ]);
  });

  it("runs timers on a virtual clock in due order, never sleeping", () => {
    const ctx = bare();
    run(
      ctx,
      `globalThis.order = [];
       setTimeout(() => order.push('t100'), 100);
       setTimeout(() => order.push('t0a'), 0);
       setImmediate(() => order.push('imm'));
       setTimeout(() => order.push('t0b'));
       const iv = setInterval(() => { order.push('iv'); if (order.filter(x => x === 'iv').length === 3) clearInterval(iv); }, 40);
       const gone = setTimeout(() => order.push('cleared'), 5); clearTimeout(gone);`,
    );
    const t0 = Date.now();
    while (ctx.__ssr_runTimer()) {
      /* drain */
    }
    expect(Date.now() - t0).toBeLessThan(1000);
    expect(run(ctx, "order")).toEqual(["t0a", "imm", "t0b", "iv", "iv", "t100", "iv"]);
    expect(ctx.__ssr_runTimer()).toBe(false);
  });

  it("drops every queued timer on __ssr_clearTimers", () => {
    const ctx = bare();
    run(ctx, "globalThis.fired = 0; setTimeout(() => fired++, 1); setInterval(() => fired++, 1);");
    ctx.__ssr_clearTimers();
    expect(ctx.__ssr_runTimer()).toBe(false);
    expect(run(ctx, "fired")).toBe(0);
  });

  it("delivers a MessageChannel message as a timer task", () => {
    const ctx = bare();
    run(ctx, "globalThis.got = []; const c = new MessageChannel(); c.port2.onmessage = (e) => got.push(e.data); c.port1.postMessage('hi');");
    expect(run(ctx, "got.length")).toBe(0);
    expect(ctx.__ssr_runTimer()).toBe(true);
    expect(run(ctx, "got")).toEqual(["hi"]);
  });

  it("aborts an AbortController's signal once, with a reason", () => {
    const ctx = bare();
    expect(
      run(ctx, "const c = new AbortController(); let n = 0; c.signal.addEventListener('abort', () => n++); c.abort('why'); c.abort(); [c.signal.aborted, c.signal.reason, n]"),
    ).toEqual([true, "why", 1]);
  });
});

describe("polyfills where the globals exist", () => {
  it("installs nothing under Node", async () => {
    await import("../src/polyfills");
    expect((globalThis as unknown as { __ssr_polyfilled: string[] }).__ssr_polyfilled).toEqual([]);
    expect((globalThis as unknown as { __ssr_runTimer?: unknown }).__ssr_runTimer).toBeUndefined();
  });
});
