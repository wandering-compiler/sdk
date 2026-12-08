import { mkdirSync, mkdtempSync, readFileSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import vm from "node:vm";
import { build, type Plugin, type UserConfig } from "vite";
import { describe, expect, it } from "vitest";
import { MUTABLE_INTRINSICS_BANNER, resolveEntry, SSR_CONDITIONS, VIRTUAL_ENTRY, w17Ssr } from "../src/vite";

function project(entry = "src/entry-server.ts", code = 'export async function render(url) { return { html: "<p>" + url + "</p>", status: 200 }; }'): string {
  const root = mkdtempSync(join(tmpdir(), "w17-ssr-vite-"));
  mkdirSync(join(root, "src"), { recursive: true });
  writeFileSync(join(root, entry), code);
  return root;
}

type ConfigHook = (cfg: UserConfig, env: { command: "build"; mode: string }) => UserConfig;

function configOf(p: Plugin, root: string): UserConfig {
  return (p.config as ConfigHook)({ root }, { command: "build", mode: "production" });
}

describe("w17Ssr", () => {
  it("configures a single IIFE assigning __ssr, every dependency inlined, resolved as a worker", () => {
    const root = project();
    const cfg = configOf(w17Ssr(), root);
    expect(cfg.ssr?.noExternal).toBe(true);
    expect(cfg.ssr?.target).toBe("webworker");
    expect(cfg.ssr?.resolve?.conditions).toEqual(SSR_CONDITIONS);
    expect(cfg.define?.["process.env.NODE_ENV"]).toBe('"production"');
    const b = cfg.build!;
    expect([b.ssr, b.outDir, b.minify, b.target]).toEqual([true, "dist/server", true, "es2023"]);
    expect(b.rollupOptions?.input).toBe(VIRTUAL_ENTRY);
    expect(b.rollupOptions?.output).toMatchObject({ format: "iife", name: "__ssr", entryFileNames: "entry-server.js", inlineDynamicImports: true });
  });

  it("loads the polyfills before the app's entry", () => {
    const root = project("src/entry-server.tsx");
    const p = w17Ssr();
    configOf(p, root);
    const id = (p.resolveId as (id: string) => string | null)(VIRTUAL_ENTRY)!;
    const code = (p.load as (id: string) => string | null)(id)!;
    const lines = code.trim().split("\n");
    expect(lines[0]).toMatch(/^import ".*polyfills\.ts";$/);
    expect(lines[1]).toBe(`export { render } from ${JSON.stringify(join(root, "src/entry-server.tsx"))};`);
  });

  it("refuses a project without a server entry", () => {
    const root = mkdtempSync(join(tmpdir(), "w17-ssr-none-"));
    expect(() => resolveEntry(root)).toThrow(/no server entry/);
    expect(resolveEntry(root, "app/server.ts")).toBe(join(root, "app/server.ts"));
  });

  it("builds a bundle the engine can evaluate as a classic script, the banner first when asked", async () => {
    const root = project(
      "src/entry-server.ts",
      `const order = (globalThis.__order ??= []); order.push(typeof setTimeout);
       export async function render(url) {
         await new Promise((r) => setTimeout(r, 1000));
         return { html: "<p>" + new URL(url, "https://x.test").pathname + "</p>", head: "<title>t</title>", status: 200 };
       }`,
    );
    for (const mutable of [false, true]) {
      await build({ root, logLevel: "silent", configFile: false, plugins: [w17Ssr({ mutableIntrinsics: mutable })] });
      const out = readFileSync(join(root, "dist/server/entry-server.js"), "utf8");
      expect(out.startsWith(MUTABLE_INTRINSICS_BANNER + "\n")).toBe(mutable);
      // An engine context: no timers (the engine deletes them), no console.
      const ctx = vm.createContext({ URL }) as Record<string, unknown> & { __ssr_runTimer: () => boolean };
      vm.runInContext(out, ctx);
      expect(ctx.__order).toEqual(["function"]); // the polyfills ran first
      const ssr = ctx.__ssr as { render: (u: string) => Promise<unknown> };
      let settled: unknown;
      void ssr.render("/a/b?c=1").then((v) => (settled = v));
      for (let i = 0; i < 10 && settled === undefined; i++) {
        await Promise.resolve();
        await new Promise((r) => setImmediate(r));
        ctx.__ssr_runTimer();
      }
      expect(settled).toEqual({ html: "<p>/a/b</p>", head: "<title>t</title>", status: 200 });
    }
  }, 60_000);
});
