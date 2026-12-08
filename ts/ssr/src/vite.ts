// w17Ssr(): the Vite plugin that builds an app's server bundle for the w17
// gateway's embedded engine.
//
// The output is ONE classic script (an IIFE) that assigns `__ssr = { render }`:
// the engine evaluates it as a plain script, with no module loader (none
// exists there). Every dependency is inlined (ssr.noExternal) and resolved
// like an edge worker (the `worker` / `edge-light` export conditions, not
// `browser` and not `node`): react-dom/server resolves to its Node-free
// build, and a package with a DOM-touching browser build picks its
// server-safe one. The polyfills are imported before the app's entry, so
// they are in place when the app's modules run.
//
//   // vite.config.ssr.ts
//   import { defineConfig } from 'vite';
//   import react from '@vitejs/plugin-react';
//   import { w17Ssr } from '@w17/ssr/vite';
//   export default defineConfig({ plugins: [react(), w17Ssr()] });
//
//   vite build -c vite.config.ssr.ts   →  dist/server/entry-server.js

import { existsSync } from "node:fs";
import { isAbsolute, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import type { Plugin, UserConfig } from "vite";

export interface W17SsrOptions {
  /** The server entry, exporting render(url). Default src/entry-server.ts, .tsx, .js or .jsx. */
  entry?: string;
  /**
   * The bundle replaces a builtin (a FormatJS polyfill-force): the engine
   * then gives each runtime its own mutable builtins (slower to start).
   */
  mutableIntrinsics?: boolean;
  /** The output file name in build.outDir (default entry-server.js). */
  outFile?: string;
  /** The output directory (default dist/server). */
  outDir?: string;
}

/** The banner that asks the engine for mutable builtins. It must be the first line. */
export const MUTABLE_INTRINSICS_BANNER = "/*! w17-ssr: mutable-intrinsics */";

/** The id of the generated entry: the polyfills, then the app's entry. */
export const VIRTUAL_ENTRY = "virtual:w17-ssr-entry";
const RESOLVED_ENTRY = "\0" + VIRTUAL_ENTRY;

/** The export conditions a server bundle is resolved with. */
export const SSR_CONDITIONS = ["worker", "edge-light", "module", "import", "default"];

const DEFAULT_ENTRIES = ["src/entry-server.ts", "src/entry-server.tsx", "src/entry-server.js", "src/entry-server.jsx"];

const polyfillsPath = fileURLToPath(new URL("./polyfills.ts", import.meta.url));

/** Finds the server entry under root. */
export function resolveEntry(root: string, entry?: string): string {
  if (entry) return isAbsolute(entry) ? entry : resolve(root, entry);
  for (const e of DEFAULT_ENTRIES) {
    const p = resolve(root, e);
    if (existsSync(p)) return p;
  }
  throw new Error(`w17Ssr: no server entry (${DEFAULT_ENTRIES.join(", ")}) under ${root} — pass { entry }`);
}

export function w17Ssr(options: W17SsrOptions = {}): Plugin {
  let entry = "";
  return {
    name: "w17-ssr",
    enforce: "post",
    config(cfg): UserConfig {
      entry = resolveEntry(cfg.root ? resolve(cfg.root) : process.cwd(), options.entry);
      return {
        define: { "process.env.NODE_ENV": JSON.stringify("production") },
        ssr: {
          noExternal: true,
          target: "webworker",
          resolve: { conditions: SSR_CONDITIONS, externalConditions: SSR_CONDITIONS },
        },
        build: {
          ssr: true,
          outDir: options.outDir ?? "dist/server",
          emptyOutDir: false,
          minify: true,
          target: "es2023",
          copyPublicDir: false,
          rollupOptions: {
            input: VIRTUAL_ENTRY,
            output: {
              format: "iife",
              name: "__ssr",
              entryFileNames: options.outFile ?? "entry-server.js",
              inlineDynamicImports: true,
            },
          },
        },
      };
    },
    resolveId(id) {
      return id === VIRTUAL_ENTRY ? RESOLVED_ENTRY : null;
    },
    load(id) {
      if (id !== RESOLVED_ENTRY) return null;
      return `import ${JSON.stringify(polyfillsPath)};\nexport { render } from ${JSON.stringify(entry)};\n`;
    },
    // After minification, so the banner is the first line of the file.
    generateBundle(_out, bundle) {
      if (!options.mutableIntrinsics) return;
      for (const chunk of Object.values(bundle)) {
        if (chunk.type === "chunk" && chunk.isEntry) chunk.code = MUTABLE_INTRINSICS_BANNER + "\n" + chunk.code;
      }
    },
  };
}
