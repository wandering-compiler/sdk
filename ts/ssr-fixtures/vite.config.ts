// Builds one fixture server bundle with the real w17Ssr() plugin:
//   FIXTURE=react  vite build   →  go/lib/ssr/moejs/testdata/bundles/react.js
//   FIXTURE=vue    vite build   →  go/lib/ssr/moejs/testdata/bundles/vue.js
//   FIXTURE=svelte vite build   →  go/lib/ssr/moejs/testdata/bundles/svelte.js
import { fileURLToPath } from "node:url";
import react from "@vitejs/plugin-react";
import { svelte } from "@sveltejs/vite-plugin-svelte";
import { defineConfig } from "vite";
import { w17Ssr } from "@w17/ssr/vite";

const fixture = process.env.FIXTURE === "vue" ? "vue" : process.env.FIXTURE === "svelte" ? "svelte" : "react";
const here = (p: string) => fileURLToPath(new URL(p, import.meta.url));

export default defineConfig({
  root: here("."),
  logLevel: "warn",
  plugins: [
    ...(fixture === "react" ? [react()] : []),
    ...(fixture === "svelte" ? [svelte()] : []),
    w17Ssr({
      entry: here(`${fixture}/entry-server.${fixture === "react" ? "tsx" : "ts"}`),
      outDir: here("../../go/lib/ssr/moejs/testdata/bundles"),
      outFile: `${fixture}.js`,
    }),
  ],
  define: {
    __VUE_OPTIONS_API__: "false",
    __VUE_PROD_DEVTOOLS__: "false",
    __VUE_PROD_HYDRATION_MISMATCH_DETAILS__: "false",
  },
  // The adapters are linked packages with their own node_modules: one copy
  // of each framework.
  resolve: { dedupe: ["react", "react-dom", "vue", "svelte"] },
});
