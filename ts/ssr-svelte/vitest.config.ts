import { svelte } from "@sveltejs/vite-plugin-svelte";
import { defineConfig } from "vitest/config";

// The test components (.svelte) are compiled for the server, as the
// gateway's bundle compiles them (w17Ssr builds with ssr: true): vitest's
// node environment transforms them as SSR modules.
export default defineConfig({
  plugins: [svelte()],
  test: {
    environment: "node",
    include: ["test/**/*.test.ts"],
  },
});
