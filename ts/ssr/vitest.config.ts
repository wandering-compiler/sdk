import { defineConfig } from "vitest/config";

// Node (>= 20) has every global the polyfills provide, so a test that needs
// them missing runs the polyfills in a fresh vm context instead.
export default defineConfig({
  test: {
    environment: "node",
    include: ["test/**/*.test.ts"],
  },
});
