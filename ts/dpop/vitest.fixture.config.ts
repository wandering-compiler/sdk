import { defineConfig } from "vitest/config";

// `npm run fixture` only: writes the cross-language fixture the Go verifier
// checks (go/lib/dpop/testdata/ts_proofs.json and ts_proofs_eddsa.json). `npm test` never runs it.
export default defineConfig({
  test: {
    environment: "node",
    include: ["scripts/gen-fixture.ts"],
  },
});
