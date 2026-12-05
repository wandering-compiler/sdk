// The package's public surface (index.ts): what an author imports from
// "@w17/business". The runtime's internals are not reachable through it —
// package.json's `exports` has only ".", and the namespaces are curated.

import { describe, expect, it } from "vitest";
import * as w from "../src/index.ts";

describe("public API", () => {
  it("exposes the 0.3 names and keeps the deprecated ones", () => {
    for (const name of ["userError", "organizationRequired", "Code", "CtxError", "Outcome", "onCommit", "t"]) {
      expect(w, name).toHaveProperty(name);
    }
    for (const name of ["forUser", "forUserWith", "Status"]) expect(w, name).toHaveProperty(name);
    expect(Object.keys(w.distx).sort()).toEqual(
      [
        "CommitOutcomeUnknownError",
        "DistxError",
        "ErrCommitOutcomeUnknown",
        "ErrHandleFinished",
        "ErrNestedMismatch",
        "ErrRollbackOnly",
        "HandleFinishedError",
        "Isolation",
        "NestedMismatchError",
        "Outcome",
        "RollbackOnlyError",
        "TxHandle",
        "begin",
        "beginRequest",
        "onCommit",
        "run",
      ].sort(),
    );
    expect(Object.keys(w.paging)).toEqual(["forward"]);
    expect(Object.keys(w.egress).sort()).toEqual(["errorInfo", "upstreamStatus"]);
    expect(Object.keys(w.i18n)).toContain("register");
    expect(Object.keys(w.principal)).toContain("setAuthRespTypes");
  });

  it("hides the runtime's internals", () => {
    for (const name of ["txscope", "events", "tlsconfig", "encodeRpcStatus", "decodeRpcStatus", "pack", "unpack"]) {
      expect(w, name).not.toHaveProperty(name);
    }
    for (const name of ["setRollbackWaitMs", "setRegisterWaitMs", "cancelRemoteWaits", "markBidi", "deferRemote", "addNote", "TX_ID_HEADER"]) {
      expect(w.distx, name).not.toHaveProperty(name);
    }
    for (const name of ["parsePo", "lookup", "acceptLanguageTags", "normalizeTag", "substitute"]) {
      expect(w.i18n, name).not.toHaveProperty(name);
    }
    expect(w.paging).not.toHaveProperty("relayPosition");
    expect(Object.keys(w.observability).sort()).toEqual(["logger", "reportError"]);
  });
});
