// Translation: the runtime against the shared vectors (testdata/i18n), the
// extractor against the shared fixtures (testdata/i18nextract), and forUser /
// forUserWith through the server boundary.
//
// The shared testdata sits at the SDK repository's root; `make
// test-ts-business` mounts it read-only and names it in W17_SDK_TESTDATA.

import { existsSync, readFileSync, readdirSync } from "node:fs";
import { join, resolve } from "node:path";
import { Metadata as GrpcMetadata } from "@grpc/grpc-js";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { Context } from "../src/context.ts";
import {
  CODE_ORGANIZATION_REQUIRED,
  Code,
  MSGID_ORGANIZATION_REQUIRED,
  STATUS_DETAILS_KEY,
  Status,
  decodeRpcStatus,
  errorDetail,
  forUser,
  forUserWith,
  organizationRequired,
  unpack,
  userError,
} from "../src/errors.ts";
import { collect, harvest, marshalCatalog, msgidVariables } from "../src/extract.ts";
import * as i18n from "../src/i18n.ts";
import { t } from "../src/index.ts";
import { toServiceError } from "../src/server.ts";

const TESTDATA = process.env.W17_SDK_TESTDATA || resolve(import.meta.dirname, "../../../testdata");

interface Vector {
  name: string;
  language: string;
  msgid: string;
  params?: Record<string, string>;
  want: string;
}

function loadCatalogs(): void {
  const { problems } = i18n.registerDir(join(TESTDATA, "i18n/catalogs"));
  // The fixture's cs.po carries one fuzzy entry, reported but not fatal.
  expect(problems.filter((p) => !p.includes("fuzzy"))).toEqual([]);
}

function ctxWith(language: string): Context {
  return new Context({ incoming: language ? { "w17-language": language } : {} });
}

describe("translation vectors", () => {
  const vectors = JSON.parse(readFileSync(join(TESTDATA, "i18n/vectors.json"), "utf8")) as {
    default_language: string;
    cases: Vector[];
  };
  beforeEach(() => {
    i18n.reset();
    i18n.setDefaultLanguage(vectors.default_language);
    loadCatalogs();
  });
  afterEach(() => i18n.reset());

  it("has cases", () => expect(vectors.cases.length).toBeGreaterThan(0));
  for (const c of vectors.cases) {
    it(c.name, () => {
      expect(t(ctxWith(c.language), c.msgid, c.params)).toBe(c.want);
    });
  }
});

describe("language from the context", () => {
  afterEach(() => i18n.reset());

  it("reads the LAST non-empty w17-language value", () => {
    const ctx = new Context({ incoming: [["w17-language", "de"], ["w17-language", "cs"], ["w17-language", " "]] });
    expect(i18n.localeFromContext(ctx)).toBe("cs");
  });
  it("falls to outgoing, then to the default", () => {
    expect(i18n.localeFromContext(new Context({ outgoing: { "w17-language": "pt-BR" } }))).toBe("pt-BR");
    expect(i18n.localeFromContext(new Context())).toBe("en");
    expect(i18n.localeFromContext(undefined)).toBe("en");
  });
  it("parses Accept-Language member by member", () => {
    expect(i18n.acceptLanguageTags("fr-FR,fr;q=0.9,!!,cs;q=0.8,de;q=0,en;q=x")).toEqual(["fr-FR", "fr", "cs"]);
    expect(i18n.acceptLanguageTags("ab;q=0.5,bc-de,x,dd;q=0.5")).toEqual(["bc-DE", "ab", "dd"]);
  });
});

describe("catalog problems", () => {
  afterEach(() => i18n.reset());

  it("reports and still registers what reads", () => {
    const problems = i18n.registerCatalog("cs", 'msgid "A"\nmsgstr "Á"\nbogus line\nmsgctxt "x"\nmsgid "B"\nmsgstr "B2"\n');
    expect(problems.some((p) => p.includes("cannot read"))).toBe(true);
    expect(problems.some((p) => p.includes("msgctxt"))).toBe(true);
    expect(i18n.lookup("cs", "A")).toBe("Á");
    expect(i18n.lookup("cs", "B")).toBe("B");
  });
  it("serves a MessageFormat 2 catalog from its compiled .mf2.json, not the .po", () => {
    const problems = i18n.registerCatalog("cs", 'msgid ""\nmsgstr ""\n"Language: cs\\n"\n"X-W17-Translations: mf2\\n"\n\nmsgid "{n} files"\nmsgstr ".input {$n :number} {{{$n} souborů}}"\n');
    expect(problems).toHaveLength(1);
    expect(problems[0]).toContain("mf2.json");
    expect(i18n.lookup("cs", "{n} files")).toBe("{n} files");
  });
  it("merges a second registration, the first translation winning", () => {
    i18n.registerCatalog("cs", 'msgid "A"\nmsgstr "one"\n');
    const problems = i18n.registerCatalog("CS", 'msgid "A"\nmsgstr "two"\nmsgid "B"\nmsgstr "bé"\n');
    expect(problems).toHaveLength(1);
    expect(i18n.lookup("cs", "A")).toBe("one");
    expect(i18n.lookup("cs", "B")).toBe("bé");
  });
  it("an empty tree is a problem", () => {
    expect(i18n.registerDir(join(TESTDATA, "i18nextract")).problems.at(-1)).toMatch(/no \.po catalog/);
  });
  it("register logs the problems and registers what parses", () => {
    const warn = vi.spyOn(console, "error").mockImplementation(() => undefined);
    try {
      i18n.register("cs", 'msgid "A"\nmsgstr "jedna"\n#, fuzzy\nmsgid "B"\nmsgstr "dvě"\n');
      expect(i18n.lookup("cs", "A")).toBe("jedna");
      expect(warn.mock.calls.map((c) => String(c[0])).join("\n")).toMatch(/WARN w17_business: i18n: cs: .*fuzzy/);
    } finally {
      warn.mockRestore();
    }
  });
});

describe("forUser / forUserWith", () => {
  beforeEach(() => {
    i18n.reset();
    loadCatalogs();
  });
  afterEach(() => i18n.reset());

  it("carries the msgid and params in the detail", () => {
    const e = forUserWith(Code.FAILED_PRECONDITION, "PERIOD_LOCKED", "Period {period} is already locked.", { period: "2027-03" }, "period");
    const d = errorDetail(e)!;
    expect(d.code).toBe("PERIOD_LOCKED");
    expect(d.field).toBe("period");
    expect(d.msgid).toBe("Period {period} is already locked.");
    expect(d.params).toEqual({ period: "2027-03" });
    expect(d.message).toBe("Period 2027-03 is already locked.");
    expect(e.message).toBe("Period 2027-03 is already locked."); // dev: the msgid filled in (since 0.3)

    const f = forUser(Code.FAILED_PRECONDITION, "SUBSCRIPTION_INACTIVE", "This subscription is not active.", "", "lapsed");
    const fd = errorDetail(f)!;
    expect(fd.msgid).toBe("This subscription is not active.");
    expect(fd.params).toEqual({});
    expect(f.message).toBe("lapsed");
  });

  it("userError: one shape, dev the filled-in sentence by default", () => {
    const e = userError(Code.FAILED_PRECONDITION, "PERIOD_LOCKED", "Period {period} is already locked.", {
      params: { period: "2027-03" },
      field: "period",
    });
    const d = errorDetail(e)!;
    expect([d.code, d.field, d.msgid, d.message]).toEqual([
      "PERIOD_LOCKED",
      "period",
      "Period {period} is already locked.",
      "Period 2027-03 is already locked.",
    ]);
    expect(d.params).toEqual({ period: "2027-03" });
    expect([e.code, e.message, e.dev]).toEqual([Code.FAILED_PRECONDITION, "Period 2027-03 is already locked.", "Period 2027-03 is already locked."]);

    const bare = userError("not_found", "GONE", "It is gone.");
    expect([bare.code, bare.dev, errorDetail(bare)!.field]).toEqual([Code.NOT_FOUND, "It is gone.", ""]);
    expect(userError(Code.ABORTED, "X", "Try again.", { dev: "lost the race" }).message).toBe("lost the race");
    expect(() => userError("NO_SUCH_CODE", "X", "Hi")).toThrow(RangeError);
    // the deprecated alias is the same enum
    expect(Status.FAILED_PRECONDITION).toBe(Code.FAILED_PRECONDITION);
  });

  it("organizationRequired is Go's refusal", () => {
    const e = organizationRequired("needs billing.charge");
    const d = errorDetail(e)!;
    expect([e.code, e.dev, d.code, d.msgid]).toEqual([
      Code.FAILED_PRECONDITION,
      "needs billing.charge",
      CODE_ORGANIZATION_REQUIRED,
      MSGID_ORGANIZATION_REQUIRED,
    ]);
    expect(organizationRequired().dev).toBe(MSGID_ORGANIZATION_REQUIRED);
    expect(MSGID_ORGANIZATION_REQUIRED).toBe(
      "Choose the organization to act in: name it in the W17-Org header (the organization's slug) and try again.",
    );
  });

  const served = (e: unknown, language: string) => {
    const se = toServiceError(e, "/billing.v1.Billing/Charge", ctxWith(language));
    const raw = (se.metadata as GrpcMetadata).get(STATUS_DETAILS_KEY)[0] as Buffer;
    const st = decodeRpcStatus(new Uint8Array(raw));
    return { se, st, detail: unpack(st.details[0]!)! };
  };

  it("translates the detail at the server boundary", () => {
    const { se, st, detail } = served(
      forUser(Code.FAILED_PRECONDITION, "SUBSCRIPTION_INACTIVE", "This subscription is not active.", "", "lapsed"),
      "cs",
    );
    expect(detail.message).toBe("Toto předplatné není aktivní.");
    expect(detail.msgid).toBe("This subscription is not active.");
    expect(detail.code).toBe("SUBSCRIPTION_INACTIVE");
    // The operator's copy is untouched.
    expect(se.details).toBe("Billing.Charge: lapsed");
    expect(st.message).toBe("Billing.Charge: lapsed");
  });

  it("substitutes after translating", () => {
    const { detail } = served(
      forUserWith(Code.FAILED_PRECONDITION, "PERIOD_LOCKED", "Period {period} is already locked.", { period: "2027-03" }),
      "cs-CZ,en;q=0.5",
    );
    expect(detail.message).toBe("Období 2027-03 je už uzavřené.");
    expect(detail.params).toEqual({ period: "2027-03" });
  });

  it("an unknown language gets the msgid", () => {
    const { detail } = served(forUser(Code.NOT_FOUND, "X", "Never heard of it."), "de");
    expect(detail.message).toBe("Never heard of it.");
  });
});

describe("extractor fixtures", () => {
  const root = join(TESTDATA, "i18nextract");
  const cases = readdirSync(root, { withFileTypes: true })
    .filter((e) => e.isDirectory())
    .map((e) => e.name);

  it("has cases", () => expect(cases.length).toBeGreaterThan(0));
  for (const c of cases) {
    it(c, () => {
      const dir = join(root, c);
      const res = harvest(collect(dir));
      const want = readFileSync(join(dir, "want.json"), "utf8").replaceAll(".EXT:", ".ts:");
      expect(marshalCatalog(res.messages)).toBe(want);
      const gotWarn = res.warnings.map((w) => w.split(":").slice(0, 2).join(":")).sort();
      const wantFile = join(dir, "warnings.txt");
      const wantWarn = existsSync(wantFile)
        ? readFileSync(wantFile, "utf8")
            .split("\n")
            .map((l) => l.trim())
            .filter((l) => l !== "")
            .map((l) => l.replaceAll(".EXT:", ".ts:"))
            .sort()
        : [];
      expect(gotWarn).toEqual(wantWarn);
      // Naming the files instead: their directories still lend their constants.
      const named = collect(dir, readdirSync(join(dir, "src")).filter((f) => f.startsWith("handler.")).map((f) => join(dir, "src", f)));
      expect(marshalCatalog(harvest(named).messages)).toBe(want);
    });
  }
});

describe("extractor", () => {
  it("writes an empty catalog as Go does", () => {
    expect(marshalCatalog([])).toBe('{\n  "format": "w17-i18n-extract/1",\n  "messages": []\n}\n');
  });
  it("escapes as Go's encoder with HTML escaping off", () => {
    const out = marshalCatalog([{ msgid: 'a"\\\n\t\b\f\x01<&>\u2028', locations: ["x.ts:1"] }]);
    expect(out).toContain('"msgid": "a\\"\\\\\\n\\t\\b\\f\\u0001<&>\\u2028"');
  });
  it("sorts by UTF-8 bytes, not UTF-16 units", () => {
    const res = harvest([
      {
        path: "a.ts",
        contents: 'import { t } from "@w17/business";\nt(c, "\u{1F600}");\nt(c, "\uFF21");\n',
      },
    ]);
    // U+FF21 (EF BC A1) sorts before U+1F600 (F0 9F 98 80) in UTF-8; UTF-16 has it the other way.
    expect(res.messages.map((m) => m.msgid)).toEqual(["\uFF21", "\u{1F600}"]);
  });
  it("skips tests, declarations, unparsable files and other modules", () => {
    const body = 'import { forUser } from "@w17/business";\nforUser(1, "X", "Hi");\n';
    const res = harvest([
      { path: "a.test.ts", contents: body },
      { path: "a.d.ts", contents: body },
      { path: "b.ts", contents: body + "function (" },
      { path: "c.ts", contents: 'import { forUser } from "elsewhere";\nforUser(1, "X", "Hi");\n' },
      { path: "d.ts", contents: 'import * as w from "@w17/business";\nw.forUserWith(1, "X", ("Hi " + "{n}"), {});\n' },
    ]);
    expect(res.messages).toEqual([{ msgid: "Hi {n}", locations: ["d.ts:2"] }]);
  });
  it("reads userError's msgid and warns about one that is not a constant", () => {
    const res = harvest([
      {
        path: "e.ts",
        contents:
          'import { userError as ue } from "@w17/business";\n' +
          'const GONE = "Period {period} is gone.";\n' +
          'ue(9, "GONE", GONE, { params: { period: p } });\n' +
          'ue(9, "X", "Locked " + p);\n',
      },
      { path: "f.ts", contents: 'import * as w from "@w17/business";\nw.userError(9, "Y", `Plain.`);\n' },
    ]);
    expect(res.messages).toEqual([
      { msgid: "Period {period} is gone.", locations: ["e.ts:3"] },
      { msgid: "Plain.", locations: ["f.ts:2"] },
    ]);
    expect(res.warnings.map((w) => w.split(":").slice(0, 2).join(":"))).toEqual(["e.ts:4"]);
  });

  // Go's TestHarvest_ParamsMatchTheMsgid, in TypeScript.
  it("holds what a call passes to the placeholders its msgid reads", () => {
    const res = harvest([
      {
        path: "domains/d/h.ts",
        contents:
          'import { Code, forUserWith, i18n, t, userError } from "@w17/business";\n' +
          'const MSG_QUOTA = "You have {count} files left.";\n' +
          'userError(Code.FAILED_PRECONDITION, "OK", MSG_QUOTA, { params: { count: "1" } });\n' +
          'userError(Code.FAILED_PRECONDITION, "MISSING", "Period {period} is locked.", { field: "period" });\n' +
          'userError(Code.FAILED_PRECONDITION, "EXTRA", "Done.", { params: { who: "x" } });\n' +
          'userError(Code.FAILED_PRECONDITION, "UNKNOWN", "Hi {name}.", { params: extra });\n' +
          't(ctx, "Hello {name}", { nmae: "x" });\n' +
          'i18n.tArgs(ctx, ".input {$n :number} {{{$n} rows}}", { n: 1 });\n' +
          't(ctx, "Plain", undefined);\n' +
          'forUserWith(1, "C", "Bye {name}", {});\n' +
          'userError(1, "C", "Hi {name}.", opts);\n' +
          't(ctx, "Mixed {a} {b} {} {1x} {c", { b: "x", ...more });\n' +
          't(ctx, "Mixed {a} {b} {} {1x} {c", { ["b"]: "x" });\n' +
          'userError(1, "C", "Hi {name}.", { params });\n',
      },
    ]);
    expect(res.warnings).toEqual([
      'domains/d/h.ts:10: "Bye {name}" reads {name}, which this call does not pass',
      'domains/d/h.ts:13: "Mixed {a} {b} {} {1x} {c" reads {a}, which this call does not pass',
      'domains/d/h.ts:4: "Period {period} is locked." reads {period}, which this call does not pass',
      'domains/d/h.ts:5: this call passes {who}, which "Done." does not read',
      'domains/d/h.ts:7: "Hello {name}" reads {name}, which this call does not pass',
      'domains/d/h.ts:7: this call passes {nmae}, which "Hello {name}" does not read',
    ]);
    expect(res.messages.map((m) => m.msgid)).toContain(".input {$n :number} {{{$n} rows}}");
  });

  it("reads a msgid's placeholders as Go's FromGettext does", () => {
    expect(msgidVariables("Plain")).toEqual(new Set());
    expect(msgidVariables("Field {field} of {a.b-c} is {} {1x} {x y} }{z} {")).toEqual(new Set(["field", "a.b-c", "z"]));
    expect(msgidVariables("{{a}")).toBeUndefined();
    expect(msgidVariables("Count {$n :number}")).toBeUndefined();
    expect(msgidVariables("  .input {$n :number} {{{$n}}}")).toBeUndefined();
    expect(msgidVariables(".NET is {state}")).toEqual(new Set(["state"]));
  });
});

// The MF2 vectors (testdata/i18n/mf2): the Go runtime's T / TArgs output,
// which this runtime reproduces byte for byte from the compiled catalog.
describe("MF2 vectors", () => {
  afterEach(() => i18n.reset());
  it("reproduces the Go runtime", () => {
    const dir = join(TESTDATA, "i18n", "mf2");
    const res = i18n.registerDir(join(dir, "catalogs"));
    expect(res.languages).toEqual(["cs", "de", "en"]);
    expect(res.problems).toEqual([]);
    const v = JSON.parse(readFileSync(join(dir, "vectors.json"), "utf8")) as {
      default_language: string;
      cases: { language: string; msgid: string; args?: Record<string, string | number>; want: string }[];
    };
    expect(v.default_language).toBe(i18n.COMPILE_TIME_DEFAULT_LANGUAGE);
    for (const c of v.cases) {
      expect(i18n.tArgs(ctxWith(c.language), c.msgid, c.args), JSON.stringify(c)).toBe(c.want);
    }
  });
});
