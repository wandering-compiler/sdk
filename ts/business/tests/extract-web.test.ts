// The web extractor against the shared fixture (testdata/i18nextract-web): an app beside its generated
// client, reaching it every way an app does.

import { mkdtempSync, mkdirSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join, resolve } from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import { collectWeb, harvestWeb, isWebSource } from "../src/extract-web.ts";

const TESTDATA = process.env.W17_SDK_TESTDATA || resolve(import.meta.dirname, "../../../testdata");
const ROOT = join(TESTDATA, "i18nextract-web");

const dirs: string[] = [];
afterEach(() => {
  for (const d of dirs.splice(0)) rmSync(d, { recursive: true, force: true });
});

/** The sentences and warnings of an app of these files, its client at api/. */
function read(files: Record<string, string>, clients = ["api"]) {
  const root = mkdtempSync(join(tmpdir(), "web-"));
  dirs.push(root);
  for (const [p, body] of Object.entries(files)) {
    mkdirSync(dirname(join(root, p)), { recursive: true });
    writeFileSync(join(root, p), body);
  }
  const res = harvestWeb(root, clients, ["."], collectWeb(root, ["api"], ["."]));
  return { msgids: res.messages.map((m) => m.msgid), warnings: res.warnings, broken: res.broken, messages: res.messages };
}

describe("web extractor", () => {
  it("reads the app's sentences and nobody else's", () => {
    const files = collectWeb(ROOT, ["app/api"], ["app"]);
    expect(files).toEqual(["app/src/copy.ts", "app/src/page.tsx", "app/src/views/Card.svelte", "app/src/views/Cart.vue"]);
    const got = harvestWeb(ROOT, ["app/api"], ["app"], files);
    expect(got.messages).toEqual([
      { msgid: "A prop", locations: ["app/src/page.tsx:8"] },
      { msgid: "After an apostrophe", locations: ["app/src/views/Cart.vue:10"] },
      { msgid: "Buy", locations: ["app/src/views/Card.svelte:7"] },
      { msgid: "Buy now", locations: ["app/src/views/Card.svelte:7"] },
      { msgid: "Cart", locations: ["app/src/views/Cart.vue:4"] },
      { msgid: "Cell", locations: ["app/src/page.tsx:10"] },
      { msgid: "Close", locations: ["app/src/page.tsx:19"] },
      { msgid: "Customers", locations: ["app/src/copy.ts:5"] },
      { msgid: "Direct", locations: ["app/src/page.tsx:23"] },
      { msgid: "Orders", locations: ["app/src/copy.ts:5"] },
      { msgid: "Save changes", locations: ["app/src/page.tsx:19"] },
      { msgid: "Total: {n}", locations: ["app/src/page.tsx:18"] },
      { msgid: "Welcome, {name}", locations: ["app/src/page.tsx:17"] },
      { msgid: "Your cart", locations: ["app/src/views/Cart.vue:9"] },
      { msgid: "{n} items", locations: ["app/src/views/Cart.vue:10"] },
    ]);
    expect(got.warnings.map((w) => w.split(": ")[0])).toEqual(["app/src/copy.ts:6", "app/src/page.tsx:18", "app/src/page.tsx:18"]);
  });

  it("reads a destructured translator prop typed by its props", () => {
    const got = read({
      "a.tsx": `import type { TranslateFn } from "./api";
interface Props { t: TranslateFn; n: string }
export const A = ({ t }: Props) => <b>{t("From an interface")}</b>;
export function B({ t: tt }: { t: TranslateFn }) { return tt("From a literal"); }
`,
    });
    expect(got.msgids).toEqual(["From a literal", "From an interface"]);
  });

  it("lets a local name hide the client's", () => {
    const got = read({
      "a.ts": `import { t, useT } from "./api";
export function a() { const t = (x: string, y: string) => x + y; return t("cs", "Local"); }
export function b() { for (const t of [String]) t("Loop"); }
export function c() { const t = useT(); return () => t("Closure"); }
export const d = t("cs", "Outer");
`,
    });
    expect(got.msgids).toEqual(["Closure", "Outer"]);
  });

  it("follows re-exports, and stops on a cycle", () => {
    const got = read({
      "i18n.ts": `export * from "./loop";\nexport { t as translate } from "./api";`,
      "loop.ts": `export * from "./i18n";`,
      "a.ts": `import { translate, missing } from "./i18n";\ntranslate("cs", "Through"); missing("x");`,
    });
    expect(got.msgids).toEqual(["Through"]);
  });

  it("follows a hook of the app's own around useT", () => {
    const got = read({
      "hooks.ts": `import { useT, type TranslateFn } from "./api";
export function useCopy() { const lang = "cs"; const t = useT(lang); return t; }
export const useShort = () => useT("cs");
export const useTyped = (): TranslateFn => make();
export function useOther() { return (s: string) => s; }`,
      "a.ts": `import { useCopy, useShort, useTyped, useOther } from "./hooks";
const a = useCopy(); a("Block");
const b = useShort(); b("Arrow");
const c = useTyped(); c("Typed");
const d = useOther(); d("Not a translation");
function useLocal() { return useCopy(); }
const e = useLocal(); e("Local");`,
    });
    expect(got.msgids).toEqual(["Arrow", "Block", "Local", "Typed"]);
  });

  it("resolves a constant imported from another directory", () => {
    const got = read({
      "copy/labels.ts": `export const SAVE = "Save it";`,
      "pages/a.ts": `import { t } from "../api";\nimport { SAVE as LABEL } from "../copy/labels";\nt("cs", LABEL);`,
    });
    expect(got.msgids).toEqual(["Save it"]);
  });

  it("reads a constant of its own file only", () => {
    const got = read({
      "p/customers.tsx": `import { t } from "../api";\nconst TITLE = "Customers page"; const label = "btn"; t("cs", TITLE);`,
      "p/orders.tsx": `import { t } from "../api";
const TITLE = "Orders page"; const own = "Outer"; t("cs", TITLE);
export const B = ({ label, own }: { label: string; own: string }) => t("cs", label) + t("cs", own);
export function C() { const own = "Inner"; return t("cs", own); }`,
    });
    expect(got.msgids).toEqual(["Customers page", "Inner", "Orders page"]);
  });

  it("reads every branch of a conditional and every entry of a table", () => {
    const got = read({
      "a.ts": `import { t, msg } from "./api";
const STATUS = { open: "Open", closed: "Closed" } as const;
export const a = (on: boolean, s: "open") => t("cs", on ? "On" : "Off") + t("cs", STATUS[s]) + t("cs", STATUS.open);
export const b = (s: string) => t("cs", s || "Unnamed") + msg(s ? "Marked" : s);`,
    });
    expect(got.msgids).toEqual(["Closed", "Marked", "Off", "On", "Open", "Unnamed"]);
    expect(got.warnings.map((w) => w.split(": ")[0])).toEqual(["a.ts:4"]);
  });

  it("follows a translator through the shapes frameworks give it", () => {
    const got = read({
      "server.ts": `import { translator, type TranslateFn } from "./api";
export async function getT() { return translator("cs"); }
export const typed = async (): Promise<TranslateFn> => make();
export default function useDefault() { return { t: translator("cs"), lang: "cs" }; }`,
      "page.tsx": `import React, { useMemo, memo, type FC } from "react";
import useCopy, { getT, typed } from "./server";
import { translator, useT, type TranslateFn } from "./api";
interface P { t: TranslateFn; n: number }
export default async function Page() { const t = await getT(); const u = await typed(); return <b title={u("Typed promise")}>{t("Awaited")}</b>; }
export const A = (props: P) => <b>{props.t("Props object")}</b>;
export const B: FC<P> = ({ t }) => <b>{t("FC")}</b>;
export const C = memo<P>(function C(p) { return <b>{p.t("Memo")}</b>; });
export function D() { const t = useMemo(() => translator("cs"), []); const { t: u } = useCopy(); return t("useMemo") + u("Destructured"); }
export const E = ({ t }: { t: ReturnType<typeof useT> }) => t("ReturnType");
export const F = ({ t }: { t: (s: string) => string }) => t("Not one");`,
      "A.vue": `<script setup lang="ts">
import { computed } from "vue";
import { translator, type TranslateFn } from "./api";
const props = defineProps<{ t: TranslateFn }>();
const tr = computed(() => translator("cs"));
tr.value("Computed");
</script>
<template><b>{{ props.t("Vue prop") }} {{ tr("Unwrapped") }}</b></template>`,
      "B.svelte": `<script>
  import { translator } from "./api";
  export let lang;
  $: t = translator(lang);
</script>
<b>{t("Reactive")}</b>`,
      "C.svelte": `<script>
  import { translator } from "./api";
  const t = $derived.by(() => translator("cs"));
</script>
<b>{t("Derived by")}</b>`,
    });
    expect(got.msgids).toEqual(
      ["Typed promise", "Awaited", "Props object", "FC", "Memo", "useMemo", "Destructured", "ReturnType", "Computed", "Vue prop", "Unwrapped", "Reactive", "Derived by"].sort(),
    );
  });

  it("reads the names a Vue component's options and props give its template", () => {
    const head = `import { translator, useT, type TranslateFn } from "./api";`;
    const got = read({
      "a.vue": `<script setup lang="ts">${head} const props = defineProps<{ t: TranslateFn }>();</script><template>{{ t("Props") }}</template>`,
      "b.vue": `<script>${head} export default { setup() { return { t: useT() }; } }</script><template>{{ t("Setup") }}</template>`,
      "c.vue": `<script>${head} export default { computed: { t() { return translator(this.lang); }, other() { return 1; } } }</script><template>{{ t("Computed") }}{{ other("No") }}</template>`,
      "d.svelte": `<script>import { derived } from "svelte/store"; ${head} const t = derived(lang, ($l) => translator($l));</script>{$t("Store")}`,
    });
    expect(got.msgids).toEqual(["Computed", "Props", "Setup", "Store"]);
  });

  it("reads nested tables and enums", () => {
    const got = read({
      "copy.ts": `export const TITLE = "Of a module"; export enum L { Save = "Save", N = 1 }`,
      "a.ts": `import { t, msg } from "./api"; import * as copy from "./copy"; import { L } from "./copy";
const C = { header: { title: "Nested" }, list: [{ label: "First" }, { label: "Second" }] } as const;
const S = { open: { label: "Open" }, "in use": { label: "In use" } };
t("cs", C.header.title); t("cs", S[s].label); t("cs", L.Save); t("cs", copy.TITLE); msg(C.list[0].label);`,
    });
    expect(got.msgids).toEqual(["First", "In use", "Nested", "Of a module", "Open", "Save", "Second"]);
    expect(got.warnings).toEqual([]);
  });

  it("resolves a referenced tsconfig, a module's namespace and a package not on disk", () => {
    const got = read(
      {
        "tsconfig.json": `{ "files": [], "references": [{ "path": "./tsconfig.node.json" }, { "path": "./tsconfig.app.json" }] }`,
        "tsconfig.app.json": `{ "compilerOptions": { "paths": { "@client": ["./api/index.ts"] } } }`,
        "i18n.ts": `export * from "./api"; export * as api from "./api"; export const msg = (s: string) => s;`,
        "a.ts": `import { t } from "@client"; import * as i from "./i18n"; import { api, msg } from "./i18n"; import { t as u } from "@acme/client";
t("cs", "Paths"); i.t("cs", "Module"); api.t("cs", "Exported namespace"); u("cs", "Package"); msg("Hidden by a local export");
export const f = function t() { return t("cs", "Its own name"); };`,
        "b.ts": `import { useT, type TranslateFn } from "./api"; interface Base { t: TranslateFn } interface P extends Base { n: number }
export const A = (p: P) => p.t("Inherited");
function useCopy() { if (x) { return useT(); } try { return null; } catch { return null; } }
useCopy()("Early return");`,
      },
      ["api=@acme/client"],
    );
    expect(got.msgids).toEqual(["Early return", "Exported namespace", "Inherited", "Module", "Package", "Paths"]);
  });

  it("does not take a component's data for a script that does not parse", () => {
    const got = read({
      "a.svelte": `<script>import { t } from "./api";</script><svelte:head><script type="application/ld+json">{"@context":"x","@type":"y"}</script>
{@html \`<script type="application/ld+json">\${JSON.stringify(schema)}</script>\`}</svelte:head>{t("cs", "Title")}`,
      "b.vue": `<script src="./a.js"/><script setup>import { t } from "./api";</script><template>{{ t("cs", "After") }}</template>`,
    });
    expect(got.broken).toEqual([]);
    expect(got.msgids).toEqual(["After", "Title"]);
  });

  it("reads large and self-referential sources in time", () => {
    const fields = "abcdefghijkl".split("").map((c) => `${c}: N;`).join(" ");
    const chain = Array.from({ length: 40 }, (_, i) => `const s${i + 1} = q ? s${i} : s${i};`).join("\n");
    const got = read({
      "types.ts": `import { t } from "./api"; interface N { ${fields} } export const f = (n: N) => n.x();
const s0 = "Chained";\n${chain}\nt("cs", s40); const a = b, b = a, c = { d: c.d }; t("cs", a); t("cs", c.d);`,
      "data.ts": `export const s = ${Array(20000).fill('"abc"').join(" +\n")}; export const q = z${".where(1)".repeat(5000)};`,
      "big.vue": `<script setup>import { useT } from "./api"; const t = useT();</script>\n<template>\n${Array.from({ length: 5000 }, (_, i) => `<p>{{ t("Line ${i}") }}</p>`).join("\n")}\n</template>`,
    });
    expect(got.msgids).toHaveLength(5001);
    expect(got.messages.find((m) => m.msgid === "Line 4999")?.locations).toEqual(["big.vue:5002"]);
  }, 20_000);

  it("says which file it could not read", () => {
    const got = read({ "a.ts": `import { t } from "./api";\nt("cs", "Lost"`, "other.js": `type X = <<<` });
    expect(got.broken).toEqual(["a.ts"]);
  });

  it("reads a Vue component written with an options object", () => {
    const got = read({
      "A.vue": `<script>
import { useT } from "./api";
export default { setup() { const t = useT(); return { t }; } };
</script>
<template><b>{{ t("Options") }}</b></template>`,
    });
    expect(got.messages).toEqual([{ msgid: "Options", locations: ["A.vue:5"] }]);
  });

  it("knows a source from a test and a declaration", () => {
    expect(["a.ts", "a.jsx", "a.vue", "a.svelte", "a.mjs"].every(isWebSource)).toBe(true);
    expect(["a.d.ts", "a.test.tsx", "a.spec.js", "a.stories.tsx", "a.json", "a.css"].some(isWebSource)).toBe(false);
  });
});
