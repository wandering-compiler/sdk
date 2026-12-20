// Runs the built fixture bundles under Node the way the Go engine runs them:
// a fresh vm context with what the engine provides natively (URL, the
// encoders, AbortController, Event, structuredClone, queueMicrotask) and
// without timers, fetch or console; the stub __w17_host answers like the Go
// tests' fake host. It renders a few URLs per bundle, checks the answers and
// prints the HTML sizes.
//
// It also writes, next to each bundle, what the build check
// (go/lib/ssr/cmd/w17-ssrcheck) compares moejs with: <name>.answers.json
// (every API answer Node's renders got) and <name>.node.json (Node's page of
// each route of `routes` below).
import { readFileSync, writeFileSync } from "node:fs";
import vm from "node:vm";

const bundles = new URL("../../go/lib/ssr/moejs/testdata/bundles/", import.meta.url);
const origin = "https://www.example.test";
// The routes the Go test checks (its route list `/`, `/widgets/*` with the
// sample `w7`, `/missing`, `/old`).
const routes = ["/", "/widgets/w7", "/missing", "/old"];

const widget = (id) => ({ id, name: `Widget ${id}`, price: 1234.5, createdAt: "2026-01-02T03:04:05Z" });

function answer(method, url) {
  const u = new URL(url, "https://gateway.invalid");
  if (method === "GET" && u.pathname === "/api/v1/widgets" && u.searchParams.get("page") === "1") {
    return { status: 200, body: { items: Array.from({ length: 25 }, (_, i) => widget(`w${i + 1}`)), nextPageToken: "p2" } };
  }
  const m = /^\/api\/v1\/widgets\/([^/]+)$/.exec(u.pathname);
  if (method === "GET" && m) return { status: 200, body: widget(m[1]) };
  return { status: 404, body: { code: "NOT_FOUND" } };
}

function load(name) {
  const calls = [];
  const answers = new Map();
  const ctx = vm.createContext({
    URL,
    URLSearchParams,
    TextEncoder,
    TextDecoder,
    AbortController,
    AbortSignal,
    Event,
    EventTarget,
    structuredClone,
    queueMicrotask,
    __w17_host: {
      fetch(method, url, headers, body) {
        calls.push({ method, url, headers, body });
        const a = answer(method, url);
        const u = new URL(url, "https://gateway.invalid");
        const res = { status: a.status, headers: { "content-type": "application/json" }, body: JSON.stringify(a.body) };
        answers.set(`${method} ${u.pathname}${u.search}`, { method, url: u.pathname + u.search, ...res });
        return Promise.resolve(res);
      },
      log(level, msg) {
        console.log(`[${name} log ${level}] ${msg}`);
      },
    },
  });
  vm.runInContext("delete globalThis.console", ctx);
  vm.runInContext(readFileSync(new URL(name, bundles), "utf8"), ctx, { filename: name });
  return { ctx, calls, answers };
}

async function render({ ctx }, url) {
  let out;
  let err;
  ctx.__ssr.render(url).then(
    (v) => (out = v),
    (e) => (err = e),
  );
  for (let i = 0; i < 10000 && out === undefined && err === undefined; i++) {
    await new Promise((r) => setImmediate(r));
    if (out === undefined && err === undefined && !ctx.__ssr_runTimer()) await new Promise((r) => setImmediate(r));
  }
  if (err) throw err;
  if (out === undefined) throw new Error(`${url}: the render never settled`);
  ctx.__ssr_clearTimers();
  return out;
}

function expect(cond, msg) {
  if (!cond) {
    console.error("FAIL: " + msg);
    process.exitCode = 1;
  }
}

for (const name of ["react.js", "vue.js", "svelte.js"]) {
  const b = load(name);
  const home = await render(b, "https://www.example.test/");
  expect(home.status === 200, `${name} /: status ${home.status}`);
  expect(home.html.includes("Widget w25") && home.html.includes("$1,234.50") && home.html.includes("Jan 2, 2026"), `${name} /: data missing`);
  expect(home.head.includes("<title>Widgets</title>"), `${name} /: head ${home.head}`);
  const again = await render(b, "https://www.example.test/");
  expect(again.html === home.html, `${name}: not deterministic`);
  const detail = await render(b, "https://www.example.test/widgets/w7");
  expect(detail.html.includes("<h2>Widget w7</h2>") && detail.head.includes("Widget w7"), `${name} /widgets/w7`);
  const missing = await render(b, "https://www.example.test/missing");
  expect(missing.status === 404 && missing.head.includes("noindex"), `${name} /missing: ${missing.status}`);
  const old = await render(b, "https://www.example.test/old");
  expect(old.status === 307 && old.location === "/", `${name} /old: ${old.status} ${old.location}`);
  const leaked = b.calls.filter((c) => Object.keys(c.headers).some((k) => !["accept", "content-type", "accept-language"].includes(k)));
  expect(leaked.length === 0, `${name}: a header outside the allowed three reached the host`);
  const pages = [];
  for (const r of routes) {
    try {
      const p = await render(b, origin + r);
      pages.push({ url: origin + r, html: p.html, head: p.head ?? "", status: p.status ?? 200, location: p.location ?? "", error: "" });
    } catch (e) {
      pages.push({ url: origin + r, html: "", head: "", status: 0, location: "", error: String(e?.stack ?? e) });
    }
  }
  const base = name.replace(/\.js$/, "");
  writeFileSync(new URL(`${base}.answers.json`, bundles), JSON.stringify({ answers: [...b.answers.values()] }, null, 1) + "\n");
  writeFileSync(new URL(`${base}.node.json`, bundles), JSON.stringify({ engine: `node ${process.version}`, pages }, null, 1) + "\n");
  const size = readFileSync(new URL(name, bundles)).length;
  console.log(
    `${name}: bundle ${(size / 1024).toFixed(1)} KiB; html / ${home.html.length} B, /widgets/w7 ${detail.html.length} B; host calls ${b.calls.length}; polyfilled ${JSON.stringify(b.ctx.__ssr_polyfilled)}`,
  );
}
if (process.exitCode) console.error("check failed");
else console.log("check ok");
