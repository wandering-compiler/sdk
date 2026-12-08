// What a server bundle needs from its global object and an embedded engine
// may lack. Each piece installs ONLY when the global is missing and records
// its name in globalThis.__ssr_polyfilled, so Node (which has every one of
// them) installs nothing and runs the same bundle unchanged.
//
// The w17 engine (moejs and its web APIs) has URL, URLSearchParams, the
// streams, Headers, AbortController, Event, TextEncoder and queueMicrotask
// natively; it deletes the timers and fetch before the bundle runs. So what
// it gets from here is the virtual clock, MessageChannel and console.
//
// Deliberately NOT provided: fetch, XMLHttpRequest, WebSocket, EventSource,
// localStorage, process, require. A render reads data only through the
// host (hostFetch), never the network.

type Fn = (...args: unknown[]) => unknown;
type Bag = Record<string, unknown>;

const g = globalThis as unknown as Bag;
if (!Array.isArray(g.__ssr_polyfilled)) g.__ssr_polyfilled = [];
const filled = g.__ssr_polyfilled as string[];

function define(name: string, value: unknown): void {
  if (g[name] !== undefined) return;
  Object.defineProperty(g, name, {
    value,
    writable: true,
    configurable: true,
    enumerable: false,
  });
  filled.push(name);
}

interface HostLog {
  log?: (level: number, msg: string) => void;
}

// ---- console → the host's log ------------------------------------------
{
  const host = g.__w17_host as HostLog | undefined;
  if (g.console === undefined && typeof host?.log === "function") {
    const log = host.log.bind(host);
    const fmt = (a: unknown[]) =>
      a
        .map((x) => {
          if (typeof x === "string") return x;
          try {
            return JSON.stringify(x);
          } catch {
            return String(x);
          }
        })
        .join(" ");
    const mk =
      (level: number) =>
      (...a: unknown[]) =>
        log(level, fmt(a));
    const nop = () => {};
    define("console", {
      log: mk(0),
      info: mk(0),
      debug: mk(0),
      trace: mk(0),
      warn: mk(1),
      error: mk(2),
      group: mk(0),
      groupCollapsed: mk(0),
      groupEnd: nop,
      time: nop,
      timeEnd: nop,
    });
  }
}

// ---- timers: a VIRTUAL clock driven by the host --------------------------
// The engine has no event loop for timers. They queue here; when a render's
// promise is still pending and no job is left, the host calls
// __ssr_runTimer(), which moves the virtual clock to the earliest timer and
// runs it (false when none is left). A render therefore never sleeps: a
// 10 s back-off costs nothing. What is still queued when the render settles
// is dropped (__ssr_clearTimers).
if (g.setTimeout === undefined) {
  interface Timer {
    id: number;
    due: number;
    seq: number;
    fn: unknown;
    args: unknown[];
    every: number;
  }
  let q: Timer[] = [];
  let nextId = 1;
  let seq = 0;
  let now = 0;
  const add = (fn: unknown, ms: unknown, args: unknown[], every: boolean) => {
    const d = Math.max(0, Number(ms) || 0);
    const t: Timer = {
      id: nextId++,
      due: now + d,
      seq: seq++,
      fn,
      args,
      every: every ? Math.max(1, d) : 0,
    };
    q.push(t);
    return t.id;
  };
  const clear = (id: unknown) => {
    q = q.filter((t) => t.id !== id);
  };
  define("setTimeout", (fn: unknown, ms?: unknown, ...args: unknown[]) => add(fn, ms, args, false));
  define("setInterval", (fn: unknown, ms?: unknown, ...args: unknown[]) => add(fn, ms, args, true));
  define("setImmediate", (fn: unknown, ...args: unknown[]) => add(fn, 0, args, false));
  define("clearTimeout", clear);
  define("clearInterval", clear);
  define("clearImmediate", clear);
  g.__ssr_runTimer = (): boolean => {
    if (q.length === 0) return false;
    let best = 0;
    for (let i = 1; i < q.length; i++) {
      const a = q[i]!;
      const b = q[best]!;
      if (a.due < b.due || (a.due === b.due && a.seq < b.seq)) best = i;
    }
    const t = q[best]!;
    q.splice(best, 1);
    now = t.due;
    if (t.every) {
      t.due = now + t.every;
      t.seq = seq++;
      q.push(t);
    }
    if (typeof t.fn === "function") (t.fn as Fn)(...t.args);
    return true;
  };
  g.__ssr_clearTimers = (): void => {
    q = [];
  };
}

define("queueMicrotask", (fn: () => void) => {
  void Promise.resolve().then(fn);
});

// ---- performance.now ----------------------------------------------------
if (g.performance === undefined) {
  const t0 = Date.now();
  define("performance", {
    now: () => Date.now() - t0,
    timeOrigin: t0,
    mark() {},
    measure() {},
  });
}

// ---- TextEncoder / TextDecoder (UTF-8 only) -----------------------------
class TE {
  readonly encoding = "utf-8";
  encode(s = ""): Uint8Array {
    const out: number[] = [];
    for (let i = 0; i < s.length; i++) {
      let c = s.charCodeAt(i);
      if (c >= 0xd800 && c <= 0xdbff && i + 1 < s.length) {
        const d = s.charCodeAt(i + 1);
        if (d >= 0xdc00 && d <= 0xdfff) {
          c = 0x10000 + ((c - 0xd800) << 10) + (d - 0xdc00);
          i++;
        } else c = 0xfffd;
      } else if (c >= 0xd800 && c <= 0xdfff) c = 0xfffd;
      if (c < 0x80) out.push(c);
      else if (c < 0x800) out.push(0xc0 | (c >> 6), 0x80 | (c & 63));
      else if (c < 0x10000) out.push(0xe0 | (c >> 12), 0x80 | ((c >> 6) & 63), 0x80 | (c & 63));
      else
        out.push(
          0xf0 | (c >> 18),
          0x80 | ((c >> 12) & 63),
          0x80 | ((c >> 6) & 63),
          0x80 | (c & 63),
        );
    }
    return new Uint8Array(out);
  }
  encodeInto(s: string, dest: Uint8Array) {
    const b = this.encode(s);
    const n = Math.min(b.length, dest.length);
    dest.set(b.subarray(0, n));
    return { read: s.length, written: n };
  }
}
class TD {
  readonly encoding = "utf-8";
  decode(buf?: ArrayBuffer | ArrayBufferView): string {
    if (!buf) return "";
    const b =
      buf instanceof Uint8Array
        ? buf
        : ArrayBuffer.isView(buf)
          ? new Uint8Array(buf.buffer, buf.byteOffset, buf.byteLength)
          : new Uint8Array(buf);
    let s = "";
    for (let i = 0; i < b.length; ) {
      const c = b[i++]!;
      const n = () => (b[i++] ?? 0) & 63;
      let cp: number;
      if (c < 0x80) cp = c;
      else if (c < 0xe0) cp = ((c & 31) << 6) | n();
      else if (c < 0xf0) cp = ((c & 15) << 12) | (n() << 6) | n();
      else cp = ((c & 7) << 18) | (n() << 12) | (n() << 6) | n();
      s += String.fromCodePoint(cp);
    }
    return s;
  }
}
define("TextEncoder", TE);
define("TextDecoder", TD);

// ---- Event / EventTarget / AbortController ------------------------------
class Ev {
  type: string;
  defaultPrevented = false;
  target: unknown = null;
  constructor(type: string) {
    this.type = type;
  }
  preventDefault() {
    this.defaultPrevented = true;
  }
  stopPropagation() {}
  stopImmediatePropagation() {}
}
class ET {
  private l = new Map<string, Set<Fn>>();
  addEventListener(t: string, fn: Fn) {
    if (!fn) return;
    let set = this.l.get(t);
    if (!set) this.l.set(t, (set = new Set()));
    set.add(fn);
  }
  removeEventListener(t: string, fn: Fn) {
    this.l.get(t)?.delete(fn);
  }
  dispatchEvent(e: Ev) {
    e.target = this;
    for (const fn of [...(this.l.get(e.type) ?? [])]) fn.call(this, e);
    const on = (this as unknown as Bag)["on" + e.type];
    if (typeof on === "function") (on as Fn).call(this, e);
    return !e.defaultPrevented;
  }
}
class AS extends ET {
  aborted = false;
  reason: unknown = undefined;
  onabort: Fn | null = null;
  throwIfAborted() {
    if (this.aborted) throw this.reason;
  }
  static abort(reason?: unknown) {
    const c = new AC();
    c.abort(reason);
    return c.signal;
  }
  static timeout(ms: number) {
    const c = new AC();
    (g.setTimeout as Fn)(() => c.abort(new Error("TimeoutError")), ms);
    return c.signal;
  }
  static any(signals: AS[]) {
    const c = new AC();
    for (const s of signals) {
      if (s.aborted) {
        c.abort(s.reason);
        break;
      }
      s.addEventListener("abort", () => c.abort(s.reason));
    }
    return c.signal;
  }
}
class AC {
  readonly signal = new AS();
  abort(reason?: unknown) {
    if (this.signal.aborted) return;
    this.signal.aborted = true;
    this.signal.reason = reason ?? new Error("AbortError");
    this.signal.dispatchEvent(new Ev("abort"));
  }
}
define("Event", Ev);
define("EventTarget", ET);
define("AbortSignal", AS);
define("AbortController", AC);

// ---- MessageChannel ------------------------------------------------------
// react-dom/server's browser build schedules work with it at module load. A
// message is a macrotask, so it rides the virtual timer queue.
class MP extends ET {
  other: MP | null = null;
  onmessage: Fn | null = null;
  postMessage(data: unknown) {
    const to = this.other;
    (g.setTimeout as Fn)(() => to?.dispatchEvent(Object.assign(new Ev("message"), { data })), 0);
  }
  start() {}
  close() {
    this.other = null;
  }
}
class MC {
  readonly port1 = new MP();
  readonly port2 = new MP();
  constructor() {
    this.port1.other = this.port2;
    this.port2.other = this.port1;
  }
}
define("MessageChannel", MC);

export {};
