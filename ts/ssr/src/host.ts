// hostFetch: the fetch a server render reads its data through. The engine
// gives the bundle one host function, __w17_host.fetch, which the Go gateway
// answers in process through its own HTTP handler and middleware: no
// network, no TCP. A render is anonymous, so only the headers that describe
// the body and the wanted answer go out; a credential never does.

/** What the engine's host function answers. */
export interface HostResponse {
  status: number;
  headers: Record<string, string>;
  body: string;
}

/** The host the engine installs as globalThis.__w17_host. */
export interface W17Host {
  fetch(
    method: string,
    url: string,
    headers: Record<string, string>,
    body: string | null,
  ): Promise<HostResponse>;
  log?(level: number, msg: string): void;
}

/** The only request headers a render sends (lower-case). */
export const ALLOWED_HEADERS: readonly string[] = ["accept", "content-type", "accept-language"];

function host(): W17Host | undefined {
  const h = (globalThis as { __w17_host?: W17Host }).__w17_host;
  return h && typeof h.fetch === "function" ? h : undefined;
}

/** Reports whether the bundle runs inside the w17 engine (a host is installed). */
export function hasHost(): boolean {
  return host() !== undefined;
}

let never: AbortSignal | undefined;

/**
 * The current render's signal: the engine aborts it at the render's soft
 * deadline, so a multi-pass render stops fetching and returns what it has.
 * Outside the engine it is a signal that never aborts.
 */
export function renderSignal(): AbortSignal {
  const s = (globalThis as { __w17_render_signal?: AbortSignal }).__w17_render_signal;
  if (s) return s;
  return (never ??= new AbortController().signal);
}

function abortError(reason: unknown): Error {
  if (reason instanceof Error) return reason;
  const e = new Error(typeof reason === "string" ? reason : "The operation was aborted.");
  e.name = "AbortError";
  return e;
}

type HeadersLike = Headers | Record<string, string> | [string, string][] | undefined | null;

function headerPairs(h: HeadersLike): [string, string][] {
  if (!h) return [];
  if (Array.isArray(h)) return h;
  if (typeof (h as Headers).forEach === "function" && typeof (h as Headers).get === "function") {
    const out: [string, string][] = [];
    (h as Headers).forEach((v, k) => out.push([k, v]));
    return out;
  }
  return Object.entries(h as Record<string, string>);
}

/** Keeps the allowed headers only; everything else is dropped. */
export function filterHeaders(...sources: HeadersLike[]): Record<string, string> {
  const out: Record<string, string> = {};
  for (const src of sources) {
    for (const [k, v] of headerPairs(src)) {
      const name = k.toLowerCase();
      if (ALLOWED_HEADERS.includes(name)) out[name] = String(v);
    }
  }
  return out;
}

/** The read-only headers of a HostFetchResponse. */
export class ResponseHeaders {
  private readonly m = new Map<string, string>();
  constructor(init: Record<string, string>) {
    for (const [k, v] of Object.entries(init)) this.m.set(k.toLowerCase(), v);
  }
  get(name: string): string | null {
    return this.m.get(name.toLowerCase()) ?? null;
  }
  has(name: string): boolean {
    return this.m.has(name.toLowerCase());
  }
  forEach(cb: (value: string, key: string, parent: ResponseHeaders) => void): void {
    for (const [k, v] of this.m) cb(v, k, this);
  }
  entries(): IterableIterator<[string, string]> {
    return this.m.entries();
  }
  keys(): IterableIterator<string> {
    return this.m.keys();
  }
  values(): IterableIterator<string> {
    return this.m.values();
  }
  [Symbol.iterator](): IterableIterator<[string, string]> {
    return this.m.entries();
  }
}

/**
 * A Response-like answer. Not the engine's Response: its body methods settle
 * on an event loop a render never runs. Every method here settles at once.
 */
export class HostFetchResponse {
  readonly ok: boolean;
  readonly statusText = "";
  readonly redirected = false;
  readonly type = "basic";
  readonly body = null;
  readonly headers: ResponseHeaders;
  bodyUsed = false;
  constructor(
    readonly status: number,
    headers: Record<string, string>,
    private readonly text_: string,
    readonly url: string,
  ) {
    this.ok = status >= 200 && status < 300;
    this.headers = new ResponseHeaders(headers);
  }
  private take(): string {
    if (this.bodyUsed) throw new TypeError("Body has already been consumed.");
    this.bodyUsed = true;
    return this.text_;
  }
  text(): Promise<string> {
    try {
      return Promise.resolve(this.take());
    } catch (e) {
      return Promise.reject(e instanceof Error ? e : new TypeError(String(e)));
    }
  }
  json(): Promise<unknown> {
    return this.text().then((t) => JSON.parse(t) as unknown);
  }
  arrayBuffer(): Promise<ArrayBuffer> {
    return this.text().then((t) => {
      const b = new TextEncoder().encode(t);
      const out = new ArrayBuffer(b.byteLength);
      new Uint8Array(out).set(b);
      return out;
    });
  }
  clone(): HostFetchResponse {
    if (this.bodyUsed) throw new TypeError("Body has already been consumed.");
    const h: Record<string, string> = {};
    this.headers.forEach((v, k) => (h[k] = v));
    return new HostFetchResponse(this.status, h, this.text_, this.url);
  }
}

type FetchInput = string | URL | { url: string; method?: string; headers?: HeadersLike };

interface FetchInit {
  method?: string;
  headers?: HeadersLike;
  body?: unknown;
  signal?: AbortSignal | null;
}

/**
 * A fetch over the engine's host. Relative URLs (`/api/...`) stay relative;
 * an absolute one is passed as it is, and the gateway refuses what is not
 * its own API. Only Accept, Content-Type and Accept-Language are sent.
 */
export function hostFetch(input: FetchInput, init?: FetchInit): Promise<HostFetchResponse> {
  const h = host();
  if (!h) return Promise.reject(new TypeError("hostFetch: no w17 host (not inside the SSR engine)"));
  let url: string;
  let req: { url: string; method?: string; headers?: HeadersLike } | undefined;
  if (typeof input === "string") url = input;
  else if (input instanceof URL) url = input.href;
  else {
    req = input;
    url = input.url;
  }
  const method = (init?.method ?? req?.method ?? "GET").toUpperCase();
  const headers = filterHeaders(req?.headers, init?.headers);
  let body: string | null = null;
  if (init?.body !== undefined && init.body !== null) {
    if (typeof init.body !== "string") {
      return Promise.reject(new TypeError("hostFetch: only a string body is supported"));
    }
    body = init.body;
  }
  const signal = init?.signal ?? undefined;
  if (signal?.aborted) return Promise.reject(abortError(signal.reason));
  return new Promise<HostFetchResponse>((resolve, reject) => {
    let done = false;
    const onAbort = () => {
      if (done) return;
      done = true;
      reject(abortError(signal?.reason));
    };
    signal?.addEventListener("abort", onAbort);
    h.fetch(method, url, headers, body).then(
      (r) => {
        signal?.removeEventListener("abort", onAbort);
        if (done) return;
        done = true;
        resolve(new HostFetchResponse(r.status, r.headers ?? {}, r.body ?? "", url));
      },
      (e: unknown) => {
        signal?.removeEventListener("abort", onAbort);
        if (done) return;
        done = true;
        reject(e instanceof Error ? e : new TypeError(String(e)));
      },
    );
  });
}
