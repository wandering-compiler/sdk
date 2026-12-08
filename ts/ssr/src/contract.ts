// The contract a server bundle keeps with the gateway that renders it:
//
//   globalThis.__ssr.render(url) → Promise<RenderResult>
//
// html is the app's markup (it goes into the shell's mount point), head the
// tags for the document head (title, og:*, twitter:*, canonical), status the
// HTTP status (404 passes through), location the target of a 301/302/303/
// 307/308. A RenderContext collects status, redirect and head while the app
// renders; composeResult turns it into the result.

import { renderSignal } from "./host";

export interface RenderResult {
  html: string;
  head?: string;
  status?: number;
  location?: string;
}

const REDIRECTS = [301, 302, 303, 307, 308];

/** Escapes text and attribute values for HTML. */
export function escapeHTML(s: string): string {
  return s
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;")
    .replace(/'/g, "&#39;");
}

const ATTR_NAME = /^[A-Za-z_:][-A-Za-z0-9_:.]*$/;

function attrs(a: Record<string, string>): string {
  let out = "";
  for (const [k, v] of Object.entries(a)) {
    if (!ATTR_NAME.test(k)) throw new RangeError(`head: ${JSON.stringify(k)} is not an attribute name`);
    out += ` ${k}="${escapeHTML(String(v))}"`;
  }
  return out;
}

/** Collects the document head of one render. */
export class HeadCollector {
  private readonly parts: string[] = [];
  /** Sets the <title> (the last call wins). */
  title(text: string): this {
    const t = `<title>${escapeHTML(text)}</title>`;
    const i = this.parts.findIndex((p) => p.startsWith("<title>"));
    if (i >= 0) this.parts[i] = t;
    else this.parts.push(t);
    return this;
  }
  meta(a: Record<string, string>): this {
    this.parts.push(`<meta${attrs(a)}>`);
    return this;
  }
  link(a: Record<string, string>): this {
    this.parts.push(`<link${attrs(a)}>`);
    return this;
  }
  /** Adds markup as it is: the caller vouches for it. */
  raw(html: string): this {
    this.parts.push(html);
    return this;
  }
  /** Drops everything collected. */
  clear(): void {
    this.parts.length = 0;
  }
  toString(): string {
    return this.parts.join("");
  }
}

/** What the app reads and sets during one render. */
export interface RenderContext {
  readonly url: URL;
  readonly signal: AbortSignal;
  readonly head: HeadCollector;
  /** Sets the response status (100–599). */
  status(code: number): void;
  /** Answers with a redirect instead of the page. */
  redirect(location: string, code?: number): void;
  readonly statusCode: number;
  readonly location: string | undefined;
  /**
   * Forgets the status, redirect and head set so far. An adapter calls it
   * before each pass of a multi-pass render, so the last pass decides and a
   * tag is never doubled.
   */
  reset(): void;
}

/**
 * A path on this host or an http(s) URL. A URL parser strips tabs and
 * newlines, trims spaces and reads `\` as `/`, so any of them (or another
 * control character) is refused anywhere before `//` is checked:
 * `/\t/evil.example` would otherwise become `//evil.example`.
 */
function validLocation(loc: string): boolean {
  // eslint-disable-next-line no-control-regex
  if (loc === "" || /[\x00-\x20\x7f\\]/.test(loc)) return false;
  if (loc.startsWith("/")) return !loc.startsWith("//");
  try {
    const u = new URL(loc);
    return u.protocol === "http:" || u.protocol === "https:";
  } catch {
    return false;
  }
}

/** A fresh context for one render of url (absolute, or a path). */
export function createRenderContext(url: string, signal: AbortSignal = renderSignal()): RenderContext {
  const u = new URL(url, "https://ssr.invalid");
  let code = 200;
  let location: string | undefined;
  const head = new HeadCollector();
  return {
    url: u,
    signal,
    head,
    status(c: number) {
      if (!Number.isInteger(c) || c < 100 || c > 599) throw new RangeError(`status: ${c} is not an HTTP status`);
      code = c;
    },
    redirect(loc: string, c = 307) {
      if (!REDIRECTS.includes(c)) throw new RangeError(`redirect: ${c} is not a redirect status (301, 302, 303, 307, 308)`);
      if (!validLocation(loc)) throw new RangeError(`redirect: ${JSON.stringify(loc)} is not a path or an http(s) URL`);
      code = c;
      location = loc;
    },
    reset() {
      code = 200;
      location = undefined;
      head.clear();
    },
    get statusCode() {
      return code;
    },
    get location() {
      return location;
    },
  };
}

/** The result of a render: the app's html with what ctx collected. */
export function composeResult(ctx: RenderContext, html: string, extraHead = ""): RenderResult {
  const out: RenderResult = { html, head: ctx.head.toString() + extraHead, status: ctx.statusCode };
  if (ctx.location !== undefined) out.location = ctx.location;
  return out;
}
