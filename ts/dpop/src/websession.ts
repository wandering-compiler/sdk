// A fetch wrapper for a browser WEB SESSION: the session's token lives in the
// gateway's HttpOnly cookie, never in script. Every request says it is a web
// client (`W17-Client: web`), sends the cookie (same origin only), and — while
// a session is held — carries a DPoP proof whose `ath` is the hash of that
// cookie's token. The gateway lifts the cookie into the credential only beside
// that header AND such a proof, so a page on another origin, a forged form or
// a stolen cookie alone authenticates nothing.
//
// The hash comes from the mint: in web mode the gateway answers a sign-in with
// the token's hash where the token would be (and sets the cookie). It is not a
// secret — it proves nothing without the device key — and the caller stores it
// as it would a token, under a key of its own.
//
// Not exported from index.ts: a client that does not ask for web sessions
// ships nothing of this.

import {
  DpopOriginError,
  DpopRefusedError,
  HEADER_NONCE,
  HEADER_PROOF,
  isUseNonceChallenge,
  MAX_REFUSAL_BODY,
  type DpopFetch,
  type DpopRequestInit,
  type RefusalReason,
} from "./fetch";
import { dpopKey, loadOrCreateKey, type DpopKey, type KeyStore } from "./key";
import { newJTI, normalizeHTU, signClaims, type ProofClaims } from "./proof";

/** The header that asks the gateway for the web-session (cookie) mode. */
export const HEADER_CLIENT = "W17-Client";
/** Its one value. */
export const CLIENT_WEB = "web";

/**
 * Returns the `ath` of the session's token (what the mint answered in place of
 * the token), or nothing when no session is held. Called once per request,
 * synchronously, before the request's first await.
 */
export type AthSource = () => string | null | undefined;

/** Options of {@link createWebSessionFetch}. */
export interface WebSessionFetchOptions {
  /**
   * The origins (`scheme://host[:port]`) requests may go to: the page's own,
   * since the cookie is sent only same-origin. A request to any other origin
   * throws {@link DpopOriginError} before anything is sent.
   */
  origins: readonly string[];
  /** Where the device key lives. Loaded (or made) on the first request that signs. */
  keyStore: KeyStore;
  /** The session's ath. Omitted: no request carries a bound proof. */
  getAth?: AthSource;
  /** Paths whose requests are mint calls (see {@link DpopRequestInit.mint}). */
  mintPaths?: readonly string[];
  /** The fetch that sends. Default `globalThis.fetch`. */
  fetch?: typeof fetch;
  /** The clock proofs take iat from, for tests. Default `Date.now`. */
  now?: () => number;
}

/** The normalised origin of a configured value, or undefined. */
function configuredOrigin(o: string): string | undefined {
  let u: URL;
  try {
    u = new URL(o);
  } catch {
    return undefined;
  }
  if (
    (u.protocol !== "http:" && u.protocol !== "https:") ||
    u.username !== "" ||
    u.password !== "" ||
    u.pathname !== "/" ||
    u.search !== "" ||
    u.hash !== "" ||
    !/^[a-z][a-z0-9+.-]*:\/\/[^/?#]+\/?$/i.test(o)
  ) {
    return undefined;
  }
  return u.origin;
}

/** Reads a body up to `limit` bytes; undefined when longer or unreadable. */
async function readCapped(body: ReadableStream<Uint8Array> | null, limit: number) {
  if (!body) return "";
  const reader = body.getReader();
  const chunks: Uint8Array[] = [];
  let size = 0;
  try {
    for (;;) {
      const { done, value } = await reader.read();
      if (done) break;
      size += value.byteLength;
      if (size > limit) {
        void reader.cancel().catch(() => undefined);
        return undefined;
      }
      chunks.push(value);
    }
  } catch {
    return undefined;
  }
  const all = new Uint8Array(size);
  let o = 0;
  for (const c of chunks) {
    all.set(c, o);
    o += c.byteLength;
  }
  return new TextDecoder().decode(all);
}

/** The refusal reason a 401/403 JSON envelope names, as fetch.ts reads it. */
async function refusalReason(resp: Response): Promise<RefusalReason | undefined> {
  if (resp.status !== 401 && resp.status !== 403) return undefined;
  if (!/\bjson\b/i.test(resp.headers.get("Content-Type") ?? "")) return undefined;
  try {
    const text = await readCapped(resp.clone().body, MAX_REFUSAL_BODY);
    if (text === undefined) return undefined;
    const env = JSON.parse(text) as { error?: { details?: unknown } } | null;
    const details = env?.error?.details;
    if (!Array.isArray(details)) return undefined;
    for (const d of details as unknown[]) {
      const code = (d as { code?: unknown } | null)?.code;
      if (code === "DEVICE_REVOKED" || code === "SESSION_EXPIRED") return code;
    }
  } catch {
    // not a refusal this client recognises
  }
  return undefined;
}

/**
 * Wraps fetch for a web session on a DPoP-protected, same-origin API.
 *
 * Every request to one of `origins` is sent with `W17-Client: web` and
 * `credentials: "same-origin"`, and never with an `Authorization` header (one
 * the caller set is removed: it would win over the cookie). While `getAth`
 * answers a hash, the request carries a proof with that `ath`; a mint call
 * (`{ mint: true }` or a path in `mintPaths`) carries an unbound proof — no
 * `ath` — whatever `getAth` answers, since the gateway mints only for a
 * request that presents no credential; any other request carries no proof
 * and is anonymous. Nonces are followed and a stale one is retried once, as
 * {@link createDpopFetch} does; a refusal naming DEVICE_REVOKED or
 * SESSION_EXPIRED throws {@link DpopRefusedError}.
 *
 * `getAth` is read synchronously when the call is made: a caller that ends
 * the session right after starting a request (a logout) still sends that
 * request with the session's hash.
 */
export function createWebSessionFetch(opts: WebSessionFetchOptions): DpopFetch {
  const allowed = new Set<string>();
  if (opts.origins.length === 0)
    throw new Error("dpop: createWebSessionFetch needs at least one origin");
  for (const o of opts.origins) {
    const n = configuredOrigin(o);
    if (!n) throw new Error(`dpop: origin ${JSON.stringify(o)} is not scheme://host[:port]`);
    allowed.add(n);
  }
  const mintPaths = new Set<string>();
  for (const p of opts.mintPaths ?? []) {
    if (!p.startsWith("/") || /[?#]/.test(p)) {
      throw new Error(`dpop: mint path ${JSON.stringify(p)} is not a path starting with /`);
    }
    mintPaths.add(new URL(p, "http://x").pathname);
  }
  const store = opts.keyStore;
  const send =
    opts.fetch ?? ((input: RequestInfo | URL, init?: RequestInit) => globalThis.fetch(input, init));
  const nonces = new Map<string, string>();
  let keyPromise: Promise<DpopKey> | undefined;
  let discards: Promise<void> = Promise.resolve();
  let lastKey: DpopKey | undefined;

  const key = (): Promise<DpopKey> => {
    if (!keyPromise) {
      const p = discards
        .then(() => loadOrCreateKey(store))
        .then(
          (k) => (lastKey = k),
          (err: unknown) => {
            if (lastKey) return lastKey;
            throw err;
          },
        );
      keyPromise = p;
      p.catch(() => {
        if (keyPromise === p) keyPromise = undefined;
      });
    }
    return keyPromise;
  };

  const discardKey = (thumbprint?: string): Promise<void> => {
    const op = discards.then(async () => {
      if (thumbprint !== undefined) {
        const cleared = store.clearIf ? await store.clearIf(thumbprint) : undefined;
        if (cleared === false) return;
        if (cleared === undefined) {
          const stored = await store.load();
          const held = stored ? await dpopKey(stored).catch(() => undefined) : undefined;
          if (held?.thumbprint !== thumbprint) return;
          await store.clear();
        }
        nonces.clear();
        return;
      }
      nonces.clear();
      await store.clear();
    });
    discards = op.catch(() => undefined);
    keyPromise = undefined;
    lastKey = undefined;
    return op;
  };

  const reloadKey = (): void => {
    keyPromise = undefined;
  };

  const attempt = async (
    req: Request,
    k: DpopKey,
    ath: string | undefined,
    nonce: string | undefined,
  ) => {
    const out = req.clone();
    const claims: ProofClaims = {
      jti: newJTI(),
      htm: out.method,
      htu: normalizeHTU(out.url),
      iat: Math.floor((opts.now ?? Date.now)() / 1000),
    };
    if (ath) claims.ath = ath;
    if (nonce) claims.nonce = nonce;
    out.headers.set(HEADER_PROOF, await signClaims(k, claims));
    return send(out);
  };

  const learn = (origin: string, resp: Response): string | undefined => {
    const fresh = resp.headers.get(HEADER_NONCE) ?? undefined;
    if (fresh) nonces.set(origin, fresh);
    return fresh;
  };

  const webFetch = async (input: RequestInfo | URL, init?: DpopRequestInit): Promise<Response> => {
    const { mint, ...fetchInit } = init ?? {};
    const req = new Request(input, {
      ...fetchInit,
      redirect: "error",
      credentials: "same-origin",
    });
    const origin = new URL(req.url).origin;
    if (!allowed.has(origin)) {
      void req.body?.cancel().catch(() => undefined);
      throw new DpopOriginError(origin);
    }
    // Read now, before any await (see the function's doc).
    const isMint = mint === true || mintPaths.has(new URL(req.url).pathname);
    const ath = isMint ? undefined : opts.getAth?.() || undefined;
    if (req.mode === "no-cors") {
      throw new Error("dpop: a no-cors request cannot carry a DPoP proof");
    }
    req.headers.delete("Authorization");
    req.headers.delete(HEADER_PROOF);
    req.headers.set(HEADER_CLIENT, CLIENT_WEB);
    if (!ath && !isMint) {
      // No session and no mint call: an anonymous request, with nothing to
      // prove. The cookie the browser still sends is ignored by the gateway
      // without a proof.
      return send(req);
    }
    const k = await key();
    const used = nonces.get(origin);

    let resp = await attempt(req, k, ath, used);
    const fresh = learn(origin, resp);
    if (
      resp.status === 401 &&
      fresh &&
      fresh !== used &&
      isUseNonceChallenge(resp.headers.get("WWW-Authenticate"))
    ) {
      void resp.body?.cancel().catch(() => undefined);
      resp = await attempt(req, k, ath, fresh);
      learn(origin, resp);
    }

    const reason = await refusalReason(resp);
    if (reason) throw new DpopRefusedError(reason, resp, k.thumbprint, discardKey);
    return resp;
  };

  return Object.assign(webFetch, { key, discardKey, reloadKey });
}
