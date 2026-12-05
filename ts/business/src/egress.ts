/**
 * Egress clients: the project's third-party REST APIs, served by the business companion.
 *
 * A Go business tier calls an egress client (`proto/clients/<name>/`) through
 * `sdk/go/lib/egress` in-process; this tier calls the same Go code in the
 * companion, through the client's own gRPC service, unchanged:
 *
 *     const quote = await clients.egress("quotes").GetQuote(ctx, req);
 *
 * The companion holds the client's `W17_CLIENT_<NAME>_DSN`, retries what is
 * safe to retry (429/502/503/504 and transport errors, idempotent methods
 * only) and caps a call at 30 s; the SDK sends one attempt. A failure is a
 * `StatusError` whose code describes the caller's situation (404 →
 * `NOT_FOUND`, 409 → `ABORTED`, 429/5xx → `UNAVAILABLE`, …) and which carries
 * a `google.rpc.ErrorInfo` — `errorInfo(err)` reads it:
 *
 *     } catch (e) {
 *       const info = egress.errorInfo(e); // { domain: "quotes", reason: "UPSTREAM_HTTP_404", metadata: {…} }
 *     }
 *
 * Rethrowing the error answers with it unchanged, as a Go handler returning
 * `err` does; the gateway does not show its upstream text to an end user.
 *
 * Egress hooks (Go's `BeforeRequest` / `AfterResponse`) are Go functions: a
 * client that needs one stays on a Go tier.
 */

import { errorInfos } from "./errors.js";

export { type ErrorInfo, errorInfo } from "./errors.js";

/**
 * The HTTP status the upstream answered an egress call with, read from the
 * error's `google.rpc.ErrorInfo` (reason `UPSTREAM_HTTP_<status>`); undefined
 * for an error that carries none (the upstream was not reached, or the error
 * is not an egress one). Go's `egress.UpstreamStatus`.
 *
 *     if (egress.upstreamStatus(e) === 404) return undefined;
 */
export function upstreamStatus(err: unknown): number | undefined {
  for (const info of errorInfos(err)) {
    const m = /^UPSTREAM_HTTP_(\d+)$/.exec(info.reason);
    if (m) return Number(m[1]);
  }
  return undefined;
}
