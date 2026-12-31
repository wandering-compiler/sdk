/**
 * Sentry and the error reports, as Go's `core/observx/obscore`.
 *
 * `W17_SENTRY_DSN` turns Sentry on (traces sampled at 0.2, server name = the
 * service, release = `W17_SERVICE_VERSION`, environment = `W17_ENV`);
 * `OTEL_SERVICE_NAME` overrides the service name.
 *
 * There is no OpenTelemetry here: the trace context is the system events'
 * (`traceparent` in, out and on each companion call), and the SDK's metrics
 * reach the domain's telemetry as `KIND_METRICS` snapshots of
 * `metrics.DEFAULT`. The `OTEL_EXPORTER_OTLP_*` / `W17_OTEL_ENDPOINT`
 * variables are ignored (said once at boot).
 *
 * `reportError` is `obscore.ReportError`: Sentry when on, the log always.
 */

import type { Context } from "./context.js";
import { isCredentialKey } from "./credentials.js";
import type { Env } from "./secrets.js";

type Sentry = typeof import("@sentry/node");

const state: { sentry: Sentry | undefined } = { sentry: undefined };

function log(level: "error" | "warn" | "info", text: string): void {
  const line = `${new Date().toISOString()} ${level.toUpperCase()} w17_business: ${text}`;
  if (level === "info") console.log(line);
  else console.error(line);
}

export const logger = {
  error: (t: string) => log("error", t),
  warn: (t: string) => log("warn", t),
  info: (t: string) => log("info", t),
};

/** What {@link errorText} prints for a value that cannot be printed. */
export const UNPRINTABLE = "<unprintable>";

/**
 * @internal A thrown value as text, for the paths that must not throw
 * themselves (a catch that reports, a log line): anything can
 * be thrown, and String() of an `Object.create(null)`, JSON of a bigint, or
 * an Error whose `message` getter throws all throw. `how`:
 * "string" is String(e); "message" is an Error's message, else String(e);
 * "stack" is an Error's stack (else its message), else String(e); "json" is
 * an Error's message, else its JSON (else String(e)). What fails falls back
 * to String(e), and what fails that too is {@link UNPRINTABLE}.
 */
export function errorText(e: unknown, how: "string" | "message" | "stack" | "json" = "string"): string {
  try {
    if (e instanceof Error && how !== "string") return how === "stack" ? (e.stack ?? e.message) : e.message;
    if (how === "json") return JSON.stringify(e) ?? String(e);
    return String(e);
  } catch {
    try {
      return String(e);
    } catch {
      return UNPRINTABLE;
    }
  }
}

/**
 * Report an error an operator must see, without failing anything.
 *
 * Mirrors obscore.ReportError: to Sentry when it is on, and to the log
 * always (Go falls through to log.Printf without Sentry). It never throws,
 * whatever it is given.
 */
export function reportError(_ctx: Context | undefined, err: unknown): void {
  let text: string;
  try {
    text = typeof err === "string" ? err : err instanceof Error ? `${err.name}: ${err.message}` : String(err);
  } catch {
    text = UNPRINTABLE;
  }
  logger.error(`error: ${text}`);
  const s = state.sentry;
  if (s !== undefined) {
    try {
      if (typeof err === "string") s.captureMessage(err, "error");
      else s.captureException(err);
    } catch (e) {
      logger.warn(`sentry capture: ${errorText(e)}`);
    }
  }
}

/** What `init` turned on; `shutdown` flushes and stops it. */
export class Observability {
  readonly sentry: boolean;
  constructor(sentry: boolean) {
    this.sentry = sentry;
  }

  async shutdown(timeoutMs = 5000): Promise<void> {
    const s = state.sentry;
    if (s !== undefined) {
      try {
        await s.flush(timeoutMs);
      } catch (e) {
        logger.warn(`sentry flush: ${errorText(e)}`);
      }
    }
    state.sentry = undefined;
  }
}

const SCRUB = "[scrubbed]";

function escapeRe(s: string): string {
  return s.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
}

/**
 * Redact credentials and the given field names from a Sentry event.
 *
 * The request headers a credential rides in are dropped whatever the
 * project declares; `scrubFields` (the secret config keys' variables) are
 * redacted wherever they appear as a key in request data or frame vars, or
 * as `name=value` inside a string (an error message, a log line).
 */
 
/**
 * @internal Sentry's beforeSend: the scrubbed event, or none when the scrub
 * fails — an event that could not be scrubbed is dropped, never sent as it
 * was, and the failure is logged, never thrown into the reporting path.
 */
export function scrubbedOrDropped<T extends Record<string, any>>(event: T, scrubFields: Iterable<string>): T | null {
  try {
    return scrubEvent(event, scrubFields);
  } catch (e) {
    logger.warn(`sentry: an event that could not be scrubbed was dropped: ${errorText(e)}`);
    return null;
  }
}

export function scrubEvent<T extends Record<string, any>>(event: T, scrubFields: Iterable<string> = []): T {
  const fields = new Set(scrubFields);
  const patterns = [...fields].map(
    (f) => new RegExp(`(['"]?\\b${escapeRe(f)}\\b['"]?\\s*[=:]\\s*)('[^']*'|"[^"]*"|[^\\s,)\\]}]+)`, "gi"),
  );
  const scrub = (v: unknown): unknown => {
    if (Array.isArray(v)) return v.map(scrub);
    if (v !== null && typeof v === "object") {
      const o = v as Record<string, unknown>;
      for (const k of Object.keys(o)) {
        if (fields.has(k) || isCredentialKey(k)) o[k] = SCRUB;
        else o[k] = scrub(o[k]);
      }
      return o;
    }
    if (typeof v === "string") {
      let s = v;
      for (const p of patterns) s = s.replace(p, (_m, pre: string) => pre + SCRUB);
      return s;
    }
    return v;
  };
   
  const e = event as Record<string, any>;
  const req = e.request;
  if (req && typeof req === "object") {
    for (const key of ["headers", "data", "cookies"]) if (key in req) req[key] = scrub(req[key]);
  }
  for (const container of ["exception", "threads"]) {
    const values = e[container]?.values;
    if (!Array.isArray(values)) continue;
    for (const value of values) {
      if (!value || typeof value !== "object") continue;
      if (typeof value.value === "string") value.value = scrub(value.value);
      const frames = value.stacktrace?.frames;
      if (Array.isArray(frames)) for (const fr of frames) if (fr?.vars && typeof fr.vars === "object") fr.vars = scrub(fr.vars);
    }
  }
  if (typeof e.message === "string") e.message = scrub(e.message);
  const entry = e.logentry;
  if (entry && typeof entry === "object") {
    for (const key of ["message", "formatted"]) if (typeof entry[key] === "string") entry[key] = scrub(entry[key]);
    if (Array.isArray(entry.params)) entry.params = scrub(entry.params);
  }
  if (e.extra && typeof e.extra === "object") e.extra = scrub(e.extra);
  return event;
}

/** Destinations of an OpenTelemetry export, which this runtime does not make. */
const OTLP_ENDPOINTS = [
  "W17_OTEL_ENDPOINT",
  "OTEL_EXPORTER_OTLP_ENDPOINT",
  "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT",
  "OTEL_EXPORTER_OTLP_METRICS_ENDPOINT",
  "OTEL_EXPORTER_OTLP_LOGS_ENDPOINT",
] as const;

/** Turn Sentry on per the environment. */
export async function init(
  serviceName: string,
  opts: { scrubFields?: Iterable<string>; environ?: Env } = {},
): Promise<Observability> {
  const env = opts.environ ?? process.env;
  const service = env.OTEL_SERVICE_NAME || serviceName;
  const version = env.W17_SERVICE_VERSION ?? "";
  const environment = env.W17_ENV ?? "";
  let sentryOn = false;

  const set = OTLP_ENDPOINTS.filter((k) => (env[k] ?? "").trim() !== "");
  if (set.length) {
    logger.info(
      `observability: ${set.join(", ")} ignored — the tier exports no OpenTelemetry itself; ` +
        "its traces and metrics are the system events the domain's telemetry subscriber exports",
    );
  }

  const dsn = env.W17_SENTRY_DSN ?? "";
  if (dsn) {
    const Sentry = await import("@sentry/node");
    const fields = [...(opts.scrubFields ?? [])];
    Sentry.init({
      dsn,
      serverName: service,
      ...(version && { release: version }),
      ...(environment && { environment }),
      tracesSampleRate: 0.2,
      // Go's Sentry client sends no request bodies, cookies or IPs; keep this
      // one equally quiet.
      dataCollection: { userInfo: false, cookies: false, httpBodies: [], urlQueryParams: false },
      // Go's events carry no stack-frame variables; a frame's locals hold
      // requests, configs and secrets — send none.
      includeLocalVariables: false,
      // The runtime has no OpenTelemetry pipeline; Sentry must not install a
      // global provider of its own.
      enableOpenTelemetrySetup: false,
      beforeSend: (event) => scrubbedOrDropped(event, fields),
    });
    state.sentry = Sentry;
    sentryOn = true;
  }

  return new Observability(sentryOn);
}
