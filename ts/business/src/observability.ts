/**
 * Sentry and OpenTelemetry, configured as Go's `core/observx` configures them.
 *
 * - `W17_SENTRY_DSN` turns Sentry on (traces sampled at 0.2, server name =
 *   the service, release = `W17_SERVICE_VERSION`, environment = `W17_ENV`).
 * - Where telemetry goes is one of two shapes ({@link resolveOTLP}):
 *   - w17's own: `W17_OTEL_ENDPOINT` (or an `OTEL_EXPORTER_OTLP_ENDPOINT`
 *     with no scheme), `host:port` of an OTLP/gRPC collector. `W17_OTEL_TLS`
 *     — on|true|1|yes / off|false|0|no; empty follows the internal mesh
 *     (`W17_INTERNAL_TLS`), with its CA and client pair.
 *   - the standard one: an `OTEL_EXPORTER_OTLP_ENDPOINT` that is a URL, or a
 *     per-signal `OTEL_EXPORTER_OTLP_{TRACES,METRICS,LOGS}_ENDPOINT`. This is
 *     what a cloud's agent injects (a managed OpenTelemetry agent) and what a
 *     collector sidecar is given, so the runtime takes it as it is instead of
 *     asking for a w17 name. The protocol is `OTEL_EXPORTER_OTLP_PROTOCOL`:
 *     `http/protobuf` (the specification's default) or `grpc`; anything else
 *     (`http/json`) refuses the boot. The exporters are built without an
 *     endpoint or credentials, so the OpenTelemetry library reads the rest
 *     itself: the endpoints (with the `/v1/<signal>` path rules),
 *     `OTEL_EXPORTER_OTLP_HEADERS` (where a cloud's key travels), the
 *     certificates, and plaintext from an `http://` scheme. `W17_OTEL_TLS`
 *     does not apply to it. The library reads these from `process.env`, not
 *     from the `environ` given to {@link init}, which only picks the shape.
 * - Either way traces and metrics both go there. Metrics are pushed (a
 *   MeterProvider with a periodic reader, installed as the global meter
 *   provider) because a cloud's backend has no `/metrics` to scrape. The
 *   interval is `OTEL_METRIC_EXPORT_INTERVAL` (ms, default 60 s) and the
 *   export timeout `OTEL_METRIC_EXPORT_TIMEOUT` (ms, default 30 s), read
 *   here because the JS metrics SDK does not read them itself.
 *   `OTEL_TRACES_EXPORTER=none` or `OTEL_METRICS_EXPORTER=none` switches one
 *   signal off.
 * - `OTEL_SERVICE_NAME` overrides the service name; traces and metrics carry
 *   the same resource.
 * - W3C trace context (`traceparent`/`tracestate`) and baggage are the
 *   propagators, installed only when trace export is on — as in Go, where the
 *   global propagator stays the no-op one otherwise.
 *
 * The trace context travels on the SDK's explicit Context, never through an
 * ambient context manager: the server puts its span's OTel context on the
 * request's ctx, and a client call injects from the ctx it is given.
 *
 * A tier generated at w17 0.3 or later (`contract03(manifest)`) is booted
 * with `init(..., { otel: false })`: Sentry only. No OpenTelemetry package is
 * imported by the SDK — no tracer or meter provider, no propagator, no
 * exporter; the `OTEL_*` / `W17_OTEL_*` variables are ignored (said once); the
 * trace context is the system events' (`traceparent` in, out and on each
 * companion call), and the SDK's metrics reach the domain's telemetry as
 * `KIND_METRICS` snapshots of `metrics.DEFAULT`. A tier generated before 0.3
 * keeps OpenTelemetry as it was, and the metrics registry is mirrored onto its
 * meter provider (the `w17.sysevents.*` counters are pushed as before).
 *
 * `reportError` is `observx.ReportError`: Sentry when on, the log always.
 */

import type { Context } from "./context.js";
import { isCredentialKey } from "./credentials.js";
import * as w17metrics from "./metrics.js";
import * as tlsconfig from "./tlsconfig.js";
import type { Env } from "./secrets.js";

type OtelApi = typeof import("@opentelemetry/api");
type Sentry = typeof import("@sentry/node");

interface State {
  sentry: Sentry | undefined;
  otel: OtelApi | undefined;
  tracer: import("@opentelemetry/api").Tracer | undefined;
  provider: { shutdown(): Promise<void>; forceFlush(): Promise<void> } | undefined;
  meterProvider: { shutdown(): Promise<void>; forceFlush(): Promise<void> } | undefined;
  /** What init installed as the OTel globals, reset on shutdown. */
  globals: (() => void) | undefined;
}

const state: State = {
  sentry: undefined,
  otel: undefined,
  tracer: undefined,
  provider: undefined,
  meterProvider: undefined,
  globals: undefined,
};

const OTEL_CONTEXT = Symbol("w17.otel.context");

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
 * themselves (a catch that reports, a log line, a span status): anything can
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
 * Mirrors observx.ReportError: to Sentry when it is on, and to the log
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

const truthy = (v: string) => ["on", "true", "1", "yes"].includes(v.trim().toLowerCase());
const falsy = (v: string) => ["off", "false", "0", "no"].includes(v.trim().toLowerCase());

/** What `init` turned on; `shutdown` flushes and stops it. */
export class Observability {
  readonly sentry: boolean;
  readonly otel: boolean;
  constructor(sentry: boolean, otel: boolean) {
    this.sentry = sentry;
    this.otel = otel;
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
    const p = state.provider;
    if (p !== undefined) {
      try {
        await p.shutdown();
      } catch (e) {
        logger.warn(`otel shutdown: ${errorText(e)}`);
      }
    }
    // The meter provider's shutdown runs a last collection and export, so
    // what was counted since the previous interval is not lost.
    const m = state.meterProvider;
    if (m !== undefined) {
      try {
        await m.shutdown();
      } catch (e) {
        logger.warn(`otel meter shutdown: ${errorText(e)}`);
      }
    }
    // The globals must not keep pointing at providers that are shut down
    // (instruments taken from them would drop silently), and a later init
    // must be able to install its own.
    state.globals?.();
    state.sentry = state.otel = state.tracer = state.provider = state.meterProvider = state.globals = undefined;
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

/** Values of `OTEL_EXPORTER_OTLP_PROTOCOL` the runtime speaks. */
const PROTOCOL_GRPC = "grpc";
const PROTOCOL_HTTP = "http/protobuf";

/**
 * @internal The resolved telemetry destination: `endpoint` for w17's own
 * shape (`host:port`, OTLP/gRPC, TLS from `W17_OTEL_TLS` or the mesh),
 * `protocol` for the standard one (the library reads the rest from the
 * environment); both empty = no export.
 */
const STANDARD_ENDPOINTS = [
  "OTEL_EXPORTER_OTLP_ENDPOINT",
  "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT",
  "OTEL_EXPORTER_OTLP_METRICS_ENDPOINT",
  "OTEL_EXPORTER_OTLP_LOGS_ENDPOINT",
] as const;

export interface OtlpSink {
  endpoint: string;
  protocol: "" | "grpc" | "http/protobuf";
}

/**
 * @internal Pick the sink from the environment, as Go's resolveOTLP does:
 * `W17_OTEL_ENDPOINT` first; then the standard variables, where a
 * scheme-less `OTEL_EXPORTER_OTLP_ENDPOINT` reads as the branded shape (as it
 * always did) and a URL or any per-signal endpoint is the standard shape.
 * An `OTEL_EXPORTER_OTLP_PROTOCOL` the runtime cannot speak throws.
 */
export function resolveOTLP(env: Env): OtlpSink {
  const branded = (env.W17_OTEL_ENDPOINT ?? "").trim();
  if (branded) return { endpoint: branded, protocol: "" };
  let std = false;
  for (const k of STANDARD_ENDPOINTS) {
    const v = (env[k] ?? "").trim();
    if (!v) continue;
    std = true;
    if (k === "OTEL_EXPORTER_OTLP_ENDPOINT" && !v.includes("://")) return { endpoint: v, protocol: "" };
  }
  if (!std) return { endpoint: "", protocol: "" };
  const p = (env.OTEL_EXPORTER_OTLP_PROTOCOL ?? "").trim();
  if (p === "" || p === PROTOCOL_HTTP) return { endpoint: "", protocol: PROTOCOL_HTTP };
  if (p === PROTOCOL_GRPC) return { endpoint: "", protocol: PROTOCOL_GRPC };
  throw new RangeError(
    `OTEL_EXPORTER_OTLP_PROTOCOL=${JSON.stringify(p)} is not supported (${PROTOCOL_GRPC}, ${PROTOCOL_HTTP})`,
  );
}

/** @internal Whether `OTEL_<SIGNAL>_EXPORTER=none` switches a signal off. */
export function signalOff(env: Env, signal: "TRACES" | "METRICS"): boolean {
  return (env[`OTEL_${signal}_EXPORTER`] ?? "").trim().toLowerCase() === "none";
}

/** A positive integer of milliseconds from env, else undefined (the default). */
function millis(env: Env, key: string): number | undefined {
  const v = (env[key] ?? "").trim();
  if (!v) return undefined;
  const n = Number(v);
  if (Number.isInteger(n) && n > 0) return n;
  logger.warn(`observability: ${key}=${JSON.stringify(v)} is not a positive number of milliseconds; using the default`);
  return undefined;
}

/**
 * Turn Sentry and OpenTelemetry on per the environment.
 *
 * A bad value (an unknown `W17_OTEL_TLS`, an `OTEL_EXPORTER_OTLP_PROTOCOL`
 * other than grpc or http/protobuf) throws: as in Go, the only valid
 * recovery from a bad telemetry config is to fix it and restart.
 */
export async function init(
  serviceName: string,
  opts: { scrubFields?: Iterable<string>; environ?: Env; otel?: boolean } = {},
): Promise<Observability> {
  const env = opts.environ ?? process.env;
  const service = env.OTEL_SERVICE_NAME || serviceName;
  const version = env.W17_SERVICE_VERSION ?? "";
  const environment = env.W17_ENV ?? "";
  let sentryOn = false;
  let otelOn = false;

  let sink: OtlpSink;
  if (opts.otel === false) {
    // A tier generated at w17 0.3: no OpenTelemetry at all.
    sink = { endpoint: "", protocol: "" };
    const set = ["W17_OTEL_ENDPOINT", ...STANDARD_ENDPOINTS].filter((k) => (env[k] ?? "").trim() !== "");
    if (set.length) {
      logger.info(
        `observability: ${set.join(", ")} ignored — a tier generated at w17 0.3 exports no OpenTelemetry; ` +
          "its traces and metrics are the system events the domain's telemetry subscriber exports",
      );
    }
  } else {
    sink = resolveOTLP(env);
  }
  const endpoint = sink.endpoint;
  const sinkOn = endpoint !== "" || sink.protocol !== "";
  const traces = sinkOn && !signalOff(env, "TRACES");
  const metrics = sinkOn && !signalOff(env, "METRICS");
  let secure = false;
  if (endpoint) {
    const otelTLS = env.W17_OTEL_TLS ?? "";
    if (otelTLS && !(truthy(otelTLS) || falsy(otelTLS))) {
      throw new RangeError(`W17_OTEL_TLS=${JSON.stringify(otelTLS)} is not a recognised value (on|true|1|yes, off|false|0|no)`);
    }
    const mesh = env[tlsconfig.ENV_INTERNAL_TLS];
    tlsconfig.check(mesh);
    secure = otelTLS ? truthy(otelTLS) : tlsconfig.dialTLS(mesh);
    if (otelTLS && falsy(otelTLS) && tlsconfig.dialTLS(mesh)) {
      logger.warn(`observability: W17_OTEL_TLS=${otelTLS} exports telemetry in plaintext while ${tlsconfig.ENV_INTERNAL_TLS} is on`);
    }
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
      // The SDK runs its own OpenTelemetry pipeline (below); Sentry must not
      // register a competing global provider.
      enableOpenTelemetrySetup: false,
      beforeSend: (event) => scrubbedOrDropped(event, fields),
    });
    state.sentry = Sentry;
    sentryOn = true;
  }

  if (traces || metrics) {
    const api = await import("@opentelemetry/api");
    const { resourceFromAttributes } = await import("@opentelemetry/resources");
    const resource = resourceFromAttributes({
      "service.name": service,
      "service.version": version,
      "deployment.environment.name": environment,
    });
    // w17's own shape: the collector's host:port over gRPC, with the
    // transport security decided above.
    const grpcOptions = async () => ({
      url: /^[a-z]+:\/\//.test(endpoint) ? endpoint : `${secure ? "https" : "http"}://${endpoint}`,
      credentials: secure ? tlsconfig.otlpCredentials(env) : (await import("@grpc/grpc-js")).credentials.createInsecure(),
    });
    const resets: (() => void)[] = [];

    if (traces) {
      const core = await import("@opentelemetry/core");
      const sdk = await import("@opentelemetry/sdk-trace");
      let exporter: import("@opentelemetry/sdk-trace").SpanExporter;
      if (sink.protocol === PROTOCOL_HTTP) {
        const { OTLPTraceExporter } = await import("@opentelemetry/exporter-trace-otlp-proto");
        exporter = new OTLPTraceExporter();
      } else {
        const { OTLPTraceExporter } = await import("@opentelemetry/exporter-trace-otlp-grpc");
        exporter = new OTLPTraceExporter(sink.protocol === PROTOCOL_GRPC ? {} : await grpcOptions());
      }
      const provider = new sdk.TracerProvider({
        resource,
        sampler: new sdk.ParentBasedSampler({ root: new sdk.TraceIdRatioBasedSampler(1.0) }),
        spanProcessors: [new sdk.BatchSpanProcessor({ exporter })],
      });
      if (api.trace.setGlobalTracerProvider(provider)) resets.push(() => api.trace.disable());
      if (
        api.propagation.setGlobalPropagator(
          new core.CompositePropagator({
            propagators: [new core.W3CTraceContextPropagator(), new core.W3CBaggagePropagator()],
          }),
        )
      ) {
        resets.push(() => api.propagation.disable());
      }
      state.provider = provider;
      state.otel = api;
      state.tracer = api.trace.getTracer("w17_business");
    }

    // Pushed metrics, wherever traces go: a cloud's backend has no
    // /metrics to scrape.
    if (metrics) {
      const sdkm = await import("@opentelemetry/sdk-metrics");
      let exporter: import("@opentelemetry/sdk-metrics").PushMetricExporter;
      if (sink.protocol === PROTOCOL_HTTP) {
        const { OTLPMetricExporter } = await import("@opentelemetry/exporter-metrics-otlp-proto");
        exporter = new OTLPMetricExporter();
      } else {
        const { OTLPMetricExporter } = await import("@opentelemetry/exporter-metrics-otlp-grpc");
        exporter = new OTLPMetricExporter(sink.protocol === PROTOCOL_GRPC ? {} : await grpcOptions());
      }
      const interval = millis(env, "OTEL_METRIC_EXPORT_INTERVAL") ?? 60_000;
      const timeout = millis(env, "OTEL_METRIC_EXPORT_TIMEOUT");
      const meterProvider = new sdkm.MeterProvider({
        resource,
        readers: [
          new sdkm.PeriodicExportingMetricReader({
            exporter,
            exportIntervalMillis: interval,
            // The reader refuses a timeout longer than the interval.
            ...(timeout !== undefined && { exportTimeoutMillis: Math.min(timeout, interval) }),
          }),
        ],
      });
      if (api.metrics.setGlobalMeterProvider(meterProvider)) resets.push(() => api.metrics.disable());
      state.meterProvider = meterProvider;
      // The SDK's in-process metrics (metrics.DEFAULT: w17.sysevents.*) are
      // pushed through this provider too, as they were before the registry.
      w17metrics.DEFAULT.setMirror(otelMirror(meterProvider));
      resets.push(() => w17metrics.DEFAULT.setMirror(undefined));
    }
    state.globals = () => resets.forEach((r) => r());
    otelOn = true;
  }
  return new Observability(sentryOn, otelOn);
}

/** metrics.Mirror onto an OpenTelemetry meter provider: each instrument under its scope. */
function otelMirror(mp: import("@opentelemetry/api").MeterProvider): w17metrics.Mirror {
  const meter = (d: w17metrics.Desc) => mp.getMeter(d.scope || "w17_business");
  return {
    counter(d) {
      const c = meter(d).createCounter(d.name, { description: d.description, unit: d.unit });
      return (n, attrs) => c.add(n, attrs);
    },
    histogram(d) {
      const h = meter(d).createHistogram(d.name, {
        description: d.description,
        unit: d.unit,
        advice: { explicitBucketBoundaries: [...d.bounds] },
      });
      return (v, attrs) => h.record(v, attrs);
    },
    gauge(d) {
      const g = meter(d).createGauge(d.name, { description: d.description, unit: d.unit });
      return (v, attrs) => g.record(v, attrs);
    },
  };
}

/** The SDK's tracer, or undefined when OTel export is off. */
export function tracer(): import("@opentelemetry/api").Tracer | undefined {
  return state.tracer;
}

/** The OTel context the incoming metadata names (traceparent), or undefined. */
export function extractTrace(ctx: Context): import("@opentelemetry/api").Context | undefined {
  const api = state.otel;
  if (api === undefined) return undefined;
  const carrier: Record<string, string> = {};
  for (const [k, v] of ctx.incoming) if (v[0] !== undefined) carrier[k] = v[0];
  return api.propagation.extract(api.ROOT_CONTEXT, carrier);
}

/** ctx carrying an OTel context (the server's span), for the calls made with it. */
export function withTrace(ctx: Context, otelCtx: import("@opentelemetry/api").Context): Context {
  return ctx.withValue(OTEL_CONTEXT, otelCtx);
}

/** Add the trace context ctx carries to outgoing metadata pairs. */
export function injectTrace(ctx: Context, pairs: [string, string][]): [string, string][] {
  const api = state.otel;
  if (api === undefined) return pairs;
  const otelCtx = ctx.value<import("@opentelemetry/api").Context>(OTEL_CONTEXT);
  if (otelCtx === undefined) return pairs;
  const carrier: Record<string, string> = {};
  api.propagation.inject(otelCtx, carrier);
  const keys = Object.keys(carrier);
  if (!keys.length) return pairs;
  return [...pairs.filter(([k]) => !keys.includes(k)), ...Object.entries(carrier)];
}

/** The OpenTelemetry API module, loaded when export is on. */
export function otelApi(): OtelApi | undefined {
  return state.otel;
}
