/**
 * In-process metrics: counters, histograms and gauges, with no telemetry SDK
 * — the TypeScript counterpart of sdk/go's `go/lib/metrics`.
 *
 * The SDK records into the process registry {@link DEFAULT}; the
 * system-event recorder turns a {@link Registry.snapshot} into one
 * `KIND_METRICS` event every `W17_SYSEVENTS_METRICS_INTERVAL` (and once more
 * at the drain), and the domain's telemetry subscriber exports what the
 * snapshots say (OTLP, Prometheus). Values are cumulative since the registry
 * started: a lost or repeated snapshot does not corrupt a total.
 *
 * A tier generated before w17 0.3 still exports through OpenTelemetry: its
 * observability setup mirrors every measurement onto the OTel meter through
 * {@link Registry.setMirror}; this module never loads OpenTelemetry.
 */

/** OpenTelemetry's default explicit bucket boundaries (Go: metrics.DefaultBounds). */
export const DEFAULT_BOUNDS: readonly number[] = [0, 5, 10, 25, 50, 75, 100, 250, 500, 750, 1000, 2500, 5000, 7500, 10000];

/** Bucket boundaries for durations in seconds, 5 ms … 10 s (Go: metrics.DurationBounds). */
export const DURATION_BOUNDS: readonly number[] = [0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.25, 0.5, 0.75, 1, 2.5, 5, 7.5, 10];

/** w17.sysevents.MetricKind */
export const KIND_COUNTER = 1;
export const KIND_HISTOGRAM = 2;
export const KIND_GAUGE = 3;

export type Attrs = Readonly<Record<string, string>>;

/** An instrument's description. */
export interface Desc {
  readonly name: string;
  readonly unit: string;
  readonly description: string;
  readonly kind: number;
  /** The instrumentation scope a mirror records it under. */
  readonly scope: string;
  /** A histogram's bucket boundaries, ascending. */
  readonly bounds: readonly number[];
}

/**
 * Takes every measurement as it is made, besides the registry (an
 * OpenTelemetry bridge). Each method is called once per instrument and
 * returns the function that records its measurements; undefined records
 * nothing.
 */
export interface Mirror {
  counter(d: Desc): ((n: number, attrs: Attrs) => void) | undefined;
  histogram(d: Desc): ((v: number, attrs: Attrs) => void) | undefined;
  gauge(d: Desc): ((v: number, attrs: Attrs) => void) | undefined;
}

/** One instrument at one attribute set, as a snapshot reports it. */
export interface Series {
  name: string;
  unit: string;
  description: string;
  kind: number;
  attributes: Record<string, string>;
  /** A counter's or gauge's value. */
  intValue?: bigint;
  histogram?: { bounds: number[]; bucketCounts: bigint[]; sum: number; count: bigint };
}

/** Every series' cumulative value at timeUnixNano since startUnixNano. */
export interface Snapshot {
  startUnixNano: bigint;
  timeUnixNano: bigint;
  series: Series[];
}

/**
 * The snapshot as a `w17.sysevents.MetricsSnapshot` init (for
 * `@bufbuild/protobuf`'s create).
 */
export function snapshotInit(s: Snapshot): Record<string, unknown> {
  return {
    startUnixNano: s.startUnixNano,
    timeUnixNano: s.timeUnixNano,
    series: s.series.map((x) => ({
      name: x.name,
      unit: x.unit,
      description: x.description,
      kind: x.kind,
      attributes: x.attributes,
      value:
        x.histogram !== undefined
          ? { case: "histogram", value: x.histogram }
          : { case: "intValue", value: x.intValue ?? 0n },
    })),
  };
}

const ANCHOR_WALL = BigInt(Date.now()) * 1_000_000n;
const ANCHOR_HR = process.hrtime.bigint();
function nowNs(): bigint {
  return ANCHOR_WALL + (process.hrtime.bigint() - ANCHOR_HR);
}

function key(attrs: Attrs | undefined): string {
  if (attrs === undefined) return "";
  const ks = Object.keys(attrs);
  if (ks.length === 0) return "";
  ks.sort();
  let k = "";
  for (const n of ks) k += `${n}\u0000${attrs[n]}\u0001`;
  return k;
}

function canonical(attrs: Attrs | undefined): Record<string, string> {
  const out: Record<string, string> = {};
  if (attrs === undefined) return out;
  for (const k of Object.keys(attrs).sort()) out[k] = String(attrs[k]);
  return out;
}

abstract class Instrument<B> {
  readonly desc: Desc;
  protected readonly by = new Map<string, B>();
  /** @internal */
  mirror: ((v: number, attrs: Attrs) => void) | undefined;
  constructor(d: Desc) {
    this.desc = d;
  }
  /** @internal */
  abstract setMirror(m: Mirror | undefined): void;
  /** @internal */
  abstract series(): Series[];
  protected get(attrs: Attrs | undefined, mk: (a: Record<string, string>) => B): B {
    const k = key(attrs);
    let b = this.by.get(k);
    if (b === undefined) {
      b = mk(canonical(attrs));
      this.by.set(k, b);
    }
    return b;
  }
}

/** A Counter at one attribute set. */
export class BoundCounter {
  readonly #c: Counter;
  readonly attrs: Record<string, string>;
  #v = 0;
  constructor(c: Counter, attrs: Record<string, string>) {
    this.#c = c;
    this.attrs = attrs;
  }
  /** Add n (≥ 0; a negative n is ignored). */
  add(n: number): void {
    if (!(n >= 0)) return;
    this.#v += n;
    this.#c.mirror?.(n, this.attrs);
  }
  get value(): number {
    return this.#v;
  }
}

/** A monotonic sum. */
export class Counter extends Instrument<BoundCounter> {
  bind(attrs?: Attrs): BoundCounter {
    return this.get(attrs, (a) => new BoundCounter(this, a));
  }
  add(n: number, attrs?: Attrs): void {
    this.bind(attrs).add(n);
  }
  setMirror(m: Mirror | undefined): void {
    this.mirror = m?.counter(this.desc);
  }
  series(): Series[] {
    const d = this.desc;
    return [...this.by.values()].map((b) => ({
      name: d.name,
      unit: d.unit,
      description: d.description,
      kind: KIND_COUNTER,
      attributes: { ...b.attrs },
      intValue: BigInt(Math.trunc(b.value)),
    }));
  }
}

/** A Histogram at one attribute set. */
export class BoundHistogram {
  readonly #h: Histogram;
  readonly attrs: Record<string, string>;
  readonly buckets: number[];
  sum = 0;
  constructor(h: Histogram, attrs: Record<string, string>) {
    this.#h = h;
    this.attrs = attrs;
    this.buckets = new Array<number>(h.desc.bounds.length + 1).fill(0);
  }
  get count(): number {
    return this.buckets.reduce((a, b) => a + b, 0);
  }
  /**
   * Record v; NaN is ignored. A value lands in the first bucket whose upper
   * bound is ≥ it (Prometheus' and OTel's "le" buckets).
   */
  record(v: number): void {
    if (Number.isNaN(v)) return;
    const bounds = this.#h.desc.bounds;
    let lo = 0;
    let hi = bounds.length;
    while (lo < hi) {
      const mid = (lo + hi) >>> 1;
      if (bounds[mid]! < v) lo = mid + 1;
      else hi = mid;
    }
    this.buckets[lo]!++;
    this.sum += v;
    this.#h.mirror?.(v, this.attrs);
  }
}

/** A distribution over explicit buckets. */
export class Histogram extends Instrument<BoundHistogram> {
  bind(attrs?: Attrs): BoundHistogram {
    return this.get(attrs, (a) => new BoundHistogram(this, a));
  }
  record(v: number, attrs?: Attrs): void {
    this.bind(attrs).record(v);
  }
  setMirror(m: Mirror | undefined): void {
    this.mirror = m?.histogram(this.desc);
  }
  series(): Series[] {
    const d = this.desc;
    return [...this.by.values()].map((b) => {
      const counts = b.buckets.map((n) => BigInt(n));
      return {
        name: d.name,
        unit: d.unit,
        description: d.description,
        kind: KIND_HISTOGRAM,
        attributes: { ...b.attrs },
        histogram: { bounds: [...d.bounds], bucketCounts: counts, sum: b.sum, count: counts.reduce((a, x) => a + x, 0n) },
      };
    });
  }
}

/** A Gauge at one attribute set. */
export class BoundGauge {
  readonly #g: Gauge;
  readonly attrs: Record<string, string>;
  #v = 0;
  constructor(g: Gauge, attrs: Record<string, string>) {
    this.#g = g;
    this.attrs = attrs;
  }
  set(v: number): void {
    this.#v = v;
    this.#g.mirror?.(v, this.attrs);
  }
  get value(): number {
    return this.#v;
  }
}

/** The last value set. */
export class Gauge extends Instrument<BoundGauge> {
  bind(attrs?: Attrs): BoundGauge {
    return this.get(attrs, (a) => new BoundGauge(this, a));
  }
  set(v: number, attrs?: Attrs): void {
    this.bind(attrs).set(v);
  }
  setMirror(m: Mirror | undefined): void {
    this.mirror = m?.gauge(this.desc);
  }
  series(): Series[] {
    const d = this.desc;
    return [...this.by.values()].map((b) => ({
      name: d.name,
      unit: d.unit,
      description: d.description,
      kind: KIND_GAUGE,
      attributes: { ...b.attrs },
      intValue: BigInt(Math.trunc(b.value)),
    }));
  }
}

type AnyInstrument = Counter | Histogram | Gauge;

/** A set of instruments, started when it is built. */
export class Registry {
  readonly startUnixNano = nowNs();
  readonly #insts: AnyInstrument[] = [];
  readonly #byName = new Map<string, AnyInstrument>();
  #mirror: Mirror | undefined;

  /** Make m take every measurement from now on, of every instrument; undefined stops mirroring. */
  setMirror(m: Mirror | undefined): void {
    this.#mirror = m;
    for (const i of this.#insts) i.setMirror(m);
  }

  /** @internal */
  get mirror(): Mirror | undefined {
    return this.#mirror;
  }

  #register<T extends AnyInstrument>(cls: new (d: Desc) => T, d: Desc): T {
    const i = this.#byName.get(d.name);
    if (i !== undefined) {
      // Another kind under the name: a fresh, unregistered instrument (kept,
      // never reported), so a clash never breaks a tier.
      return i instanceof cls ? i : new cls(d);
    }
    const n = new cls(d);
    this.#byName.set(d.name, n);
    this.#insts.push(n);
    if (this.#mirror !== undefined) n.setMirror(this.#mirror);
    return n;
  }

  /** The monotonic counter name, created on first use. */
  counter(name: string, unit: string, description: string, opts: { scope?: string } = {}): Counter {
    return this.#register(Counter, { name, unit, description, kind: KIND_COUNTER, scope: opts.scope ?? "", bounds: [] });
  }

  /** The histogram name, created on first use with bounds (undefined → DEFAULT_BOUNDS). */
  histogram(name: string, unit: string, description: string, bounds?: readonly number[], opts: { scope?: string } = {}): Histogram {
    const b = bounds !== undefined && bounds.length > 0 ? [...bounds] : [...DEFAULT_BOUNDS];
    return this.#register(Histogram, { name, unit, description, kind: KIND_HISTOGRAM, scope: opts.scope ?? "", bounds: b });
  }

  /** The gauge name, created on first use: the last value set per series. */
  gauge(name: string, unit: string, description: string, opts: { scope?: string } = {}): Gauge {
    return this.#register(Gauge, { name, unit, description, kind: KIND_GAUGE, scope: opts.scope ?? "", bounds: [] });
  }

  /** Every series' cumulative value now. */
  snapshot(): Snapshot {
    const series: Series[] = [];
    for (const i of this.#insts) series.push(...i.series());
    return { startUnixNano: this.startUnixNano, timeUnixNano: nowNs(), series };
  }
}

/** The process registry. */
export const DEFAULT = new Registry();
