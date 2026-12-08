// Opt-in Intl for server bundles whose output formats numbers, dates,
// plurals, lists or relative times in a locale the engine has no data for
// (moejs carries data for 11 languages; others fall back to en-US, and the
// server would render other text than the browser).
//
// FormatJS stays the app's own dependency; this module only prepares for it
// and makes it fast. In the server entry, before the app:
//
//   import { ensureIntlGlobal, memoizeFormatJS } from '@w17/ssr/intl';
//   ensureIntlGlobal();
//   import '@formatjs/intl-numberformat/polyfill-force.js';
//   import '@formatjs/intl-numberformat/locale-data/cs.js';
//   // … the other formatters and locales the app uses
//   memoizeFormatJS();
//
// (imports are hoisted: put the two calls in modules of their own, imported
// in that order.) Forcing a polyfill replaces a builtin, so build with
// w17Ssr({ mutableIntrinsics: true }): the engine then gives each runtime
// its own mutable builtins.

type Ctor = (new (...args: unknown[]) => object) & { __addLocaleData?: unknown };
type IntlBag = Record<string, unknown>;

/** Makes sure globalThis.Intl exists, for polyfills that attach to it. */
export function ensureIntlGlobal(): void {
  const g = globalThis as unknown as Record<string, unknown>;
  if (typeof g.Intl === "undefined") {
    Object.defineProperty(g, "Intl", { value: {}, writable: true, configurable: true, enumerable: false });
    const filled = (g.__ssr_polyfilled ??= []) as string[];
    filled.push("Intl (FormatJS)");
  }
}

const isFormatJS = (c: unknown): c is Ctor =>
  typeof c === "function" && typeof (c as Ctor).__addLocaleData === "function";

/**
 * FormatJS formatters are expensive to construct in an interpreter and
 * immutable once built, so constructing the same (locales, options) twice
 * returns the first one. Only FormatJS constructors are wrapped; a native
 * Intl is untouched. Date and Number toLocale*String go through the
 * memoized constructors too. Returns the names it wrapped.
 */
export function memoizeFormatJS(max = 512): string[] {
  const intl = (globalThis as unknown as { Intl?: IntlBag }).Intl;
  if (!intl) return [];
  const wrapped: string[] = [];
  for (const name of ["DateTimeFormat", "NumberFormat", "PluralRules", "RelativeTimeFormat", "ListFormat"]) {
    const C = intl[name];
    if (!isFormatJS(C)) continue;
    const memo = new Map<string, object>();
    const key = (args: unknown[]) => {
      try {
        return JSON.stringify(args);
      } catch {
        return null;
      }
    };
    const proxy: Ctor = new Proxy(C, {
      construct(target, args: unknown[], newTarget) {
        if (newTarget !== proxy) return Reflect.construct<unknown[], object>(target, args, newTarget as Ctor);
        const k = key(args);
        if (k === null) return Reflect.construct<unknown[], object>(target, args);
        let v = memo.get(k);
        if (!v) {
          v = Reflect.construct<unknown[], object>(target, args);
          if (memo.size < max) memo.set(k, v);
        }
        return v;
      },
    });
    intl[name] = proxy;
    wrapped.push(name);
  }
  const DTF = intl.DateTimeFormat;
  const NF = intl.NumberFormat;
  if (isFormatJS(DTF) && isFormatJS(NF)) {
    type Fmt = { format(v: unknown): string };
    const DATE = ["weekday", "year", "month", "day", "dateStyle"];
    const TIME = ["dayPeriod", "hour", "minute", "second", "fractionalSecondDigits", "timeStyle"];
    const has = (o: Record<string, unknown> | undefined, ks: string[]) => !!o && ks.some((k) => o[k] !== undefined);
    const withDefaults = (opts: unknown, date: boolean, time: boolean) => {
      const o = opts && typeof opts === "object" ? (opts as Record<string, unknown>) : undefined;
      const out: Record<string, unknown> = { ...(o ?? {}) };
      const hasD = has(o, DATE);
      const hasT = has(o, TIME);
      if (date && !hasD && (!time || !hasT)) Object.assign(out, { year: "numeric", month: "numeric", day: "numeric" });
      if (time && !hasT && (!date || !hasD)) Object.assign(out, { hour: "numeric", minute: "numeric", second: "numeric" });
      return out;
    };
    const fmt = (d: Date, l: unknown, o: unknown, date: boolean, time: boolean) =>
      isNaN(d.getTime()) ? "Invalid Date" : (new DTF(l, withDefaults(o, date, time)) as Fmt).format(d);
    Date.prototype.toLocaleDateString = function (this: Date, l?: unknown, o?: unknown) {
      return fmt(this, l, o, true, false);
    };
    Date.prototype.toLocaleTimeString = function (this: Date, l?: unknown, o?: unknown) {
      return fmt(this, l, o, false, true);
    };
    Date.prototype.toLocaleString = function (this: Date, l?: unknown, o?: unknown) {
      return fmt(this, l, o, true, true);
    };
    Number.prototype.toLocaleString = function (this: number, l?: unknown, o?: unknown) {
      return (new NF(l, o) as Fmt).format(Number(this));
    };
  }
  return wrapped;
}
