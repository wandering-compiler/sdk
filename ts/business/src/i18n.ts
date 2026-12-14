/**
 * Runtime translation: the TypeScript twin of sdk/go's `lib/i18n`.
 *
 * A handler raises a sentence as a msgid (the English source text, with
 * `{placeholder}` holes); {@link t} resolves it for the caller's language,
 * read from the request's `w17-language` metadata, against the project's
 * gettext catalogs.
 *
 * Resolution, per message: the catalog negotiated for the caller's language
 * (exact tag, else the Accept-Language list in q order, tag then base
 * language), then the default language's catalog ("en" unless
 * {@link setDefaultLanguage} says otherwise), then the msgid itself. The result
 * then has its `{name}` placeholders substituted in one pass.
 *
 * Catalogs are process-global and keyed by language tag without regard to
 * case or `_`/`-` (`pt_BR.po` serves `pt-BR`). The runtime loads them at boot
 * from the directory `<env_prefix>_I18N_DIR` names ({@link registerDir}).
 *
 * Message contexts (msgctxt) and plural forms are not supported: such entries
 * are reported and not served, as in Go. Neither are fuzzy entries.
 */

import { readFileSync, readdirSync } from "node:fs";
import { basename, join } from "node:path";
import type { Context } from "./context.js";
import { logger } from "./observability.js";
import { bidiFor, format as formatMF2, type Arg, type Message } from "./mf2/index.js";

/** The request metadata key carrying the caller's language. */
export const LANGUAGE_METADATA_KEY = "w17-language";

/** The language a process starts with as its default. */
export const COMPILE_TIME_DEFAULT_LANGUAGE = "en";

// The header of a catalog in the MF2 translations mode, whose msgstrs are
// MessageFormat 2 messages.
const MF2_HEADER = /^"X-W17-Translations:\s*mf2\\n"\s*$/im;

/** Only this many bytes of a language value are parsed (the client sends it). */
const MAX_LANGUAGE_VALUE = 512;

let catalogs = new Map<string, Map<string, string>>();
// MF2 catalogs, compiled at build (<lang>.mf2.json), by normalised tag.
let compiled = new Map<string, Map<string, Message>>();
// The msgids compiled as MF2 source messages, and whether an MF2 catalog
// was registered (a msgid no catalog translates then formats as MF2).
let sources = new Map<string, Message>();
let mf2Mode = false;
let defaultLang = COMPILE_TIME_DEFAULT_LANGUAGE;
let defaultSet = false;

/**
 * Override the default language (the one a request without `w17-language`
 * gets, and the second step of every lookup). A second, different value still
 * wins but is returned as a warning, as Go logs it.
 */
export function setDefaultLanguage(lang: string): string | undefined {
  if (lang === "") return undefined;
  const prev = defaultLang;
  const wasSet = defaultSet;
  defaultLang = lang;
  defaultSet = true;
  if (wasSet && normalizeTag(prev) !== normalizeTag(lang)) {
    return `i18n: default language set twice with different values (${prev}, then ${lang}); the last one wins for the whole process`;
  }
  return undefined;
}

/** The configured default language. */
export function defaultLanguage(): string {
  return defaultLang;
}

/** Forget every catalog and restore the default language ("en"). For tests. */
export function reset(): void {
  catalogs = new Map();
  compiled = new Map();
  sources = new Map();
  mf2Mode = false;
  defaultLang = COMPILE_TIME_DEFAULT_LANGUAGE;
  defaultSet = false;
}

// --- .po reading -------------------------------------------------------------

/** One entry of a `.po` file, as read. */
export interface PoEntry {
  readonly msgctxt: string;
  readonly msgid: string;
  readonly msgstr: string;
  readonly fuzzy: boolean;
  readonly plural: boolean;
  /** 1-based line of the entry's first keyword. */
  readonly line: number;
}

/** What {@link parsePo} found: the entries and the lines it could not read. */
export interface PoFile {
  readonly entries: PoEntry[];
  readonly problems: string[];
}

function unquote(s: string): string | undefined {
  if (s.length < 2 || !s.startsWith('"') || !s.endsWith('"')) return undefined;
  let out = "";
  for (let i = 1; i < s.length - 1; i++) {
    const c = s[i]!;
    if (c === '"') return undefined;
    if (c !== "\\") {
      out += c;
      continue;
    }
    const n = s[++i];
    if (i >= s.length - 1 || n === undefined) return undefined;
    switch (n) {
      case "n": out += "\n"; break;
      case "t": out += "\t"; break;
      case "r": out += "\r"; break;
      case '"': out += '"'; break;
      case "\\": out += "\\"; break;
      case "a": out += "\x07"; break;
      case "b": out += "\b"; break;
      case "f": out += "\f"; break;
      case "v": out += "\v"; break;
      default: return undefined;
    }
  }
  return out;
}

/**
 * A minimal gettext `.po` reader: msgctxt / msgid / msgid_plural / msgstr
 * (msgstr[0] for a plural), continuation strings, C escapes, `#,` flags.
 * Obsolete (`#~`) entries and other comments are skipped. What does not read
 * is reported in `problems`, and the rest is still returned.
 */
export function parsePo(body: string): PoFile {
  const entries: PoEntry[] = [];
  const problems: string[] = [];
  type Field = "msgctxt" | "msgid" | "msgid_plural" | "msgstr" | "msgstr_other";
  let cur: { msgctxt?: string; msgid?: string; msgstr?: string; plural: boolean; line: number; fuzzy: boolean } | undefined;
  let field: Field | undefined;
  let pendingFuzzy = false;

  const flush = () => {
    if (cur !== undefined) {
      if (cur.msgid === undefined) problems.push(`line ${cur.line}: an entry with no msgid`);
      else {
        entries.push({
          msgctxt: cur.msgctxt ?? "",
          msgid: cur.msgid,
          msgstr: cur.msgstr ?? "",
          fuzzy: cur.fuzzy,
          plural: cur.plural,
          line: cur.line,
        });
      }
    }
    cur = undefined;
    field = undefined;
  };
  const start = (line: number) => {
    cur = { plural: false, line, fuzzy: pendingFuzzy };
    pendingFuzzy = false;
  };

  const lines = body.split(/\r?\n/);
  for (let i = 0; i < lines.length; i++) {
    const lineNo = i + 1;
    const l = lines[i]!.trim();
    if (l === "") continue;
    if (l.startsWith("#")) {
      // A comment ends the entry before it: comments precede their entry.
      if (cur !== undefined && cur.msgstr !== undefined) flush();
      if (l.startsWith("#,") && l.slice(2).split(",").some((f) => f.trim() === "fuzzy")) pendingFuzzy = true;
      continue;
    }
    if (l.startsWith('"')) {
      const s = unquote(l);
      if (s === undefined || cur === undefined || field === undefined) {
        problems.push(`line ${lineNo}: ${s === undefined ? "malformed string" : "a string outside an entry"}`);
        continue;
      }
      if (field === "msgctxt") cur.msgctxt += s;
      else if (field === "msgid") cur.msgid += s;
      else if (field === "msgstr") cur.msgstr += s;
      continue;
    }
    const m = /^(msgctxt|msgid_plural|msgid|msgstr(?:\[(\d+)\])?)\s+(".*")$/.exec(l);
    if (!m) {
      problems.push(`line ${lineNo}: cannot read ${JSON.stringify(l.length > 40 ? l.slice(0, 40) + "…" : l)}`);
      continue;
    }
    const kw = m[1]!;
    const s = unquote(m[3]!);
    if (s === undefined) {
      problems.push(`line ${lineNo}: malformed string`);
      continue;
    }
    if (kw === "msgctxt") {
      flush();
      start(lineNo);
      cur!.msgctxt = s;
      field = "msgctxt";
    } else if (kw === "msgid") {
      if (cur === undefined || cur.msgid !== undefined) {
        flush();
        start(lineNo);
      }
      cur!.msgid = s;
      field = "msgid";
    } else if (kw === "msgid_plural") {
      if (cur === undefined) {
        problems.push(`line ${lineNo}: msgid_plural outside an entry`);
        continue;
      }
      cur.plural = true;
      field = "msgid_plural";
    } else {
      if (cur === undefined) {
        problems.push(`line ${lineNo}: msgstr outside an entry`);
        continue;
      }
      const idx = m[2];
      if (idx === undefined || idx === "0") {
        cur.msgstr = s;
        field = "msgstr";
      } else {
        cur.msgstr ??= "";
        field = "msgstr_other";
      }
    }
  }
  flush();
  return { entries, problems };
}

// --- registration ------------------------------------------------------------

/**
 * Parse a `.po` body and add its translations under `lang`. Returns the
 * problems found (an empty list for none); whatever reads is registered all
 * the same. Registering a language twice merges the two, the first
 * translation of a msgid winning (a different second one is reported).
 *
 * Header (""), untranslated (empty msgstr), fuzzy, msgctxt and plural entries
 * are not served.
 */
export function registerCatalog(lang: string, body: string | Uint8Array): string[] {
  if (lang === "") return [];
  const text = typeof body === "string" ? body : Buffer.from(body).toString("utf8");
  if (MF2_HEADER.test(text))
    return [
      `${lang}: a MessageFormat 2 catalog (X-W17-Translations: mf2) is served from its compiled ${lang}.mf2.json (registerCompiled; registerDir finds it next to the .po)`,
    ];
  const po = parsePo(text);
  const problems = po.problems.map((p) => `${lang}: ${p}`);
  const entries = new Map<string, string>();
  for (const e of po.entries) {
    if (e.msgid === "") continue;
    if (e.fuzzy) {
      problems.push(`${lang}: line ${e.line}: entry ${JSON.stringify(e.msgid)} is marked fuzzy and is not served until the flag is removed`);
      continue;
    }
    if (e.msgctxt !== "") {
      problems.push(`${lang}: line ${e.line}: entry ${JSON.stringify(e.msgid)} has msgctxt; message contexts are not supported and the entry is not served`);
      continue;
    }
    if (e.plural) {
      problems.push(`${lang}: line ${e.line}: entry ${JSON.stringify(e.msgid)} has plural forms; plurals are not supported and the entry is not served`);
      continue;
    }
    if (e.msgstr !== "" && !entries.has(e.msgid)) entries.set(e.msgid, e.msgstr);
  }
  const key = normalizeTag(lang);
  let cat = catalogs.get(key);
  if (cat === undefined) {
    cat = new Map();
    catalogs.set(key, cat);
  }
  const conflicts: string[] = [];
  for (const [id, s] of entries) {
    const prev = cat.get(id);
    if (prev === undefined) cat.set(id, s);
    else if (prev !== s) conflicts.push(id);
  }
  if (conflicts.length) {
    conflicts.sort();
    problems.push(
      `${lang}: ${conflicts.length} message(s) already registered with a different translation; the first registration is kept: ${JSON.stringify(conflicts)}`,
    );
  }
  return problems;
}

/**
 * {@link registerCatalog} with the problems logged (as warnings) instead of
 * returned. Go's `i18n.Register`.
 */
export function register(lang: string, body: string | Uint8Array): void {
  for (const p of registerCatalog(lang, body)) logger.warn(`i18n: ${p}`);
}

/**
 * An MF2 catalog compiled at build (`<lang>.mf2.json`, written by w17ctl
 * next to its `.po`): the served translations and the msgids that format as
 * MF2 sources, each as the MessageFormat 2 data model.
 */
export interface MF2Compiled {
  translations: Record<string, Message>;
  source: Record<string, Message>;
}

/**
 * Register a compiled MF2 catalog under `lang`. Registering a language twice
 * merges the two, the first translation of a msgid winning (a different
 * second one is reported).
 */
export function registerCompiled(lang: string, c: MF2Compiled): string[] {
  if (lang === "") return [];
  mf2Mode = true;
  const key = normalizeTag(lang);
  let cat = compiled.get(key);
  if (cat === undefined) {
    cat = new Map();
    compiled.set(key, cat);
  }
  const conflicts: string[] = [];
  for (const [id, m] of Object.entries(c.translations ?? {})) {
    const prev = cat.get(id);
    if (prev === undefined) cat.set(id, m);
    else if (JSON.stringify(prev) !== JSON.stringify(m)) conflicts.push(id);
  }
  for (const [id, m] of Object.entries(c.source ?? {})) if (!sources.has(id)) sources.set(id, m);
  if (conflicts.length) {
    conflicts.sort();
    return [
      `${lang}: ${conflicts.length} message(s) already registered with a different translation; the first registration is kept: ${JSON.stringify(conflicts)}`,
    ];
  }
  return [];
}

/** What {@link registerDir} registered: the languages, and the problems found. */
export interface RegisterDirResult {
  languages: string[];
  problems: string[];
}

/**
 * Register every `*.po` under `dir`, at any depth, each under its base file
 * name without `.po` (`i18n/pt_BR.po` → `pt_BR`). Returns the languages
 * registered and the problems found (a tree with no catalog is one).
 */
export function registerDir(dir: string): RegisterDirResult {
  const languages: string[] = [];
  const problems: string[] = [];
  const walk = (d: string) => {
    const ents = readdirSync(d, { withFileTypes: true }).sort((a, b) => (a.name < b.name ? -1 : a.name > b.name ? 1 : 0));
    for (const e of ents) {
      const p = join(d, e.name);
      if (e.isDirectory()) walk(p);
      else if (e.name.endsWith(".po")) {
        const lang = basename(e.name, ".po");
        const body = readFileSync(p, "utf8");
        if (MF2_HEADER.test(body)) {
          const cp = join(d, `${lang}.mf2.json`);
          let comp: MF2Compiled;
          try {
            comp = JSON.parse(readFileSync(cp, "utf8")) as MF2Compiled;
          } catch (err) {
            problems.push(`${p}: a MessageFormat 2 catalog whose compiled ${lang}.mf2.json does not read (${String(err)}); regenerate — its msgids are used`);
            continue;
          }
          for (const pr of registerCompiled(lang, comp)) problems.push(`${cp}: ${pr}`);
        } else {
          for (const pr of registerCatalog(lang, body)) problems.push(`${p}: ${pr}`);
        }
        languages.push(lang);
      }
    }
  };
  walk(dir);
  if (languages.length === 0) problems.push(`i18n: no .po catalog found in ${dir}; messages render untranslated`);
  return { languages, problems };
}

// --- lookup ------------------------------------------------------------------

/**
 * The caller's language: the LAST non-empty `w17-language` value of the
 * request's incoming metadata, else of its outgoing metadata, else the
 * default language.
 */
export function localeFromContext(ctx: Context | undefined): string {
  if (ctx !== undefined) {
    for (const md of [ctx.incoming, ctx.outgoing]) {
      const vals = md.getAll(LANGUAGE_METADATA_KEY);
      for (let i = vals.length - 1; i >= 0; i--) {
        if (vals[i]!.trim() !== "") return vals[i]!;
      }
    }
  }
  return defaultLang;
}

/**
 * Translate `msgid` for the caller `ctx` carries and substitute its
 * `{name}` placeholders from `params`. A msgid no catalog translates comes
 * back as itself (substituted); an empty msgid is "".
 */
export function t(ctx: Context | undefined, msgid: string, params?: Readonly<Record<string, string>>): string {
  if (msgid === "") return "";
  const r = resolve(localeFromContext(ctx), msgid);
  if (r.m !== undefined) return formatMF2(r.m, { locale: r.lang, args: { ...params }, bidi: bidiFor(r.lang) }).text;
  return substitute(r.msg, params);
}

/**
 * {@link t} with typed arguments (Go's `i18n.TArgs`): in an MF2 catalog a
 * number, a bigint, a Date or an MF2 value (`Money`, …) is formatted and
 * selected on as what it is. In a gettext catalog each argument is
 * substituted as its `String()`.
 */
export function tArgs(ctx: Context | undefined, msgid: string, args?: Readonly<Record<string, Arg>>): string {
  if (msgid === "") return "";
  const r = resolve(localeFromContext(ctx), msgid);
  if (r.m !== undefined) return formatMF2(r.m, { locale: r.lang, args: { ...args }, bidi: bidiFor(r.lang) }).text;
  const params: Record<string, string> = {};
  for (const [k, v] of Object.entries(args ?? {})) params[k] = argText(v);
  return substitute(r.msg, params);
}

// An argument as gettext substitutes it: a value's own formatting, else its
// string form.
function argText(v: Arg): string {
  if (typeof v === "object" && !(v instanceof Date)) {
    const s = v.formatString(defaultLang);
    return typeof s === "string" ? s : "";
  }
  return String(v);
}

/** `msgid` in language `lang` (a tag or an Accept-Language list), unsubstituted (an MF2 message formatted with no arguments). */
export function lookup(lang: string, msgid: string): string {
  const r = resolve(lang, msgid);
  return r.m !== undefined ? formatMF2(r.m, { locale: r.lang, bidi: bidiFor(r.lang) }).text : r.msg;
}

interface Resolved {
  msg: string;
  /** The language the message is in: the catalog's, or the default language for the msgid. */
  lang: string;
  /** The MF2 message, when it formats as one. */
  m?: Message;
}

// The per-message chain: the negotiated catalog, the default language's,
// the msgid (go/lib/i18n lookup).
function resolve(lang: string, msgid: string): Resolved {
  const key = negotiateCatalog(lang);
  if (key !== undefined) {
    const r = entry(key, msgid);
    if (r !== undefined) return r;
  }
  const def = normalizeTag(defaultLang);
  const d = entry(def, msgid);
  if (d !== undefined) return d;
  const src = mf2Mode ? sources.get(msgid) : undefined;
  return src !== undefined ? { msg: msgid, lang: defaultLang, m: src } : { msg: msgid, lang: defaultLang };
}

function entry(key: string, msgid: string): Resolved | undefined {
  const m = compiled.get(key)?.get(msgid);
  if (m !== undefined) return { msg: msgid, lang: key, m };
  const s = catalogs.get(key)?.get(msgid);
  return s !== undefined ? { msg: s, lang: key } : undefined;
}

function hasCatalog(key: string): boolean {
  return catalogs.has(key) || compiled.has(key);
}

// The key of the catalog a language value negotiates to.
function negotiateCatalog(lang: string): string | undefined {
  if (Buffer.byteLength(lang, "utf8") <= MAX_LANGUAGE_VALUE) {
    const k = normalizeTag(lang);
    if (hasCatalog(k)) return k;
  }
  for (const tag of acceptLanguageTags(lang)) {
    const k = normalizeTag(tag);
    if (hasCatalog(k)) return k;
    const base = tag.split("-")[0]!;
    if (base !== tag && base !== "und") {
      if (hasCatalog(base)) return base;
    }
  }
  return undefined;
}

// A BCP-47 tag as Accept-Language carries it, by shape: a 2–8 letter language
// then subtags of 1–8 alphanumerics, or an `x-` / `i-` tag.
const TAG = /^(?:[a-z]{2,8}(?:-[a-z0-9]{1,8})*|[ix](?:-[a-z0-9]{1,8})+)$/i;
const QVALUE = /^q\s*=\s*(0(?:\.\d{0,3})?|1(?:\.0{0,3})?)$/i;

/**
 * Parse an Accept-Language list member by member — a member that does not
 * parse is skipped rather than voiding the list — and return the tags with
 * q > 0 in q order (stable). Only the first 512 bytes are read, cut at a
 * member boundary.
 */
export function acceptLanguageTags(v: string): string[] {
  let buf = Buffer.from(v, "utf8");
  if (buf.length > MAX_LANGUAGE_VALUE) {
    buf = buf.subarray(0, MAX_LANGUAGE_VALUE);
    const i = buf.lastIndexOf(0x2c);
    if (i > 0) buf = buf.subarray(0, i);
    v = buf.toString("utf8");
  }
  const ms: { tag: string; q: number }[] = [];
  for (const raw of v.split(",")) {
    const m = raw.trim();
    if (m === "") continue;
    const parts = m.split(";").map((p) => p.trim());
    const tag = parts[0]!;
    if (!TAG.test(tag)) continue;
    let q = 1;
    let ok = true;
    for (const p of parts.slice(1)) {
      const qm = QVALUE.exec(p);
      if (!qm) {
        ok = false;
        break;
      }
      q = Number(qm[1]);
    }
    if (!ok || !(q > 0)) continue;
    ms.push({ tag: canonicalCase(tag), q });
  }
  // Array.prototype.sort is stable.
  ms.sort((a, b) => b.q - a.q);
  return ms.map((m) => m.tag);
}

/** `pt-br` → `pt-BR`, `zh-hant-tw` → `zh-Hant-TW`: BCP-47's conventional case. */
function canonicalCase(tag: string): string {
  return tag
    .split("-")
    .map((s, i) => (i === 0 ? s.toLowerCase() : s.length === 2 ? s.toUpperCase() : s.length === 4 ? s[0]!.toUpperCase() + s.slice(1).toLowerCase() : s.toLowerCase()))
    .join("-");
}

/** One map key for every spelling of a tag: trimmed, `_` → `-`, lower case. */
export function normalizeTag(tag: string): string {
  return tag.trim().replaceAll("_", "-").toLowerCase();
}

/**
 * Replace each `{name}` in `msg` with `params[name]`, in one left-to-right
 * pass: a substituted value is never rescanned, and a name `params` lacks
 * stays verbatim.
 */
export function substitute(msg: string, params?: Readonly<Record<string, string>>): string {
  if (params === undefined || !msg.includes("{")) return msg;
  const keys = Object.keys(params);
  if (keys.length === 0) return msg;
  let out = "";
  let i = 0;
  while (i < msg.length) {
    if (msg[i] === "{") {
      const end = msg.indexOf("}", i + 1);
      if (end >= 0) {
        const name = msg.slice(i + 1, end);
        if (!name.includes("{") && Object.hasOwn(params, name)) {
          out += params[name]!;
          i = end + 1;
          continue;
        }
      }
    }
    out += msg[i]!;
    i++;
  }
  return out;
}
