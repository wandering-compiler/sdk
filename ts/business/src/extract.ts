/**
 * `w17-business extract`: read the sentences a project's handlers raise, so
 * its translation catalogs can carry them. The TypeScript twin of sdk/go's
 * `tooling/i18nextract`, writing the same `w17-i18n-extract/1` catalog.
 *
 * It runs where the code is, on the developer's machine, and reads the msgid
 * argument of every `userError` (and the deprecated `forUser` / `forUserWith`;
 * argument 3) and `t` (argument 2) imported from `@w17/business` — named,
 * renamed (`as`) or through a namespace import (`w.userError`). A msgid is read when it is a
 * constant: a string literal, a template literal with no substitution, a `+`
 * of constants, parentheses, or a top-level `const` of the same directory
 * (`import { BUSY } from "./messages.ts"`). A `userError` (`forUser`/`forUserWith`) msgid
 * that is not one is warned about; `t`'s never is (a helper translating what
 * it is handed is ordinary).
 *
 * Loaded only by that command: the `typescript` parser stays out of `serve`.
 */

import { readFileSync, readdirSync, statSync } from "node:fs";
import { dirname, posix, relative, resolve, sep } from "node:path";
import ts from "typescript";

/** The name of the catalog shape. */
export const FORMAT = "w17-i18n-extract/1";

const SDK_MODULE = "@w17/business";

/** The msgid's argument index per SDK function, and whether a non-constant is warned about. */
const MSGID_ARG: Readonly<Record<string, { index: number; warn: boolean }>> = {
  userError: { index: 2, warn: true },
  forUser: { index: 2, warn: true },
  forUserWith: { index: 2, warn: true },
  t: { index: 1, warn: false },
};

/**
 * One source file: its root-relative slash path and body. A `constsOnly`
 * file lends its constants to its directory but is not itself harvested.
 */
export interface SourceFile {
  readonly path: string;
  readonly contents: string;
  readonly constsOnly?: boolean;
}

/** One sentence and every place it is raised (`path:line`, sorted). */
export interface Message {
  readonly msgid: string;
  readonly msgctxt?: string;
  readonly locations: string[];
}

/** The harvest: sentences sorted by msgid, and warnings (`path:line: …`) sorted. */
export interface Result {
  readonly messages: Message[];
  readonly warnings: string[];
}

/** Whether a file is one the harvest reads. */
export function isSource(path: string): boolean {
  if (!/\.(?:ts|mts|cts)$/.test(path)) return false;
  return !/\.d\.(?:ts|mts|cts)$/.test(path) && !/\.(?:test|spec)\.(?:ts|mts|cts)$/.test(path);
}

/** Byte order of the UTF-8 encodings, as Go's string comparison. */
export function compareUtf8(a: string, b: string): number {
  return Buffer.compare(Buffer.from(a, "utf8"), Buffer.from(b, "utf8"));
}

// Go's unicode.IsSpace, for strings.TrimSpace.
const GO_SPACE = /^[\t\n\v\f\r \u0085\u00a0\u1680\u2000-\u200a\u2028\u2029\u202f\u205f\u3000]*$/;

interface Parsed {
  path: string;
  sf: ts.SourceFile;
}

/** The constant string `e` evaluates to, or undefined. */
function evalString(e: ts.Expression, lookupConst: (name: string) => string | undefined): string | undefined {
  if (ts.isStringLiteral(e) || ts.isNoSubstitutionTemplateLiteral(e)) return e.text;
  if (ts.isParenthesizedExpression(e)) return evalString(e.expression, lookupConst);
  if (ts.isBinaryExpression(e) && e.operatorToken.kind === ts.SyntaxKind.PlusToken) {
    const l = evalString(e.left, lookupConst);
    if (l === undefined) return undefined;
    const r = evalString(e.right, lookupConst);
    return r === undefined ? undefined : l + r;
  }
  if (ts.isIdentifier(e)) return lookupConst(e.text);
  return undefined;
}

/** A file's top-level `const NAME = <expr>` declarations. */
function topLevelConsts(sf: ts.SourceFile, into: Map<string, ts.Expression>): void {
  for (const st of sf.statements) {
    if (!ts.isVariableStatement(st)) continue;
    if (!(st.declarationList.flags & ts.NodeFlags.Const)) continue;
    for (const d of st.declarationList.declarations) {
      if (ts.isIdentifier(d.name) && d.initializer !== undefined && !into.has(d.name.text)) {
        into.set(d.name.text, d.initializer);
      }
    }
  }
}

/** Local names bound to the SDK's harvested functions, and the SDK namespace names. */
function sdkImports(sf: ts.SourceFile): { named: Map<string, string>; namespaces: Set<string> } {
  const named = new Map<string, string>();
  const namespaces = new Set<string>();
  for (const st of sf.statements) {
    if (!ts.isImportDeclaration(st) || !ts.isStringLiteral(st.moduleSpecifier) || st.moduleSpecifier.text !== SDK_MODULE) continue;
    const b = st.importClause?.namedBindings;
    if (b === undefined || st.importClause?.isTypeOnly) continue;
    if (ts.isNamespaceImport(b)) namespaces.add(b.name.text);
    else {
      for (const el of b.elements) {
        if (el.isTypeOnly) continue;
        const imported = (el.propertyName ?? el.name).text;
        if (imported in MSGID_ARG) named.set(el.name.text, imported);
      }
    }
  }
  return { named, namespaces };
}

/** Read the sentences out of files. */
export function harvest(files: readonly SourceFile[]): Result {
  const all: Parsed[] = [];
  const constDecls = new Map<string, Map<string, ts.Expression>>();
  for (const f of files) {
    if (!isSource(f.path)) continue;
    const sf = ts.createSourceFile(f.path, f.contents, ts.ScriptTarget.Latest, true, ts.ScriptKind.TS);
    // A file that does not parse is the compiler's to report.
    if (((sf as unknown as { parseDiagnostics?: readonly unknown[] }).parseDiagnostics?.length ?? 0) > 0) continue;
    if (!f.constsOnly) all.push({ path: f.path, sf });
    const dir = posix.dirname(f.path);
    let m = constDecls.get(dir);
    if (m === undefined) {
      m = new Map();
      constDecls.set(dir, m);
    }
    topLevelConsts(sf, m);
  }

  // A directory's constants, evaluated on demand (a const may name another).
  const resolvers = new Map<string, (name: string) => string | undefined>();
  const resolverFor = (dir: string) => {
    let r = resolvers.get(dir);
    if (r !== undefined) return r;
    const decls = constDecls.get(dir) ?? new Map<string, ts.Expression>();
    const done = new Map<string, string | undefined>();
    const active = new Set<string>();
    r = (name: string): string | undefined => {
      if (done.has(name)) return done.get(name);
      const e = decls.get(name);
      if (e === undefined || active.has(name)) return undefined;
      active.add(name);
      const v = evalString(e, r!);
      active.delete(name);
      done.set(name, v);
      return v;
    };
    resolvers.set(dir, r);
    return r;
  };

  const locs = new Map<string, Set<string>>();
  const warnings: string[] = [];
  for (const p of all) {
    const { named, namespaces } = sdkImports(p.sf);
    if (named.size === 0 && namespaces.size === 0) continue;
    const consts = resolverFor(posix.dirname(p.path));
    const visit = (n: ts.Node): void => {
      if (ts.isCallExpression(n)) {
        let fn: string | undefined;
        let shown = "";
        const callee = n.expression;
        if (ts.isIdentifier(callee)) {
          fn = named.get(callee.text);
          shown = callee.text;
        } else if (ts.isPropertyAccessExpression(callee) && ts.isIdentifier(callee.expression) && namespaces.has(callee.expression.text)) {
          const name = callee.name.text;
          if (name in MSGID_ARG) fn = name;
          shown = `${callee.expression.text}.${name}`;
        }
        const spec = fn === undefined ? undefined : MSGID_ARG[fn];
        const arg = spec === undefined ? undefined : n.arguments[spec.index];
        if (spec !== undefined && arg !== undefined && !ts.isSpreadElement(arg)) {
          const line = p.sf.getLineAndCharacterOfPosition(arg.getStart(p.sf)).line + 1;
          const msgid = evalString(arg, consts);
          if (msgid === undefined) {
            if (spec.warn) {
              warnings.push(
                `${p.path}:${line}: the sentence passed to ${shown} is not a constant, so no translation catalog can carry it — ` +
                  "pass the sentence as a string literal or a const (a value goes in a {placeholder}, filled from params)",
              );
            }
          } else if (!GO_SPACE.test(msgid)) {
            let at = locs.get(msgid);
            if (at === undefined) {
              at = new Set();
              locs.set(msgid, at);
            }
            at.add(`${p.path}:${line}`);
          }
        }
      }
      ts.forEachChild(n, visit);
    };
    visit(p.sf);
  }

  const messages: Message[] = [...locs].map(([msgid, at]) => ({ msgid, locations: [...at].sort(compareUtf8) }));
  messages.sort((a, b) => compareUtf8(a.msgid, b.msgid));
  warnings.sort(compareUtf8);
  return { messages, warnings };
}

/** A JSON string as Go's encoding/json writes it with HTML escaping off. */
function goJSONString(s: string): string {
  let out = '"';
  for (const ch of s) {
    const c = ch.codePointAt(0)!;
    if (ch === '"') out += '\\"';
    else if (ch === "\\") out += "\\\\";
    else if (ch === "\n") out += "\\n";
    else if (ch === "\r") out += "\\r";
    else if (ch === "\t") out += "\\t";
    else if (ch === "\b") out += "\\b";
    else if (ch === "\f") out += "\\f";
    else if (c < 0x20 || c === 0x2028 || c === 0x2029) out += "\\u" + c.toString(16).padStart(4, "0");
    else if (c >= 0xd800 && c <= 0xdfff) out += "\ufffd"; // a lone surrogate: Go writes invalid UTF-8 as U+FFFD
    else out += ch;
  }
  return out + '"';
}

/**
 * The catalog, byte for byte as Go's MarshalCatalog writes it: two-space
 * indented JSON, keys in a fixed order, msgctxt only when set, a trailing
 * newline.
 */
export function marshalCatalog(messages: readonly Message[]): string {
  if (messages.length === 0) return `{\n  "format": ${goJSONString(FORMAT)},\n  "messages": []\n}\n`;
  const items = messages.map((m) => {
    const fields = [`      "msgid": ${goJSONString(m.msgid)}`];
    if (m.msgctxt) fields.push(`      "msgctxt": ${goJSONString(m.msgctxt)}`);
    const locs = m.locations.length === 0 ? "null" : `[\n${m.locations.map((l) => `        ${goJSONString(l)}`).join(",\n")}\n      ]`;
    fields.push(`      "locations": ${locs}`);
    return `    {\n${fields.join(",\n")}\n    }`;
  });
  return `{\n  "format": ${goJSONString(FORMAT)},\n  "messages": [\n${items.join(",\n")}\n  ]\n}\n`;
}

const SKIP_DIRS = new Set(["node_modules", "dist"]);

/**
 * The source files under `paths` (files or directories, default `root`), as
 * root-relative slash paths, and — for their constants only — the other
 * source files of their directories. Directories named node_modules or dist,
 * and hidden ones, are not entered.
 */
export function collect(root: string, paths: readonly string[] = []): SourceFile[] {
  const absRoot = resolve(root);
  const seen = new Set<string>();
  const out: SourceFile[] = [];
  const add = (abs: string, constsOnly = false) => {
    if (seen.has(abs) || !isSource(abs)) return;
    seen.add(abs);
    const rel = relative(absRoot, abs).split(sep).join("/");
    out.push({ path: rel, contents: readFileSync(abs, "utf8"), ...(constsOnly ? { constsOnly } : {}) });
  };
  const walk = (dir: string) => {
    for (const e of readdirSync(dir, { withFileTypes: true }).sort((a, b) => compareUtf8(a.name, b.name))) {
      const p = resolve(dir, e.name);
      if (e.isDirectory()) {
        if (!SKIP_DIRS.has(e.name) && !e.name.startsWith(".")) walk(p);
      } else if (e.isFile()) add(p);
    }
  };
  for (const p of paths.length ? paths : [absRoot]) {
    const abs = resolve(p);
    if (statSync(abs).isDirectory()) walk(abs);
    else add(abs);
  }
  // A named file's directory lends it its constants, whether named or not.
  for (const dir of new Set(out.map((f) => dirname(resolve(absRoot, f.path))))) {
    for (const e of readdirSync(dir, { withFileTypes: true })) {
      if (e.isFile()) add(resolve(dir, e.name), true);
    }
  }
  return out;
}

/** `w17-business extract --root DIR [paths…]`: catalog on stdout, warnings on stderr. */
export function runExtract(root: string, paths: readonly string[], out: (s: string) => void, err: (s: string) => void): number {
  const res = harvest(collect(root, paths));
  for (const w of res.warnings) err(w + "\n");
  out(marshalCatalog(res.messages));
  return 0;
}
