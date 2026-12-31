/**
 * `w17-business extract-web`: read the sentences a web app translates through
 * its generated client, so the project's catalogs can carry the app's own copy
 * beside w17's. The front end's counterpart of extract.ts, printing the same
 * `w17-i18n-extract/1` catalog.
 *
 * It reads `.ts`, `.tsx`, `.js`, `.jsx`, `.vue` and `.svelte` files, scripts
 * and templates, and harvests what is imported from the generated client:
 *
 * - `t(lang, "…", params)`;
 * - the function `useT()` or `translator(lang)` returns, called as
 *   `t("…", params)`: through a variable, a hook or an (async) helper of the
 *   app's own, an object that holds it (`const { t } = useCopy()`), `useMemo`,
 *   Vue's `computed` and Svelte's `$derived`; and a parameter or a component's
 *   prop typed `TranslateFn`;
 * - `msg("…")`, which marks a sentence kept away from the call that
 *   translates it (a menu, a table of labels).
 *
 * Not followed: a class's fields, React context, and props typed by an
 * interface of another file.
 *
 * A name counts by where it comes from, never by how it is spelled: `t` of
 * another library, or a local `t` that hides the client's, is not read. The
 * client is found through relative imports, the app's tsconfig `paths`, the
 * usual aliases (`@/`, `~/`, `$lib/`), its package name, and re-exports of the
 * app's own modules.
 *
 * A sentence is read when it is a constant: a literal, a concatenation, a
 * `const` of the file or imported from the app, each branch of a conditional,
 * the entries of a constant table. One that is not is warned about in `msg`
 * only: translating a value the code was handed (a label marked with `msg`, a
 * sentence of the server) is what `t` is for.
 */

import { existsSync, readFileSync, readdirSync, statSync } from "node:fs";
import { dirname, posix, relative, resolve, sep } from "node:path";
import ts from "typescript";
import {
  type Message,
  type Result,
  checkParams,
  compareUtf8,
  evalString,
  isBlank,
  marshalCatalog,
  paramNames,
} from "./extract.js";

/** What a value is to the harvest. */
type Kind =
  /** `t(lang, msgid, params)` */
  | "t"
  /** `(msgid, params)`: what useT() and translator() return */
  | "translate"
  /** `msg(msgid)` */
  | "msg"
  /** the type `TranslateFn` */
  | "type"
  /** a module: `import * as api` */
  | { readonly module: (name: string) => Binding | undefined }
  /** a function that returns one: `useT`, or a hook around it */
  | { readonly returns: Kind }
  /** an object that holds some: a component's props, `{ t, lang }` */
  | { readonly props: ReadonlyMap<string, Kind> };

const MAKE: Kind = { returns: "translate" };

const CLIENT_NAMES: ReadonlyMap<string, Kind> = new Map<string, Kind>([
  ["t", "t"],
  ["useT", MAKE],
  ["translator", MAKE],
  ["msg", "msg"],
  ["TranslateFn", "type"],
]);

/** A file that may import one of them; only then does its not parsing matter. */
const IMPORTS = /\{[^{}]*\b(?:t|useT|translator|msg|TranslateFn)\b[^{}]*\}\s*from\b|[\w$]\s*\.\s*(?:t|useT|translator|msg)\s*\(/;

const SCRIPT = /\.(?:ts|tsx|mts|cts|js|jsx|mjs|cjs)$/;
const COMPONENT = /\.(?:vue|svelte)$/;
const SKIP_DIRS = new Set(["node_modules", "dist", "build", "out", "coverage", "__tests__", "__mocks__"]);
const SUFFIXES = ["", ".ts", ".tsx", ".mts", ".js", ".jsx", ".mjs", ".vue", ".svelte", "/index.ts", "/index.tsx", "/index.js", "/index.jsx"];
/** Aliases a bundler or framework resolves without the tsconfig saying so. */
const ALIAS = /^(?:@|~|#|\$lib)\/(.*)$/;

/** Whether the harvest reads a file: a script or component that is no test and no declaration. */
export function isWebSource(path: string): boolean {
  if (/\.d\.(?:ts|mts|cts)$/.test(path) || /\.(?:test|spec|stories)\.[a-z]+$/.test(path)) return false;
  return SCRIPT.test(path) || COMPONENT.test(path);
}

/** One parsed script: a file's, or one `<script>` block of a component. */
interface Unit {
  readonly path: string;
  readonly sf: ts.SourceFile;
  /** Lines of the file before the script's first. */
  readonly line: number;
}

interface WebFile {
  readonly path: string;
  readonly units: readonly Unit[];
  /** A component's text with scripts, styles and comments blanked out. */
  readonly template?: string;
  /** A script of it that may translate does not parse. */
  readonly broken: boolean;
}

const lineOf = (text: string, at: number) => {
  let n = 0;
  for (let i = text.indexOf("\n"); i >= 0 && i < at; i = text.indexOf("\n", i + 1)) n++;
  return n;
};

const blank = (s: string) => s.replace(/[^\n]/g, " ");

function parse(path: string, contents: string): WebFile {
  const unit = (text: string, line: number, kind: ts.ScriptKind): Unit[] => {
    const sf = ts.createSourceFile(path, text, ts.ScriptTarget.Latest, true, kind);
    if (((sf as unknown as { parseDiagnostics?: readonly unknown[] }).parseDiagnostics?.length ?? 0) === 0) return [{ path, sf, line }];
    broken = true;
    return [];
  };
  let broken = false;
  if (!COMPONENT.test(path)) {
    const units = unit(contents, 0, /\.(?:ts|mts|cts)$/.test(path) ? ts.ScriptKind.TS : ts.ScriptKind.TSX);
    return { path, units, broken: broken && IMPORTS.test(contents) };
  }
  const units: Unit[] = [];
  const template = contents
    .replace(/<!--[\s\S]*?-->/g, blank)
    .replace(/<script\b(?:"[^"]*"|'[^']*'|[^>"'])*\/>/gi, blank)
    .replace(/(<script\b(?:"[^"]*"|'[^']*'|[^>"'])*>)([\s\S]*?)(<\/script\s*>)/gi, (all, open: string, body: string, _close: string, at: number) => {
      // Data (`application/ld+json`), or markup in a string, is no script of it.
      const type = /\stype\s*=\s*["']?([^"'\s>]+)/i.exec(open)?.[1] ?? "module";
      if (!/^(?:module|ts|text\/(?:javascript|typescript|babel))$/i.test(type) || /["'`]\s*$/.test(contents.slice(Math.max(0, at - 40), at))) return blank(all);
      const kind = /\blang\s*=\s*["']?(?:tsx|jsx)/i.test(open) ? ts.ScriptKind.TSX : ts.ScriptKind.TS;
      units.push(...unit(body, lineOf(contents, at + open.length), kind));
      return blank(all);
    })
    .replace(/<style\b[\s\S]*?<\/style\s*>/gi, blank);
  return { path, units, template, broken: broken && IMPORTS.test(contents) };
}

/** Where an import leads: into a generated client, to a module of the app, or elsewhere. */
type Target = { readonly client: true } | { readonly file: string } | undefined;

/** A client is its directory, or `DIR=NAME` when its package.json is not on disk (yet). */
function clientOf(c: string): { readonly dir: string; readonly name?: string } {
  const eq = c.indexOf("=");
  const dir = posix.normalize(eq < 0 ? c : c.slice(0, eq)).replace(/\/$/, "");
  return eq < 0 ? { dir } : { dir, name: c.slice(eq + 1) };
}

class Project {
  private readonly files = new Map<string, WebFile>();
  private readonly targets = new Map<string, Target>();
  private readonly configs = new Map<string, ts.CompilerOptions>();
  private readonly scopes = new Map<string, Scope>();

  private readonly root: string;
  private readonly clients: readonly string[];
  private readonly packages: readonly string[];
  private readonly apps: readonly string[];

  constructor(root: string, clients: readonly string[], apps: readonly string[]) {
    this.root = root;
    this.clients = clients.map((c) => clientOf(c).dir);
    this.packages = clients.flatMap((c) => {
      const { dir, name } = clientOf(c);
      if (name !== undefined) return [name];
      const p = resolve(root, dir, "package.json");
      if (!existsSync(p)) return [];
      const n = (JSON.parse(readFileSync(p, "utf8")) as { name?: unknown }).name;
      return typeof n === "string" && n !== "" ? [n] : [];
    });
    this.apps = apps;
  }

  file(path: string): WebFile {
    let f = this.files.get(path);
    if (f === undefined) {
      f = parse(path, readFileSync(resolve(this.root, path), "utf8"));
      this.files.set(path, f);
    }
    return f;
  }

  private at(path: string): Target {
    for (const c of this.clients) if (path === c || path.startsWith(`${c}/`)) return { client: true };
    // The app's module, or `./x.js` written for `./x.ts`.
    for (const base of new Set([path, path.replace(/\.(m?)js(x?)$/, ".$1ts$2"), path.replace(/\.js$/, ".tsx"), path.replace(/\.[mc]?jsx?$/, "")])) {
      for (const s of SUFFIXES) {
        const abs = resolve(this.root, base + s);
        if (isWebSource(base + s) && existsSync(abs) && statSync(abs).isFile()) return { file: base + s };
      }
    }
    return undefined;
  }

  /** The nearest tsconfig.json or jsconfig.json's options, for its `paths`. */
  private options(dir: string): ts.CompilerOptions {
    let o = this.configs.get(dir);
    if (o !== undefined) return o;
    o = {};
    const name = ["tsconfig.json", "jsconfig.json"].map((n) => resolve(this.root, dir, n)).find((p) => existsSync(p));
    if (name !== undefined) {
      const read = ts.readConfigFile(name, (p) => ts.sys.readFile(p));
      // Only the options: listing the app's files is not needed.
      const host = { ...ts.sys, readDirectory: () => [] };
      const parsed = (config: unknown, file: string) => ts.parseJsonConfigFileContent(config ?? {}, host, dirname(file), undefined, file);
      const own = parsed(read.config, name);
      o = own.options;
      // Vite's: the root config only refers to the one that has the paths.
      for (const ref of o.paths === undefined ? (own.projectReferences ?? []) : []) {
        const file = ref.path.endsWith(".json") ? ref.path : resolve(ref.path, "tsconfig.json");
        if (!existsSync(file)) continue;
        const of = parsed(ts.readConfigFile(file, (p) => ts.sys.readFile(p)).config, file).options;
        if (of.paths === undefined) continue;
        o = of;
        break;
      }
    }
    if (o.paths === undefined && dir !== "." && dir !== "") o = this.options(posix.dirname(dir));
    this.configs.set(dir, o);
    return o;
  }

  /** The modules a specifier can name through `paths`, as root-relative paths. */
  private mapped(from: string, spec: string): string[] {
    const o = this.options(posix.dirname(from));
    const base = o.baseUrl ?? (o as { pathsBasePath?: string }).pathsBasePath;
    const out: string[] = [];
    if (base === undefined) return out;
    const add = (p: string) => {
      const rel = relative(this.root, resolve(base, p)).split(sep).join("/");
      if (rel !== "" && !rel.startsWith("..")) out.push(rel);
    };
    for (const [pattern, to] of Object.entries(o.paths ?? {})) {
      const star = pattern.indexOf("*");
      if (star < 0) {
        if (pattern === spec) to.forEach(add);
        continue;
      }
      const [head, tail] = [pattern.slice(0, star), pattern.slice(star + 1)];
      if (spec.length >= head.length + tail.length && spec.startsWith(head) && spec.endsWith(tail)) {
        const hole = spec.slice(head.length, spec.length - tail.length);
        for (const t of to) add(t.replace("*", () => hole));
      }
    }
    if (o.baseUrl !== undefined) add(spec);
    return out;
  }

  resolve(from: string, spec: string): Target {
    const key = `${posix.dirname(from)}\0${spec}`;
    if (this.targets.has(key)) return this.targets.get(key);
    let found: Target;
    if (spec.startsWith(".")) {
      found = this.at(posix.join(posix.dirname(from), spec));
    } else if (this.packages.some((p) => spec === p || spec.startsWith(`${p}/`))) {
      found = { client: true };
    } else {
      const candidates = this.mapped(from, spec);
      const alias = ALIAS.exec(spec)?.[1];
      if (alias !== undefined) {
        const app = this.apps.filter((a) => a === "." || from.startsWith(`${a}/`)).sort((a, b) => b.length - a.length)[0] ?? ".";
        for (const d of ["src", "", "app", "src/lib"]) candidates.push(posix.join(app, d, alias));
      }
      for (const c of candidates) {
        found = this.at(c);
        if (found !== undefined) break;
      }
    }
    this.targets.set(key, found);
    return found;
  }

  /** Where the module a specifier names defines what it exports as `name`. */
  private origin(from: string, spec: string, name: string, seen: Set<string> = new Set()): Origin | undefined {
    const target = this.resolve(from, spec);
    if (target === undefined) return undefined;
    if ("client" in target) return { client: name };
    const { file } = target;
    const key = `${file}\0${name}`;
    if (seen.has(key)) return undefined;
    seen.add(key);
    const statements = this.file(file).units.flatMap(({ sf }) => [...sf.statements]);
    const all: string[] = [];
    for (const st of statements) {
      if (ts.isExportDeclaration(st)) {
        const to = st.moduleSpecifier !== undefined && ts.isStringLiteral(st.moduleSpecifier) ? st.moduleSpecifier.text : undefined;
        if (st.exportClause === undefined) {
          if (to !== undefined) all.push(to);
        } else if (ts.isNamespaceExport(st.exportClause)) {
          if (st.exportClause.name.text === name && to !== undefined) return { from: file, module: to };
        } else {
          for (const el of st.exportClause.elements) {
            if (el.name.text !== name) continue;
            const of = (el.propertyName ?? el.name).text;
            return to === undefined ? { file, name: of } : this.origin(file, to, of, seen);
          }
        }
      } else if (ts.isExportAssignment(st)) {
        if (name === "default") return { file, name };
      } else if (exportsName(st, name)) {
        return { file, name };
      }
    }
    // What the module names itself goes before what it passes on whole.
    for (const to of name === "default" ? [] : all) {
      const o = this.origin(file, to, name, seen);
      if (o !== undefined && !("client" in o && !CLIENT_NAMES.has(o.client))) return o;
    }
    return undefined;
  }

  /** What an import of `name` from a module is. */
  private imported(from: string, spec: string, name: string): Binding | undefined {
    const o = this.origin(from, spec, name);
    if (o === undefined) return undefined;
    if ("client" in o) return plain(CLIENT_NAMES.get(o.client));
    if ("module" in o) return this.module(o.from, o.module);
    return this.scope(o.file).find(o.name);
  }

  private module(from: string, spec: string): Binding {
    return plain({ module: (name) => this.imported(from, spec, name) });
  }

  private bindImport(scope: Scope, local: string, from: string, spec: string, name: string): void {
    const found = once(() => this.imported(from, spec, name));
    scope.set(local, { kind: () => found()?.kind(), init: () => found()?.init() });
  }

  /** A file's top-level names. A component's scripts share one scope. */
  scope(path: string): Scope {
    let scope = this.scopes.get(path);
    if (scope !== undefined) return scope;
    this.scopes.set(path, (scope = new Scope()));
    for (const { sf } of this.file(path).units) {
      declare(scope, sf.statements);
      for (const st of sf.statements) {
        if (ts.isExportAssignment(st)) scope.set("default", bindingOf(scope, () => kindOf(st.expression, scope), st.expression));
        if (!ts.isImportDeclaration(st) || !ts.isStringLiteral(st.moduleSpecifier)) continue;
        const spec = st.moduleSpecifier.text;
        const clause = st.importClause;
        if (clause?.name !== undefined) this.bindImport(scope, clause.name.text, path, spec, "default");
        const b = clause?.namedBindings;
        if (b === undefined) continue;
        if (ts.isNamespaceImport(b)) {
          scope.set(b.name.text, this.resolve(path, spec) === undefined ? plain(undefined) : this.module(path, spec));
          continue;
        }
        for (const el of b.elements) this.bindImport(scope, el.name.text, path, spec, (el.propertyName ?? el.name).text);
      }
    }
    return scope;
  }
}

/** The definition an import leads to: a name of the client, or of a file. */
type Origin = { readonly client: string } | { readonly file: string; readonly name: string } | { readonly from: string; readonly module: string };

function exportsName(st: ts.Statement, name: string): boolean {
  const has = (k: ts.SyntaxKind) => ts.canHaveModifiers(st) && (ts.getModifiers(st)?.some((m) => m.kind === k) ?? false);
  if (!has(ts.SyntaxKind.ExportKeyword)) return false;
  if (ts.isEnumDeclaration(st)) return st.name.text === name;
  if (ts.isVariableStatement(st)) return st.declarationList.declarations.some((d) => ts.isIdentifier(d.name) && d.name.text === name);
  if (!ts.isFunctionDeclaration(st)) return false;
  return has(ts.SyntaxKind.DefaultKeyword) ? name === "default" : st.name?.text === name;
}

/** Compute once; undefined while computing, so a cycle of definitions ends. */
function once<T>(f: () => T | undefined): () => T | undefined {
  let state: { readonly value: T | undefined } | "new" | "active" = "new";
  return () => {
    if (state === "active") return undefined;
    if (state === "new") {
      state = "active";
      state = { value: f() };
    }
    return state.value;
  };
}

/** What a name stands for. */
interface Binding {
  readonly kind: () => Kind | undefined;
  /** A `const`'s initializer or an enum, and the scope to read it in. */
  readonly init: () => Constant | undefined;
}

interface Constant {
  readonly expr: ts.Expression | ts.EnumDeclaration;
  readonly scope: Scope;
}

const plain = (kind: Kind | undefined): Binding => ({ kind: () => kind, init: () => undefined });

function bindingOf(scope: Scope, kind: () => Kind | undefined, init?: Constant["expr"]): Binding {
  return { kind: once(kind), init: () => (init === undefined ? undefined : { expr: init, scope }) };
}

/** A scope's names; one that is nothing of the client's still hides an outer one. */
class Scope {
  private readonly names = new Map<string, Binding>();
  private readonly outer: Scope | undefined;
  constructor(outer?: Scope) {
    this.outer = outer;
  }
  set(name: string, b: Binding): void {
    this.names.set(name, b);
  }
  find(name: string): Binding | undefined {
    return this.names.get(name) ?? this.outer?.find(name);
  }
  kind(name: string): Kind | undefined {
    return this.find(name)?.kind();
  }
}

function unwrap(e: ts.Expression): ts.Expression {
  while (
    ts.isParenthesizedExpression(e) ||
    ts.isAsExpression(e) ||
    ts.isSatisfiesExpression(e) ||
    ts.isNonNullExpression(e) ||
    ts.isAwaitExpression(e)
  ) {
    e = e.expression;
  }
  return e;
}

/** The last name of `useMemo` or `React.useMemo`. */
function lastName(e: ts.Expression): string {
  return ts.isIdentifier(e) ? e.text : ts.isPropertyAccessExpression(e) ? e.name.text : "";
}

function member(k: Kind | undefined, name: string): Kind | undefined {
  if (k === undefined) return undefined;
  // A Vue ref of one.
  if (k === "translate") return name === "value" ? k : undefined;
  if (typeof k !== "object") return undefined;
  return "module" in k ? k.module(name)?.kind() : "props" in k ? k.props.get(name) : undefined;
}

const returned = (k: Kind | undefined): Kind | undefined => (typeof k === "object" && "returns" in k ? k.returns : undefined);

function objectKind(entries: Iterable<readonly [string, Kind | undefined]>): Kind | undefined {
  const props = new Map<string, Kind>();
  for (const [name, k] of entries) if (k !== undefined) props.set(name, k);
  return props.size > 0 ? { props } : undefined;
}

/** A chain longer than this (a generated builder, a query) holds no translator. */
const MAX_CHAIN = 50;

function long(e: ts.Expression): boolean {
  let n = 0;
  for (; ; n++) {
    if (n > MAX_CHAIN) return true;
    if (ts.isPropertyAccessExpression(e) || ts.isCallExpression(e) || ts.isElementAccessExpression(e)) e = e.expression;
    else if (ts.isBinaryExpression(e)) e = e.left;
    else if (ts.isConditionalExpression(e)) e = e.whenFalse;
    else if (unwrap(e) !== e) e = unwrap(e);
    else return false;
  }
}

/** What an expression's value is. */
function kindOf(e: ts.Expression, scope: Scope): Kind | undefined {
  e = unwrap(e);
  if (ts.isIdentifier(e)) {
    const b = scope.find(e.text);
    // Svelte: `$t` is the value of the store `t`.
    return b === undefined && e.text.length > 1 && e.text.startsWith("$") ? scope.kind(e.text.slice(1)) : b?.kind();
  }
  if (long(e)) return undefined;
  if (ts.isArrowFunction(e) || ts.isFunctionExpression(e)) return functionKind(e, scope);
  if (ts.isPropertyAccessExpression(e)) return member(kindOf(e.expression, scope), e.name.text);
  if (ts.isConditionalExpression(e)) return kindOf(e.whenTrue, scope) ?? kindOf(e.whenFalse, scope);
  if (ts.isBinaryExpression(e) && isChoice(e)) return kindOf(e.left, scope) ?? kindOf(e.right, scope);
  if (ts.isObjectLiteralExpression(e)) {
    return objectKind(
      e.properties.map((p) => {
        if (ts.isShorthandPropertyAssignment(p)) return [p.name.text, scope.kind(p.name.text)] as const;
        if (ts.isPropertyAssignment(p) && ts.isIdentifier(p.name)) return [p.name.text, kindOf(p.initializer, scope)] as const;
        return ["", undefined] as const;
      }),
    );
  }
  if (!ts.isCallExpression(e)) return undefined;
  const k = returned(kindOf(e.expression, scope));
  if (k !== undefined) return k;
  const first = e.arguments[0];
  switch (lastName(e.expression)) {
    case "defineProps":
      return typeKind(e.typeArguments?.[0], scope);
    case "$derived": // Svelte: `const t = $derived(translator(lang))`
    case "withDefaults":
    case "cache": // React's per-request memo of a server component
      return first === undefined ? undefined : kindOf(first, scope);
    case "derived": {
      // Svelte's store: `derived(lang, ($lang) => translator($lang))`.
      const f = e.arguments[1];
      return f === undefined ? undefined : returned(kindOf(f, scope));
    }
    case "useMemo":
    case "computed":
    case "by": // $derived.by
      return first === undefined ? undefined : returned(kindOf(first, scope));
  }
  return undefined;
}

/** `a || b`, `a ?? b`, `a && b`: the value is one of the sides. */
function isChoice(e: ts.BinaryExpression): boolean {
  const k = e.operatorToken.kind;
  return k === ts.SyntaxKind.BarBarToken || k === ts.SyntaxKind.QuestionQuestionToken || k === ts.SyntaxKind.AmpersandAmpersandToken;
}

type Returning = ts.FunctionDeclaration | ts.FunctionExpression | ts.ArrowFunction | ts.MethodDeclaration;

/** A function is one that returns what its type, or a return of its body, says. */
function functionKind(f: Returning, outer: Scope): Kind | undefined {
  let k = typeKind(f.type, outer);
  if (k === undefined && f.body !== undefined) {
    const scope = new Scope(outer);
    declare(scope, f.parameters);
    if (!ts.isBlock(f.body)) k = kindOf(f.body, scope);
    else {
      // Its returns, those in an `if` or a `try` too; never a nested function's.
      const todo: [ts.Node, Scope][] = [[f.body, scope]];
      for (let at = todo.pop(); at !== undefined && k === undefined; at = todo.pop()) {
        const n = at[0];
        let inner = at[1];
        if (ts.isReturnStatement(n)) {
          if (n.expression !== undefined) k = kindOf(n.expression, inner);
          continue;
        }
        if (ts.isFunctionLike(n) || ts.isClassLike(n) || ts.isExpression(n)) continue;
        const own = scopeOf(n);
        if (own !== undefined) declare((inner = new Scope(inner)), own);
        const children: [ts.Node, Scope][] = [];
        ts.forEachChild(n, (c) => void children.push([c, inner]));
        todo.push(...children.reverse());
      }
    }
  }
  return k === undefined ? undefined : { returns: k };
}

/** What a value of a type this file declares is. Each is read once: a type may name itself, in every member. */
function namedKind(sf: ts.SourceFile, name: string, scope: Scope): Kind | undefined {
  const declared = declaredType(sf, name);
  if (declared === undefined) return undefined;
  let known = TYPES.get(declared);
  if (known === undefined) {
    TYPES.set(declared, (known = {}));
    if (ts.isTypeAliasDeclaration(declared)) known.kind = typeKind(declared.type, scope);
    else {
      const bases = (declared.heritageClauses ?? []).flatMap((h) => h.types.map((b) => (ts.isIdentifier(b.expression) ? namedKind(sf, b.expression.text, scope) : undefined)));
      known.kind = objectKind([...bases.flatMap((k) => (typeof k === "object" && "props" in k ? [...k.props] : [])), ...memberKinds(declared.members, scope)]);
    }
  }
  return known.kind;
}

function memberKinds(ms: readonly ts.TypeElement[], scope: Scope): (readonly [string, Kind | undefined])[] {
  return ms.map((m) => [m.name !== undefined && ts.isIdentifier(m.name) ? m.name.text : "", ts.isPropertySignature(m) ? typeKind(m.type, scope) : undefined] as const);
}

/** Types whose value is, for this, their argument's. */
const TRANSPARENT = new Set(["Promise", "Awaited", "Readonly", "Partial", "Required", "PropsWithChildren", "Ref", "ComputedRef", "ShallowRef"]);

const TYPES = new WeakMap<ts.Node, { kind?: Kind | undefined }>();

function declaredType(sf: ts.SourceFile, name: string): ts.TypeAliasDeclaration | ts.InterfaceDeclaration | undefined {
  let of = DECLARED.get(sf);
  if (of === undefined) {
    DECLARED.set(sf, (of = new Map()));
    for (const st of sf.statements) if (ts.isTypeAliasDeclaration(st) || ts.isInterfaceDeclaration(st)) of.set(st.name.text, st);
  }
  return of.get(name);
}

const DECLARED = new WeakMap<ts.SourceFile, Map<string, ts.TypeAliasDeclaration | ts.InterfaceDeclaration>>();

/** What a value of a type is: TranslateFn, `ReturnType<typeof useT>`, or an object type of this file that has one. */
function typeKind(t: ts.TypeNode | undefined, scope: Scope): Kind | undefined {
  if (t === undefined) return undefined;
  const next = (x: ts.TypeNode | undefined) => typeKind(x, scope);
  if (ts.isParenthesizedTypeNode(t)) return next(t.type);
  if (ts.isTypeLiteralNode(t)) return objectKind(memberKinds(t.members, scope));
  if (ts.isUnionTypeNode(t) || ts.isIntersectionTypeNode(t)) {
    const kinds = t.types.map(next).filter((k) => k !== undefined);
    const objects = kinds.flatMap((k) => (typeof k === "object" && "props" in k ? [...k.props] : []));
    return objects.length > 0 ? objectKind(objects) : kinds[0];
  }
  if (!ts.isTypeReferenceNode(t)) return undefined;
  const n = t.typeName;
  if (!ts.isIdentifier(n)) {
    if (ts.isIdentifier(n.left) && member(scope.kind(n.left.text), n.right.text) === "type") return "translate";
    return TRANSPARENT.has(n.right.text) ? next(t.typeArguments?.[0]) : undefined;
  }
  if (scope.kind(n.text) === "type") return "translate";
  const arg = t.typeArguments?.[0];
  if (n.text === "ReturnType" && arg !== undefined && ts.isTypeQueryNode(arg) && ts.isIdentifier(arg.exprName)) return returned(scope.kind(arg.exprName.text));
  if (declaredType(t.getSourceFile(), n.text) !== undefined) return namedKind(t.getSourceFile(), n.text, scope);
  return TRANSPARENT.has(n.text) ? next(arg) : undefined;
}

/** The props type a component's first parameter takes from around it: `const A: FC<P> = …`, `memo<P>(…)`. */
function propsType(f: ts.Node): ts.TypeNode | undefined {
  const p = f.parent as ts.Node | undefined;
  if (p !== undefined && ts.isVariableDeclaration(p) && p.type !== undefined && ts.isTypeReferenceNode(p.type)) {
    const n = p.type.typeName;
    if (/^(?:FC|FunctionComponent)$/.test(ts.isIdentifier(n) ? n.text : n.right.text)) return p.type.typeArguments?.[0];
  }
  if (p !== undefined && ts.isCallExpression(p)) {
    const n = lastName(p.expression);
    if (n === "memo") return p.typeArguments?.[0];
    if (n === "forwardRef") return p.typeArguments?.[1];
  }
  return undefined;
}

function bindPattern(scope: Scope, name: ts.BindingName, value: () => Kind | undefined): void {
  if (ts.isIdentifier(name)) {
    scope.set(name.text, bindingOf(scope, value));
    return;
  }
  for (const el of name.elements) {
    if (!ts.isBindingElement(el)) continue;
    const prop = el.propertyName ?? el.name;
    const key = ts.isObjectBindingPattern(name) && el.dotDotDotToken === undefined && ts.isIdentifier(prop) ? prop.text : undefined;
    bindPattern(scope, el.name, () => (key === undefined ? undefined : member(value(), key)));
  }
}

/** Give `scope` the names the statements and declarations directly in it declare. */
function declare(scope: Scope, nodes: Iterable<ts.Node>): void {
  const variable = (d: ts.VariableDeclaration, isConst: boolean) => {
    const kind = () => typeKind(d.type, scope) ?? (d.initializer === undefined ? undefined : kindOf(d.initializer, scope));
    if (ts.isIdentifier(d.name)) scope.set(d.name.text, bindingOf(scope, kind, isConst ? d.initializer : undefined));
    else bindPattern(scope, d.name, once(kind));
  };
  const list = (l: ts.VariableDeclarationList) => {
    for (const d of l.declarations) variable(d, (l.flags & ts.NodeFlags.Const) !== 0);
  };
  for (const n of nodes) {
    if (ts.isVariableStatement(n)) list(n.declarationList);
    else if (ts.isEnumDeclaration(n)) scope.set(n.name.text, bindingOf(scope, () => undefined, n));
    else if (ts.isFunctionExpression(n) && n.name !== undefined) scope.set(n.name.text, plain(undefined));
    else if (ts.isVariableDeclarationList(n)) list(n);
    else if (ts.isVariableDeclaration(n)) variable(n, false);
    else if (ts.isParameter(n)) {
      const type = n.type ?? (ts.isFunctionLike(n.parent) && n.parent.parameters[0] === n ? propsType(n.parent) : undefined);
      // A default is read where the function is, not among its parameters.
      bindPattern(scope, n.name, once(() => typeKind(type, scope)));
    } else if (ts.isFunctionDeclaration(n)) {
      const b = bindingOf(scope, () => functionKind(n, scope));
      if (n.name !== undefined) scope.set(n.name.text, b);
      if (n.modifiers?.some((m) => m.kind === ts.SyntaxKind.DefaultKeyword)) scope.set("default", b);
    } else if (ts.isClassDeclaration(n) && n.name !== undefined) scope.set(n.name.text, plain(undefined));
    else if (ts.isLabeledStatement(n) && n.label.text === "$" && ts.isExpressionStatement(n.statement)) {
      // Svelte 4: `$: t = translator(lang)`.
      const a = n.statement.expression;
      if (ts.isBinaryExpression(a) && a.operatorToken.kind === ts.SyntaxKind.EqualsToken && ts.isIdentifier(a.left)) {
        scope.set(a.left.text, bindingOf(scope, () => kindOf(a.right, scope)));
      }
    }
  }
}

/** The declarations directly in a node that opens a scope; undefined for one that opens none. */
function scopeOf(n: ts.Node): Iterable<ts.Node> | undefined {
  // A named function expression is itself, inside.
  if (ts.isFunctionExpression(n)) return [n, ...n.parameters];
  if (ts.isFunctionLike(n)) return n.parameters;
  if (ts.isBlock(n) || ts.isModuleBlock(n)) return n.statements;
  if (ts.isCaseBlock(n)) return n.clauses.flatMap((c) => [...c.statements]);
  if ((ts.isForStatement(n) || ts.isForInStatement(n) || ts.isForOfStatement(n)) && n.initializer !== undefined) return [n.initializer];
  if (ts.isCatchClause(n) && n.variableDeclaration !== undefined) return [n.variableDeclaration];
  return undefined;
}

/** The constant strings an expression can be, and whether those are all it can be. */
interface Texts {
  readonly values: readonly string[];
  readonly whole: boolean;
}

const NONE: Texts = { values: [], whole: false };

/** What each expression was found to be; NONE while it is read, so a cycle ends. */
const TEXTS = new WeakMap<ts.Node, Texts>();

function textsOf(e: ts.Expression, scope: Scope): Texts {
  e = unwrap(e);
  let t = TEXTS.get(e);
  if (t === undefined) {
    TEXTS.set(e, NONE);
    TEXTS.set(e, (t = readTexts(e, scope)));
  }
  return t;
}

function readTexts(e: ts.Expression, scope: Scope): Texts {
  const all = (of: readonly Texts[]): Texts => ({ values: [...new Set(of.flatMap((t) => t.values))], whole: of.length > 0 && of.every((t) => t.whole) });
  if (ts.isConditionalExpression(e)) return all([textsOf(e.whenTrue, scope), textsOf(e.whenFalse, scope)]);
  if (ts.isBinaryExpression(e) && isChoice(e)) return all([textsOf(e.left, scope), textsOf(e.right, scope)]);
  if (ts.isIdentifier(e) || ts.isPropertyAccessExpression(e) || ts.isElementAccessExpression(e)) {
    const { of, whole } = constantsOf(e, scope, new Set());
    const t = all(of.map((c) => (ts.isEnumDeclaration(c.expr) ? NONE : textsOf(c.expr, c.scope))));
    return { values: t.values, whole: whole && t.whole };
  }
  const s = evalString(e, (name) => {
    const t = textsOf(ts.factory.createIdentifier(name), scope);
    return t.whole && t.values.length === 1 ? t.values[0] : undefined;
  });
  return s === undefined ? NONE : { values: [s], whole: true };
}

/** The expressions a name, or an entry of a constant table, stands for, and whether those are all. */
function constantsOf(e: ts.Expression, scope: Scope, active: ReadonlySet<ts.Node>): { readonly of: readonly Constant[]; readonly whole: boolean } {
  e = unwrap(e);
  const none = { of: [], whole: false };
  if (active.has(e) || active.size > MAX_CHAIN) return none;
  const inside = new Set([...active, e]);
  const at = (c: Constant | undefined) => (c === undefined ? none : ts.isEnumDeclaration(c.expr) ? { of: [c], whole: true } : constantsOf(c.expr, c.scope, inside));
  if (ts.isIdentifier(e)) return at(scope.find(e.text)?.init());
  if (!ts.isPropertyAccessExpression(e) && !ts.isElementAccessExpression(e)) return { of: [{ expr: e, scope }], whole: true };

  let key: string | undefined;
  if (ts.isPropertyAccessExpression(e)) {
    key = e.name.text;
    const k = long(e) ? undefined : kindOf(e.expression, scope);
    if (typeof k === "object" && "module" in k) return at(k.module(key)?.init());
  } else {
    const t = textsOf(e.argumentExpression, scope);
    if (t.whole && t.values.length === 1) key = t.values[0];
  }
  const base = constantsOf(e.expression, scope, inside);
  const of: Constant[] = [];
  let whole = base.whole;
  for (const { expr, scope: s } of base.of) {
    const entries: (readonly [string | undefined, ts.Expression | undefined])[] = ts.isEnumDeclaration(expr)
      ? expr.members.map((m) => [nameOf(m.name), m.initializer] as const)
      : ts.isObjectLiteralExpression(expr)
        ? expr.properties.map((p) => (ts.isPropertyAssignment(p) ? ([nameOf(p.name), p.initializer] as const) : ts.isShorthandPropertyAssignment(p) ? ([p.name.text, p.name] as const) : ([undefined, undefined] as const)))
        : ts.isArrayLiteralExpression(expr)
          ? expr.elements.map((x) => [undefined, x] as const)
          : [];
    const named = key === undefined ? [] : entries.filter(([name]) => name === key);
    // `TABLE[state]` may be any entry; `TABLE.open` only its own.
    const picked = named.length > 0 ? named : ts.isPropertyAccessExpression(e) ? [] : entries;
    if (picked.length === 0) whole = false;
    for (const [, x] of picked) {
      const c = x === undefined ? none : constantsOf(x, s, inside);
      of.push(...c.of);
      whole = whole && c.whole;
    }
  }
  return { of, whole };
}

function nameOf(n: ts.PropertyName): string | undefined {
  return ts.isIdentifier(n) || ts.isStringLiteral(n) || ts.isNumericLiteral(n) ? n.text : undefined;
}

/** The names a component's options and props give its template beside its script's own. */
function templateNames(n: ts.Node, scope: Scope): (readonly [string, Kind])[] {
  const props = (k: Kind | undefined) => (typeof k === "object" && "props" in k ? [...k.props] : []);
  if (ts.isCallExpression(n)) return ts.isIdentifier(n.expression) && n.expression.text === "defineProps" ? props(kindOf(n, scope)) : [];
  if (!(ts.isMethodDeclaration(n) || ts.isPropertyAssignment(n)) || !ts.isIdentifier(n.name) || !ts.isObjectLiteralExpression(n.parent)) return [];
  const value = (p: ts.ObjectLiteralElementLike) => (ts.isMethodDeclaration(p) ? functionKind(p, scope) : ts.isPropertyAssignment(p) ? kindOf(p.initializer, scope) : undefined);
  if (n.name.text === "setup" || n.name.text === "data") return props(returned(value(n)));
  if (n.name.text !== "computed" || !ts.isPropertyAssignment(n) || !ts.isObjectLiteralExpression(n.initializer)) return [];
  return n.initializer.properties.flatMap((p) => {
    const k = returned(value(p));
    return k !== undefined && p.name !== undefined && ts.isIdentifier(p.name) ? [[p.name.text, k] as const] : [];
  });
}

/** Where the call whose arguments start at `at` closes; a bounded guess when it does not. */
function callEnd(s: string, at: number): number {
  const limit = Math.min(s.length, at + 20_000);
  let quote = "";
  for (let i = at, depth = 1; i < limit; i++) {
    const c = s[i]!;
    if (quote !== "") {
      if (c === "\\") i++;
      else if (c === quote) quote = "";
    } else if (c === '"' || c === "'" || c === "`") quote = c;
    else if (c === "(") depth++;
    else if (c === ")" && --depth === 0) return i + 1;
  }
  return limit;
}

/** A harvest, and the files that may translate and do not parse. */
export interface WebResult extends Result {
  readonly broken: readonly string[];
}

/** Read the sentences of the web sources at `paths` (root-relative). */
export function harvestWeb(root: string, clients: readonly string[], apps: readonly string[], paths: readonly string[]): WebResult {
  const project = new Project(root, clients, apps);
  const locs = new Map<string, Set<string>>();
  const warnings: string[] = [];
  const broken: string[] = [];

  const call = (n: ts.CallExpression, kind: Kind, path: string, scope: Scope, lineAt: (n: ts.Node) => number) => {
    if (kind !== "t" && kind !== "translate" && kind !== "msg") return;
    const at = kind === "t" ? 1 : 0;
    const arg = n.arguments[at];
    if (arg === undefined || n.arguments.slice(0, at + 1).some((a) => ts.isSpreadElement(a))) return;
    const { values, whole } = textsOf(arg, scope);
    if (!whole && kind === "msg") {
      warnings.push(`${path}:${lineAt(arg)}: the sentence passed to msg is not a constant, so no translation catalog can carry it — pass a string literal or a const`);
    }
    const params = n.arguments[at + 1];
    const text = (name: string) => {
      const t = textsOf(ts.factory.createIdentifier(name), scope);
      return t.whole && t.values.length === 1 ? t.values[0] : undefined;
    };
    const passed = kind === "msg" ? undefined : params === undefined ? [] : ts.isSpreadElement(params) ? undefined : paramNames(params, text);
    for (const msgid of values) {
      if (isBlank(msgid)) continue;
      let set = locs.get(msgid);
      if (set === undefined) locs.set(msgid, (set = new Set()));
      set.add(`${path}:${lineAt(arg)}`);
      // One set of values for several sentences need not fit each of them.
      if (passed !== undefined && values.length === 1) for (const w of checkParams(msgid, passed)) warnings.push(`${path}:${lineAt(n)}: ${w}`);
    }
  };

  for (const path of paths) {
    const f = project.file(path);
    if (f.broken) broken.push(path);
    const top = project.scope(path);
    // What a component's template can name: its scripts' top-level names, and
    // those an options object's setup() binds.
    const bound = new Scope(top);
    const names = new Set<string>();

    for (const u of f.units) {
      const lineAt = (n: ts.Node) => u.line + u.sf.getLineAndCharacterOfPosition(n.getStart(u.sf)).line + 1;
      // A stack of its own: generated data nests deeper than the call stack.
      const todo: [ts.Node, Scope][] = [];
      ts.forEachChild(u.sf, (c) => void todo.push([c, top]));
      for (let at = todo.pop(); at !== undefined; at = todo.pop()) {
        const n = at[0];
        let scope = at[1];
        const own = scopeOf(n);
        if (own !== undefined) declare((scope = new Scope(scope)), own);
        if (f.template !== undefined) {
          const bind = (name: string, b: Binding | undefined) => {
            if (b?.kind() === undefined) return;
            names.add(name);
            if (scope !== top || top.find(name) !== b) bound.set(name, b);
          };
          if (ts.isIdentifier(n)) bind(n.text, scope.find(n.text));
          for (const [name, k] of templateNames(n, scope)) if (bound.find(name)?.kind() === undefined) bind(name, plain(k));
        }
        if (ts.isCallExpression(n)) {
          const k = kindOf(n.expression, scope);
          if (k !== undefined) call(n, k, path, scope, lineAt);
        }
        const inner = scope;
        ts.forEachChild(n, (c) => void todo.push([c, inner]));
      }
    }

    if (f.template === undefined || names.size === 0) continue;
    const template = f.template;
    const any = [...names].flatMap((n) => (path.endsWith(".svelte") ? [n, `$${n}`] : [n])).map((n) => n.replace(/\$/g, "\\$")).join("|");
    let [line, upTo] = [0, 0];
    for (const m of template.matchAll(new RegExp(`(?<![\\w$.])(?:${any})(?:\\s*\\.\\s*\\w+)*\\s*\\(`, "g"))) {
      line += lineOf(template.slice(upTo, m.index), Infinity);
      upTo = m.index;
      const text = template.slice(m.index, callEnd(template, m.index + m[0].length));
      const sf = ts.createSourceFile("template.ts", text, ts.ScriptTarget.Latest, true, ts.ScriptKind.TS);
      let e: ts.Node | undefined = sf.statements[0];
      let found: ts.CallExpression | undefined;
      const open = m[0].length - 1;
      for (; e !== undefined; e = ts.forEachChild(e, (c) => c)) {
        if (ts.isCallExpression(e) && e.expression.end <= open) found = e;
      }
      const kind = found === undefined ? undefined : kindOf(found.expression, bound);
      if (found !== undefined && kind !== undefined) {
        const start = line;
        call(found, kind, path, bound, (n) => start + lineOf(text, n.getStart(sf)) + 1);
      }
    }
  }

  const messages: Message[] = [...locs].map(([msgid, at]) => ({ msgid, locations: [...at].sort(compareUtf8) }));
  messages.sort((a, b) => compareUtf8(a.msgid, b.msgid));
  warnings.sort(compareUtf8);
  return { messages, warnings: [...new Set(warnings)], broken };
}

/**
 * The web sources under `paths`, root-relative. The generated clients, hidden
 * directories, installed packages, build output and tests are not entered.
 */
export function collectWeb(root: string, clients: readonly string[], paths: readonly string[]): string[] {
  const skip = new Set(clients);
  const out = new Set<string>();
  const walk = (dir: string) => {
    if (skip.has(dir)) return;
    for (const e of readdirSync(resolve(root, dir), { withFileTypes: true })) {
      const p = posix.join(dir, e.name);
      if (e.isDirectory()) {
        if (!SKIP_DIRS.has(e.name) && !e.name.startsWith(".")) walk(p);
      } else if (e.isFile() && isWebSource(p)) out.add(p);
    }
  };
  for (const p of paths) walk(posix.normalize(p));
  return [...out].sort(compareUtf8);
}

/** `w17-business extract-web --root DIR --clients A,B [APP…]`: catalog on stdout, warnings on stderr. */
export function runExtractWeb(root: string, clients: readonly string[], apps: readonly string[], out: (s: string) => void, err: (s: string) => void): number {
  const absRoot = resolve(root);
  const norm = (p: string) => posix.normalize(p).replace(/\/$/, "");
  const cs = clients.map((c) => clientOf(c).dir);
  const as = (apps.length ? apps : ["."]).map(norm);
  const res = harvestWeb(absRoot, clients, as, collectWeb(absRoot, cs, as));
  // A sentence missing from the catalog reads as one the app dropped, so a
  // file that cannot be read is no catalog at all.
  if (res.broken.length > 0) throw new Error(`cannot read the sentences of ${res.broken.join(", ")}: not valid source`);
  for (const w of res.warnings) err(w + "\n");
  out(marshalCatalog(res.messages));
  return 0;
}
