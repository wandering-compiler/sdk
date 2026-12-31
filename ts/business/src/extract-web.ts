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
 *   `t("…", params)`, and a parameter, variable or component prop typed
 *   `TranslateFn`;
 * - what a hook of the app's own returns, when it returns one of those;
 * - `msg("…")`, which marks a sentence kept away from the call that
 *   translates it (a menu, a table of labels).
 *
 * A name counts by where it comes from, never by how it is spelled: `t` of
 * another library, or a local `t` that hides the client's, is not read. The
 * client is found through relative imports, the app's tsconfig `paths`, the
 * usual aliases (`@/`, `~/`, `$lib/`), its package name, and re-exports of the
 * app's own modules.
 *
 * A sentence is read when it is a constant, by extract.ts's rule. One that is
 * not is warned about in `msg` only: translating a value the code was handed
 * (a label marked with `msg`, a sentence of the server) is what `t` is for.
 */

import { existsSync, readFileSync, readdirSync, statSync } from "node:fs";
import { dirname, posix, relative, resolve, sep } from "node:path";
import ts from "typescript";
import {
  type Message,
  type Result,
  checkParams,
  compareUtf8,
  constResolver,
  evalString,
  isBlank,
  marshalCatalog,
  paramNames,
  topLevelConsts,
} from "./extract.js";

/** What a name of the client is to the harvest. */
type Kind =
  /** `t(lang, msgid, params)` */
  | "t"
  /** `(msgid, params)`: what useT() and translator() return */
  | "translate"
  /** `useT()`, `translator(lang)`: a call returns a "translate" */
  | "make"
  /** `msg(msgid)` */
  | "msg"
  /** the type `TranslateFn` */
  | "type"
  /** `import * as api` */
  | "namespace";

const CLIENT_NAMES: Readonly<Record<string, Kind>> = {
  t: "t",
  useT: "make",
  translator: "make",
  msg: "msg",
  TranslateFn: "type",
};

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
  /** A script of it does not parse, so its sentences are not read. */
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
    return { path, units: unit(contents, 0, /\.(?:ts|mts|cts)$/.test(path) ? ts.ScriptKind.TS : ts.ScriptKind.TSX), broken };
  }
  const units: Unit[] = [];
  const template = contents
    .replace(/<!--[\s\S]*?-->/g, blank)
    .replace(/(<script\b(?:"[^"]*"|'[^']*'|[^>"'])*>)([\s\S]*?)(<\/script\s*>)/gi, (all, open: string, body: string, _close: string, at: number) => {
      const kind = /\blang\s*=\s*["']?(?:tsx|jsx)/i.test(open) ? ts.ScriptKind.TSX : ts.ScriptKind.TS;
      units.push(...unit(body, lineOf(contents, at + open.length), kind));
      return blank(all);
    })
    .replace(/<style\b[\s\S]*?<\/style\s*>/gi, blank);
  return { path, units, template, broken };
}

/** Where an import leads: into a generated client, to a module of the app, or elsewhere. */
type Target = { readonly client: true } | { readonly file: string } | undefined;

class Project {
  private readonly files = new Map<string, WebFile>();
  private readonly targets = new Map<string, Target>();
  private readonly configs = new Map<string, ts.CompilerOptions>();
  private readonly packages = new Set<string>();
  private readonly moduleImports = new Map<string, Map<string, { readonly file: string; readonly name: string }>>();

  private readonly root: string;
  private readonly clients: readonly string[];
  private readonly apps: readonly string[];

  constructor(root: string, clients: readonly string[], apps: readonly string[]) {
    this.root = root;
    this.clients = clients;
    this.apps = apps;
    for (const c of clients) {
      const p = resolve(root, c, "package.json");
      if (!existsSync(p)) continue;
      const name = (JSON.parse(readFileSync(p, "utf8")) as { name?: unknown }).name;
      if (typeof name === "string" && name !== "") this.packages.add(name);
    }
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
      o = ts.parseJsonConfigFileContent(read.config ?? {}, host, dirname(name), undefined, name).options;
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
    } else if ([...this.packages].some((p) => spec === p || spec.startsWith(`${p}/`))) {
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

  /** What `name` exported by `target` is, through the app's own re-exports. */
  exported(target: Target, name: string, seen: ReadonlySet<string> = new Set()): Kind | undefined {
    if (target === undefined) return undefined;
    if ("client" in target) return CLIENT_NAMES[name];
    const key = `${target.file}\0${name}`;
    if (seen.has(key)) return undefined;
    const next = new Set([...seen, key]);
    for (const { sf } of this.file(target.file).units) {
      for (const st of sf.statements) {
        if (ts.isVariableStatement(st) && st.modifiers?.some((m) => m.kind === ts.SyntaxKind.ExportKeyword)) {
          for (const d of st.declarationList.declarations) {
            if (ts.isIdentifier(d.name) && d.name.text === name) return declaredKind(d, (n) => this.local(target.file, sf, n, next));
          }
        }
        if (ts.isFunctionDeclaration(st) && st.name?.text === name && st.modifiers?.some((m) => m.kind === ts.SyntaxKind.ExportKeyword)) {
          return functionKind(st, (n) => this.local(target.file, sf, n, next));
        }
        if (!ts.isExportDeclaration(st)) continue;
        const spec = st.moduleSpecifier !== undefined && ts.isStringLiteral(st.moduleSpecifier) ? st.moduleSpecifier.text : undefined;
        if (st.exportClause === undefined) {
          const k = spec === undefined ? undefined : this.exported(this.resolve(target.file, spec), name, next);
          if (k !== undefined) return k;
        } else if (ts.isNamedExports(st.exportClause)) {
          for (const el of st.exportClause.elements) {
            if (el.name.text !== name) continue;
            const of = (el.propertyName ?? el.name).text;
            return spec === undefined ? this.local(target.file, sf, of, next) : this.exported(this.resolve(target.file, spec), of, next);
          }
        }
      }
    }
    return undefined;
  }

  /** What a module's top-level `name` is, by its imports. */
  private local(path: string, sf: ts.SourceFile, name: string, seen: ReadonlySet<string>): Kind | undefined {
    return this.imports(path, sf, seen).get(name);
  }

  /** The names a file imports from other modules of the app. */
  importedFrom(path: string): Map<string, { readonly file: string; readonly name: string }> {
    let out = this.moduleImports.get(path);
    if (out !== undefined) return out;
    this.moduleImports.set(path, (out = new Map()));
    for (const { sf } of this.file(path).units) {
      for (const st of sf.statements) {
        if (!ts.isImportDeclaration(st) || !ts.isStringLiteral(st.moduleSpecifier)) continue;
        const b = st.importClause?.namedBindings;
        if (b === undefined || !ts.isNamedImports(b)) continue;
        const target = this.resolve(path, st.moduleSpecifier.text);
        if (target === undefined || !("file" in target)) continue;
        for (const el of b.elements) out.set(el.name.text, { file: target.file, name: (el.propertyName ?? el.name).text });
      }
    }
    return out;
  }

  /** The names a script imports from the client. */
  imports(path: string, sf: ts.SourceFile, seen?: ReadonlySet<string>): Map<string, Kind> {
    const out = new Map<string, Kind>();
    for (const st of sf.statements) {
      if (!ts.isImportDeclaration(st) || !ts.isStringLiteral(st.moduleSpecifier)) continue;
      const b = st.importClause?.namedBindings;
      if (b === undefined) continue;
      const target = this.resolve(path, st.moduleSpecifier.text);
      if (target === undefined) continue;
      if (ts.isNamespaceImport(b)) {
        if ("client" in target) out.set(b.name.text, "namespace");
        continue;
      }
      for (const el of b.elements) {
        const k = this.exported(target, (el.propertyName ?? el.name).text, seen);
        if (k !== undefined) out.set(el.name.text, k);
      }
    }
    return out;
  }
}

type Lookup = (name: string) => Kind | undefined;

function unwrap(e: ts.Expression): ts.Expression {
  while (ts.isParenthesizedExpression(e) || ts.isAsExpression(e) || ts.isSatisfiesExpression(e) || ts.isNonNullExpression(e)) e = e.expression;
  return e;
}

/** What an expression is: a name in scope, `api.t`, or a call that makes a translator. */
function kindOf(e: ts.Expression, look: Lookup): Kind | undefined {
  e = unwrap(e);
  if (ts.isIdentifier(e)) return look(e.text);
  if (ts.isArrowFunction(e) || ts.isFunctionExpression(e)) return functionKind(e, look);
  if (ts.isPropertyAccessExpression(e) && ts.isIdentifier(e.expression) && look(e.expression.text) === "namespace") return CLIENT_NAMES[e.name.text];
  if (ts.isCallExpression(e)) {
    if (kindOf(e.expression, look) === "make") return "translate";
    // Svelte's rune: `const t = $derived(translator(lang))`.
    if (ts.isIdentifier(e.expression) && e.expression.text === "$derived" && e.arguments.length === 1) return kindOf(e.arguments[0]!, look);
  }
  return undefined;
}

/** A hook of the app's own that returns a translator is a "make", as useT is. */
function functionKind(f: ts.FunctionDeclaration | ts.FunctionExpression | ts.ArrowFunction, look: Lookup): Kind | undefined {
  if (typeKind(f.type, look) === "translate") return "make";
  if (f.body === undefined) return undefined;
  const scope = new Scope(look);
  declare(scope, f.parameters);
  if (!ts.isBlock(f.body)) return kindOf(f.body, scope.look) === "translate" ? "make" : undefined;
  declare(scope, f.body.statements);
  const returns = f.body.statements.some((s) => ts.isReturnStatement(s) && s.expression !== undefined && kindOf(s.expression, scope.look) === "translate");
  return returns ? "make" : undefined;
}

function typeKind(t: ts.TypeNode | undefined, look: Lookup): Kind | undefined {
  if (t === undefined || !ts.isTypeReferenceNode(t)) return undefined;
  const n = t.typeName;
  if (ts.isIdentifier(n)) return look(n.text) === "type" ? "translate" : undefined;
  return ts.isIdentifier(n.left) && look(n.left.text) === "namespace" && CLIENT_NAMES[n.right.text] === "type" ? "translate" : undefined;
}

function declaredKind(d: ts.VariableDeclaration | ts.ParameterDeclaration, look: Lookup): Kind | undefined {
  return typeKind(d.type, look) ?? (d.initializer === undefined ? undefined : kindOf(d.initializer, look));
}

/** A scope: what its own names are; a name that is nothing of the client's hides an outer one. */
class Scope {
  private readonly names = new Map<string, Kind | undefined>();
  private readonly outer: Lookup | undefined;
  constructor(outer?: Lookup) {
    this.outer = outer;
  }
  set(name: string, kind: Kind | undefined): void {
    this.names.set(name, kind);
  }
  readonly look: Lookup = (name) => (this.names.has(name) ? this.names.get(name) : this.outer?.(name));
}

/** The members a type written in this file names: `{ t: TranslateFn }`, or an interface or alias of it. */
function membersOf(t: ts.TypeNode | undefined): readonly ts.TypeElement[] {
  if (t === undefined) return [];
  if (ts.isTypeLiteralNode(t)) return t.members;
  if (ts.isIntersectionTypeNode(t)) return t.types.flatMap((x) => [...membersOf(x)]);
  if (!ts.isTypeReferenceNode(t) || !ts.isIdentifier(t.typeName)) return [];
  const name = t.typeName.text;
  for (const st of t.getSourceFile().statements) {
    if (ts.isInterfaceDeclaration(st) && st.name.text === name) return st.members;
    if (ts.isTypeAliasDeclaration(st) && st.name.text === name && ts.isTypeLiteralNode(st.type)) return st.type.members;
  }
  return [];
}

function bindPattern(scope: Scope, name: ts.BindingName, type?: ts.TypeNode): void {
  if (ts.isIdentifier(name)) {
    scope.set(name.text, undefined);
    return;
  }
  const members = ts.isObjectBindingPattern(name) ? membersOf(type) : [];
  for (const el of name.elements) {
    if (!ts.isBindingElement(el)) continue;
    if (!ts.isIdentifier(el.name)) {
      bindPattern(scope, el.name);
      continue;
    }
    const prop = el.propertyName !== undefined && ts.isIdentifier(el.propertyName) ? el.propertyName.text : el.name.text;
    const m = members.find((x) => x.name !== undefined && ts.isIdentifier(x.name) && x.name.text === prop);
    scope.set(el.name.text, m !== undefined && ts.isPropertySignature(m) ? typeKind(m.type, scope.look) : undefined);
  }
}

/** Give `scope` the names the statements and declarations directly in it declare. */
function declare(scope: Scope, nodes: Iterable<ts.Node>): void {
  const functions: ts.FunctionDeclaration[] = [];
  const vars: (ts.VariableDeclaration | ts.ParameterDeclaration)[] = [];
  for (const n of nodes) {
    if (ts.isVariableStatement(n)) vars.push(...n.declarationList.declarations);
    else if (ts.isVariableDeclarationList(n)) vars.push(...n.declarations);
    else if (ts.isParameter(n) || ts.isVariableDeclaration(n)) vars.push(n);
    else if (ts.isFunctionDeclaration(n) && n.name !== undefined) functions.push(n);
    else if (ts.isClassDeclaration(n) && n.name !== undefined) scope.set(n.name.text, undefined);
  }
  for (const f of functions) scope.set(f.name!.text, undefined);
  for (const f of functions) scope.set(f.name!.text, functionKind(f, scope.look));
  // In source order: `const make = useT; const t = make();`. An initializer
  // reads the scope before its own name hides an outer one.
  for (const d of vars) {
    if (ts.isIdentifier(d.name)) scope.set(d.name.text, declaredKind(d, scope.look));
    else bindPattern(scope, d.name, d.type);
  }
}

/** The declarations directly in a node that opens a scope; undefined for one that opens none. */
function scopeOf(n: ts.Node): Iterable<ts.Node> | undefined {
  if (ts.isFunctionLike(n)) return n.parameters;
  if (ts.isBlock(n) || ts.isModuleBlock(n)) return n.statements;
  if (ts.isCaseBlock(n)) return n.clauses.flatMap((c) => [...c.statements]);
  if ((ts.isForStatement(n) || ts.isForInStatement(n) || ts.isForOfStatement(n)) && n.initializer !== undefined) return [n.initializer];
  if (ts.isCatchClause(n) && n.variableDeclaration !== undefined) return [n.variableDeclaration];
  return undefined;
}

/** Read the sentences of the web sources at `paths` (root-relative). */
export function harvestWeb(root: string, clients: readonly string[], apps: readonly string[], paths: readonly string[]): Result {
  const project = new Project(root, clients, apps);
  const locs = new Map<string, Set<string>>();
  const warnings: string[] = [];

  const constsOf = new Map<string, Map<string, ts.Expression>>();
  for (const p of paths) {
    const dir = posix.dirname(p);
    let m = constsOf.get(dir);
    if (m === undefined) constsOf.set(dir, (m = new Map()));
    for (const u of project.file(p).units) topLevelConsts(u.sf, m);
  }
  const resolvers = new Map([...constsOf].map(([dir, decls]) => [dir, constResolver(decls)]));
  // A name is what the file imports it as, else a constant of its directory.
  const constsAt = (path: string) => {
    const imported = project.importedFrom(path);
    return (name: string): string | undefined => {
      const from = imported.get(name);
      return from === undefined ? resolvers.get(posix.dirname(path))?.(name) : resolvers.get(posix.dirname(from.file))?.(from.name);
    };
  };

  const call = (n: ts.CallExpression, kind: Kind, path: string, lineAt: (n: ts.Node) => number) => {
    if (kind !== "t" && kind !== "translate" && kind !== "msg") return;
    const at = kind === "t" ? 1 : 0;
    const arg = n.arguments[at];
    if (arg === undefined || n.arguments.slice(0, at + 1).some((a) => ts.isSpreadElement(a))) return;
    const consts = constsAt(path);
    const msgid = evalString(unwrap(arg), consts);
    if (msgid === undefined) {
      if (kind === "msg") {
        warnings.push(`${path}:${lineAt(arg)}: the sentence passed to msg is not a constant, so no translation catalog can carry it — pass a string literal or a const`);
      }
      return;
    }
    if (isBlank(msgid)) return;
    let set = locs.get(msgid);
    if (set === undefined) locs.set(msgid, (set = new Set()));
    set.add(`${path}:${lineAt(arg)}`);
    if (kind === "msg") return;
    const params = n.arguments[at + 1];
    const passed = params === undefined ? [] : ts.isSpreadElement(params) ? undefined : paramNames(params, consts);
    if (passed !== undefined) for (const w of checkParams(msgid, passed)) warnings.push(`${path}:${lineAt(n)}: ${w}`);
  };

  for (const path of paths) {
    const f = project.file(path);
    if (f.broken) warnings.push(`${path}:1: the file does not parse, so its sentences were not read`);
    // A component's scripts share one scope, and its template reads the names
    // any of them (or an options object's setup()) binds.
    const top = new Scope();
    for (const u of f.units) for (const [name, kind] of project.imports(path, u.sf)) top.set(name, kind);
    const bound = new Map<string, Kind>();
    for (const u of f.units) for (const [name, kind] of project.imports(path, u.sf)) bound.set(name, kind);

    for (const u of f.units) {
      const lineAt = (n: ts.Node) => u.line + u.sf.getLineAndCharacterOfPosition(n.getStart(u.sf)).line + 1;
      declare(top, u.sf.statements);
      const visit = (n: ts.Node, scope: Scope): void => {
        const own = scopeOf(n);
        if (own !== undefined) declare((scope = new Scope(scope.look)), own);
        if (ts.isVariableDeclaration(n) && ts.isIdentifier(n.name)) {
          const k = scope.look(n.name.text);
          if (k !== undefined) bound.set(n.name.text, k);
        }
        if (ts.isCallExpression(n)) {
          const k = kindOf(n.expression, scope.look);
          if (k !== undefined) call(n, k, path, lineAt);
        }
        ts.forEachChild(n, (c) => visit(c, scope));
      };
      ts.forEachChild(u.sf, (c) => visit(c, top));
    }

    if (f.template === undefined || bound.size === 0) continue;
    const template = f.template;
    const names = [...bound.keys()].map((n) => n.replace(/\$/g, "\\$")).join("|");
    for (const m of template.matchAll(new RegExp(`(?<![\\w$.])(?:${names})(?:\\s*\\.\\s*\\w+)?\\s*\\(`, "g"))) {
      // The call alone: the parser reads it from where it starts and stops
      // caring once it is closed.
      const sf = ts.createSourceFile("template.ts", template.slice(m.index), ts.ScriptTarget.Latest, true, ts.ScriptKind.TS);
      let e: ts.Node | undefined = sf.statements[0];
      let found: ts.CallExpression | undefined;
      const open = m[0].length - 1;
      for (; e !== undefined; e = ts.forEachChild(e, (c) => c)) {
        if (ts.isCallExpression(e) && e.expression.end <= open) found = e;
      }
      const kind = found === undefined ? undefined : kindOf(found.expression, (n) => bound.get(n));
      if (found !== undefined && kind !== undefined) {
        call(found, kind, path, (n) => lineOf(template, m.index + n.getStart(sf)) + 1);
      }
    }
  }

  const messages: Message[] = [...locs].map(([msgid, at]) => ({ msgid, locations: [...at].sort(compareUtf8) }));
  messages.sort((a, b) => compareUtf8(a.msgid, b.msgid));
  warnings.sort(compareUtf8);
  return { messages, warnings: [...new Set(warnings)] };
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
  const cs = clients.map(norm);
  const as = (apps.length ? apps : ["."]).map(norm);
  const res = harvestWeb(absRoot, cs, as, collectWeb(absRoot, cs, as));
  for (const w of res.warnings) err(w + "\n");
  out(marshalCatalog(res.messages));
  return 0;
}
