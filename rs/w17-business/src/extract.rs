//! Reads the user-facing sentences a Rust business tier raises, so the
//! project's translation catalogs can carry them. Behind the `extract`
//! feature, with the `w17-business-extract` binary: a tier's own build never
//! compiles the parser.
//!
//! The Rust twin of the Go SDK's `i18nextract`: it runs where the code is,
//! on the developer's machine, and what leaves it is the sentences, never
//! the code — a `w17-i18n-extract/1` catalog ([`marshal_catalog`]), the same
//! bytes every language's extractor writes for the same sentences.
//!
//! Harvested: the msgid argument of `user_error` (and the deprecated
//! `for_user`, `for_user_dev`, `for_user_with`; the third) and `t` /
//! `i18n::t_args` (the second), called by a name imported from `w17_business` (renames included)
//! or by a path through it (`w17_business::user_error`, `werr::user_error` after
//! `use w17_business::errors as werr`). A msgid is read when it is a
//! constant: a string literal, `concat!` of literals, or a name whose last
//! segment is a top-level `const X: &str` of a `.rs` file in the same
//! directory. Any other msgid of a `user_error` / `for_user*` call is a warning (no catalog
//! can carry it); `t`, a generic helper, never warns. What a `user_error`
//! (its `.param` / `.params` builder chain), `for_user_with`, `t` or `t_args`
//! call passes (a slice literal of `(name, value)` pairs) is held to the
//! `{placeholder}` names its msgid reads, and each mismatch is a warning at the
//! call's line, as Go's extractor does (a msgid written in MessageFormat 2 is
//! not checked here). Files that do not
//! parse, and anything under a `tests/` directory, are skipped.

use std::collections::{BTreeMap, BTreeSet, HashMap};

// proc-macro2 is here for its `span-locations` feature: the line of a
// sentence outside a procedural macro.
use proc_macro2 as _;

use syn::{
    Expr, Item, Lit, Token, UseTree,
    parse::Parser as _,
    punctuated::Punctuated,
    spanned::Spanned as _,
    visit::{self, Visit},
};

/// The shape of the catalog [`marshal_catalog`] writes.
pub const FORMAT: &str = "w17-i18n-extract/1";

/// The crate every harvested function comes from.
const SDK_CRATE: &str = "w17_business";

/// One source file: its root-relative slash path and body.
#[derive(Clone, Debug)]
pub struct File {
    pub path: String,
    pub contents: String,
}

/// One sentence and every place it is raised (`path:line`, sorted).
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Message {
    pub msgid: String,
    pub locations: Vec<String>,
}

/// The harvest: sentences sorted by msgid, and `path:line: …` warnings,
/// sorted.
#[derive(Clone, Debug, Default)]
#[non_exhaustive]
pub struct Harvest {
    pub messages: Vec<Message>,
    pub warnings: Vec<String>,
}

/// The msgid argument of a harvested function, and whether a non-constant
/// one is warned about.
fn msgid_arg(name: &str) -> Option<(usize, bool)> {
    match name {
        "user_error" | "for_user" | "for_user_dev" | "for_user_with" => Some((2, true)),
        "t" | "t_args" => Some((1, false)),
        _ => None,
    }
}

/// Whether a path names the SDK crate or a module of it that holds a
/// harvested function.
fn is_sdk_module(path: &[String]) -> bool {
    path.first().map(String::as_str) == Some(SDK_CRATE)
        && match path.len() {
            1 => true,
            2 => matches!(path[1].as_str(), "errors" | "i18n"),
            _ => false,
        }
}

/// Whether `rel` is a file the harvest reads.
pub fn wanted(rel: &str) -> bool {
    rel.ends_with(".rs")
        && !rel
            .split('/')
            .rev()
            .skip(1)
            .any(|d| d == "tests" || d == "target" || (d.starts_with('.') && d != "." && d != ".."))
}

/// Reads the sentences out of `files`.
pub fn harvest(files: &[File]) -> Harvest {
    let mut parsed = Vec::new();
    // Top-level string constants per directory, so a sentence named once
    // and raised in several places is still found.
    let mut consts: HashMap<String, HashMap<String, String>> = HashMap::new();
    for f in files {
        if !wanted(&f.path) {
            continue;
        }
        let Ok(ast) = syn::parse_file(&f.contents) else {
            continue; // a file that does not parse is rustc's to report
        };
        let dir = dir_of(&f.path);
        let dc = consts.entry(dir).or_default();
        for item in &ast.items {
            if let Item::Const(c) = item
                && is_str_ref(&c.ty)
                && let Some(v) = eval(&c.expr, &HashMap::new())
            {
                dc.insert(c.ident.to_string(), v);
            }
        }
        parsed.push((f.path.clone(), ast));
    }

    let empty = HashMap::new();
    let mut locs: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    let mut warnings = Vec::new();
    for (path, ast) in &parsed {
        let mut imports = Imports::default();
        imports.visit_file(ast);
        let mut calls = Calls {
            imports: &imports,
            consts: consts.get(&dir_of(path)).unwrap_or(&empty),
            path,
            locs: &mut locs,
            warnings: &mut warnings,
            chained: HashMap::new(),
        };
        calls.visit_file(ast);
    }
    warnings.sort();
    Harvest {
        messages: locs
            .into_iter()
            .map(|(msgid, at)| Message {
                msgid,
                locations: at.into_iter().collect(),
            })
            .collect(),
        warnings,
    }
}

fn dir_of(path: &str) -> String {
    path.rsplit_once('/')
        .map(|(d, _)| d.to_string())
        .unwrap_or_default()
}

/// `&str` or `&'static str`.
fn is_str_ref(ty: &syn::Type) -> bool {
    match ty {
        syn::Type::Reference(r) => {
            matches!(&*r.elem, syn::Type::Path(p) if p.qself.is_none() && p.path.is_ident("str"))
        }
        _ => false,
    }
}

/// The string a constant expression evaluates to: a literal, `concat!` of
/// literals, or a constant of the same directory named by its last segment.
fn eval(e: &Expr, consts: &HashMap<String, String>) -> Option<String> {
    match e {
        Expr::Lit(l) => match &l.lit {
            Lit::Str(s) => Some(s.value()),
            _ => None,
        },
        Expr::Paren(p) => eval(&p.expr, consts),
        Expr::Group(g) => eval(&g.expr, consts),
        Expr::Reference(r) if r.mutability.is_none() => match &*r.expr {
            inner @ (Expr::Lit(_) | Expr::Path(_) | Expr::Macro(_)) => eval(inner, consts),
            _ => None,
        },
        Expr::Path(p) if p.qself.is_none() => {
            let last = p.path.segments.last()?;
            if !last.arguments.is_none() {
                return None;
            }
            consts.get(&last.ident.to_string()).cloned()
        }
        Expr::Macro(m) if m.mac.path.is_ident("concat") => {
            let args = Punctuated::<Expr, Token![,]>::parse_terminated
                .parse2(m.mac.tokens.clone())
                .ok()?;
            let mut out = String::new();
            for a in &args {
                match a {
                    Expr::Lit(l) => match &l.lit {
                        Lit::Str(s) => out.push_str(&s.value()),
                        _ => return None,
                    },
                    _ => return None,
                }
            }
            Some(out)
        }
        _ => None,
    }
}

/// What a file's `use` items bring in from the SDK.
#[derive(Default)]
struct Imports {
    /// A local name → the harvested function it is.
    functions: HashMap<String, String>,
    /// A local name → the SDK module path it stands for.
    modules: HashMap<String, Vec<String>>,
}

impl Imports {
    fn add(&mut self, prefix: &[String], tree: &UseTree) {
        match tree {
            UseTree::Path(p) => {
                let mut next = prefix.to_vec();
                next.push(p.ident.to_string());
                self.add(&next, &p.tree);
            }
            UseTree::Group(g) => {
                for t in &g.items {
                    self.add(prefix, t);
                }
            }
            UseTree::Name(n) => self.bind(prefix, &n.ident.to_string(), None),
            UseTree::Rename(r) => {
                self.bind(prefix, &r.ident.to_string(), Some(r.rename.to_string()))
            }
            UseTree::Glob(_) => {
                if is_sdk_module(prefix) {
                    for f in [
                        "user_error",
                        "for_user",
                        "for_user_dev",
                        "for_user_with",
                        "t",
                        "t_args",
                    ] {
                        self.functions.insert(f.to_string(), f.to_string());
                    }
                }
            }
        }
    }

    fn bind(&mut self, prefix: &[String], ident: &str, rename: Option<String>) {
        let (path, local) = if ident == "self" {
            let local = rename.or_else(|| prefix.last().cloned());
            (prefix.to_vec(), local)
        } else {
            let mut p = prefix.to_vec();
            p.push(ident.to_string());
            (p, Some(rename.unwrap_or_else(|| ident.to_string())))
        };
        let Some(local) = local else { return };
        if local == "_" {
            return;
        }
        if is_sdk_module(&path) {
            self.modules.insert(local, path);
        } else if let Some((name, module)) = path.split_last()
            && is_sdk_module(module)
            && msgid_arg(name).is_some()
        {
            self.functions.insert(local, name.clone());
        }
    }

    /// The harvested function a call's path names, if any.
    fn resolve(&self, path: &syn::Path) -> Option<String> {
        let segs: Vec<String> = path.segments.iter().map(|s| s.ident.to_string()).collect();
        let (last, module) = segs.split_last()?;
        if module.is_empty() {
            return if path.leading_colon.is_none() {
                self.functions.get(last).cloned()
            } else {
                None
            };
        }
        msgid_arg(last)?;
        let mut full = match self.modules.get(&module[0]) {
            Some(p) if path.leading_colon.is_none() => p.clone(),
            _ if module[0] == SDK_CRATE => vec![SDK_CRATE.to_string()],
            _ => return None,
        };
        full.extend(module[1..].iter().cloned());
        is_sdk_module(&full).then(|| last.clone())
    }
}

impl<'ast> Visit<'ast> for Imports {
    fn visit_item_use(&mut self, u: &'ast syn::ItemUse) {
        let prefix = Vec::new();
        self.add(&prefix, &u.tree);
    }
}

struct Calls<'a> {
    imports: &'a Imports,
    consts: &'a HashMap<String, String>,
    path: &'a str,
    locs: &'a mut BTreeMap<String, BTreeSet<String>>,
    warnings: &'a mut Vec<String>,
    /// The placeholder names a `user_error(…)` call's builder chain passes
    /// (`.param`, `.params`), by the call's address; `None` when the chain
    /// holds something the harvest cannot see into.
    chained: HashMap<usize, Option<Vec<String>>>,
}

impl Calls<'_> {
    /// Whether a call is the SDK's `user_error`.
    fn is_user_error(&self, c: &syn::ExprCall) -> bool {
        matches!(&*c.func, Expr::Path(p)
            if p.qself.is_none() && self.imports.resolve(&p.path).as_deref() == Some("user_error"))
    }

    /// What a builder chain passes, its methods innermost first.
    fn chain_params(&self, methods: &[&syn::ExprMethodCall]) -> Option<Vec<String>> {
        let mut out = Vec::new();
        for m in methods {
            match m.method.to_string().as_str() {
                "param" => out.push(eval(m.args.first()?, self.consts)?),
                "params" => out.extend(slice_names(m.args.first()?, self.consts)?),
                "field" | "dev" => {}
                // The builder ends: what follows is no longer the refusal.
                "into" | "into_status" => break,
                _ => return None,
            }
        }
        Some(out)
    }

    /// Every placeholder name a checked call passes, or `None` when the call
    /// is not checked or the harvest cannot see them all.
    fn passed_params(&self, name: &str, call: &syn::ExprCall) -> Option<Vec<String>> {
        match name {
            "user_error" => self
                .chained
                .get(&(call as *const syn::ExprCall as usize))
                .cloned()
                .unwrap_or(Some(Vec::new())),
            "for_user_with" => slice_names(call.args.iter().nth(3)?, self.consts),
            "t" | "t_args" => slice_names(call.args.iter().nth(2)?, self.consts),
            _ => None,
        }
    }
}

/// The names of a slice literal of `(name, value)` pairs (`&[("count", n)]`);
/// `None` for anything else (a variable, a computed name), which the harvest
/// cannot see into. Go's paramNames.
fn slice_names(e: &Expr, consts: &HashMap<String, String>) -> Option<Vec<String>> {
    let e = match e {
        Expr::Reference(r) => &*r.expr,
        e => e,
    };
    let Expr::Array(a) = e else { return None };
    a.elems
        .iter()
        .map(|el| match el {
            Expr::Tuple(t) => eval(t.elems.first()?, consts),
            _ => None,
        })
        .collect()
}

/// MessageFormat 2's name-start characters (go/lib/mf2's isNameStart).
fn is_name_start(c: char) -> bool {
    let r = c as u32;
    c.is_ascii_alphabetic()
        || c == '+'
        || c == '_'
        || matches!(r, 0xA1..=0x61B | 0x61D..=0x167F | 0x1681..=0x1FFF | 0x200B..=0x200D
            | 0x2010..=0x2027 | 0x2030..=0x205E | 0x2060..=0x2065 | 0x206A..=0x2FFF
            | 0x3001..=0xD7FF | 0xE000..=0xFDCF | 0xFDF0..=0xFFFD)
        || (r >= 0x10000 && (r & 0xFFFF) <= 0xFFFD)
}

fn is_mf2_name(s: &str) -> bool {
    let mut chars = s.chars();
    chars.next().is_some_and(is_name_start)
        && chars.all(|c| is_name_start(c) || c.is_ascii_digit() || c == '-' || c == '.')
}

/// The placeholder names a gettext-style msgid reads (`{name}`), as Go's
/// `mf2.FromGettext` reads them; any other brace is text. `None` for a msgid
/// written in MessageFormat 2 (a complex message, or a `{$x …}`-style
/// placeholder), whose variables only an MF2 parser reads: the check is
/// skipped there.
pub fn msgid_variables(msgid: &str) -> Option<BTreeSet<String>> {
    let head = msgid.trim_start_matches([' ', '\t', '\r', '\n', '\u{3000}']);
    if [".input", ".local", ".match", "{{"]
        .iter()
        .any(|k| head.starts_with(k))
    {
        return None;
    }
    let mut out = BTreeSet::new();
    let mut i = 0;
    while i < msgid.len() {
        if msgid.as_bytes()[i] == b'{'
            && let Some(end) = msgid[i + 1..].find('}')
        {
            let inner = &msgid[i + 1..i + 1 + end];
            if is_mf2_name(inner) {
                out.insert(inner.to_string());
                i += end + 2;
                continue;
            }
            if inner.starts_with(['$', '|', ':', '#', '/']) {
                return None;
            }
        }
        i += 1;
    }
    Some(out)
}

/// Each mismatch between what a call passes and the placeholders its msgid
/// reads: a placeholder nothing passes shows as a hole in the sentence, a
/// value no placeholder reads is lost. Go's checkParams.
pub fn check_params(msgid: &str, passed: &[String]) -> Vec<String> {
    let Some(vars) = msgid_variables(msgid) else {
        return Vec::new();
    };
    let given: BTreeSet<String> = passed.iter().cloned().collect();
    let mut q = String::new();
    json_str(&mut q, msgid);
    let mut out: Vec<String> = vars
        .difference(&given)
        .map(|v| format!("{q} reads {{{v}}}, which this call does not pass"))
        .collect();
    out.extend(
        given
            .difference(&vars)
            .map(|p| format!("this call passes {{{p}}}, which {q} does not read")),
    );
    out
}

/// Go's unicode.IsSpace, for strings.TrimSpace (the Unicode White_Space
/// property, as Rust's `char::is_whitespace`).
fn is_blank(s: &str) -> bool {
    s.chars().all(char::is_whitespace)
}

impl<'ast> Visit<'ast> for Calls<'_> {
    fn visit_expr_method_call(&mut self, m: &'ast syn::ExprMethodCall) {
        // The outermost call of a builder chain is visited first: it sees the
        // whole chain, and the calls inside it find the root already read.
        let mut methods = vec![m];
        let mut e: &Expr = &m.receiver;
        loop {
            match e {
                Expr::MethodCall(inner) => {
                    methods.push(inner);
                    e = &inner.receiver;
                }
                Expr::Paren(p) => e = &p.expr,
                Expr::Group(g) => e = &g.expr,
                _ => break,
            }
        }
        if let Expr::Call(root) = e
            && self.is_user_error(root)
        {
            let key = root as *const syn::ExprCall as usize;
            if !self.chained.contains_key(&key) {
                methods.reverse();
                let passed = self.chain_params(&methods);
                self.chained.insert(key, passed);
            }
        }
        visit::visit_expr_method_call(self, m);
    }

    fn visit_expr_call(&mut self, call: &'ast syn::ExprCall) {
        if let Expr::Path(p) = &*call.func
            && p.qself.is_none()
            && let Some(name) = self.imports.resolve(&p.path)
            && let Some((index, warn)) = msgid_arg(&name)
            && let Some(arg) = call.args.iter().nth(index)
        {
            let line = arg.span().start().line;
            match eval(arg, self.consts) {
                Some(msgid) => {
                    if !is_blank(&msgid) {
                        self.locs
                            .entry(msgid.clone())
                            .or_default()
                            .insert(format!("{}:{line}", self.path));
                    }
                    if let Some(passed) = self.passed_params(&name, call) {
                        let at = call.span().start().line;
                        for w in check_params(&msgid, &passed) {
                            self.warnings.push(format!("{}:{at}: {w}", self.path));
                        }
                    }
                }
                None if warn => self.warnings.push(format!(
                    "{}:{line}: the sentence passed to {name} is not a constant, so no translation catalog can \
                     carry it — pass the sentence as a string literal or a const (a value goes in a {{placeholder}} \
                     filled by .param)",
                    self.path
                )),
                None => {}
            }
        }
        visit::visit_expr_call(self, call);
    }

    // A macro's arguments are tokens to syn: read them as expressions when
    // they are (`vec![…]`, `Err(…)` inside `format!` arguments, …).
    fn visit_macro(&mut self, m: &'ast syn::Macro) {
        // What a macro holds is parsed here and dropped after: the builder
        // chains read inside it are keyed by addresses that a later parse
        // may reuse, so they do not outlive it.
        let outer = std::mem::take(&mut self.chained);
        if let Ok(args) = Punctuated::<Expr, Token![,]>::parse_terminated.parse2(m.tokens.clone()) {
            for a in &args {
                self.visit_expr(a);
            }
        } else if let Ok(block) = syn::parse2::<BlockBody>(m.tokens.clone()) {
            for s in &block.0 {
                self.visit_stmt(s);
            }
        }
        self.chained = outer;
    }
}

/// Statements a macro body holds (`tokio::select! { … }` arms are not).
struct BlockBody(Vec<syn::Stmt>);

impl syn::parse::Parse for BlockBody {
    fn parse(input: syn::parse::ParseStream) -> syn::Result<Self> {
        syn::Block::parse_within(input).map(BlockBody)
    }
}

/// The catalog as every language's extractor writes it: Go's indented JSON
/// (two spaces, HTML characters unescaped), keys in a fixed order, a
/// trailing newline.
pub fn marshal_catalog(messages: &[Message]) -> String {
    let mut b = String::new();
    b.push_str("{\n  \"format\": ");
    json_str(&mut b, FORMAT);
    b.push_str(",\n  \"messages\": ");
    if messages.is_empty() {
        b.push_str("[]");
    } else {
        b.push_str("[\n");
        for (i, m) in messages.iter().enumerate() {
            b.push_str("    {\n      \"msgid\": ");
            json_str(&mut b, &m.msgid);
            b.push_str(",\n      \"locations\": ");
            if m.locations.is_empty() {
                b.push_str("[]");
            } else {
                b.push_str("[\n");
                for (j, l) in m.locations.iter().enumerate() {
                    b.push_str("        ");
                    json_str(&mut b, l);
                    b.push_str(if j + 1 < m.locations.len() {
                        ",\n"
                    } else {
                        "\n"
                    });
                }
                b.push_str("      ]");
            }
            b.push_str("\n    }");
            b.push_str(if i + 1 < messages.len() { ",\n" } else { "\n" });
        }
        b.push_str("  ]");
    }
    b.push_str("\n}\n");
    b
}

/// A JSON string as Go's encoder writes it with HTML escaping off.
fn json_str(b: &mut String, s: &str) {
    b.push('"');
    for c in s.chars() {
        match c {
            '"' => b.push_str("\\\""),
            '\\' => b.push_str("\\\\"),
            '\n' => b.push_str("\\n"),
            '\r' => b.push_str("\\r"),
            '\t' => b.push_str("\\t"),
            '\u{8}' => b.push_str("\\b"),
            '\u{c}' => b.push_str("\\f"),
            '\u{2028}' => b.push_str("\\u2028"),
            '\u{2029}' => b.push_str("\\u2029"),
            c if (c as u32) < 0x20 => b.push_str(&format!("\\u{:04x}", c as u32)),
            c => b.push(c),
        }
    }
    b.push('"');
}
