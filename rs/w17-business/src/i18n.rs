//! Translations: a sentence by its msgid, in the caller's language, from the
//! project's catalogs.
//!
//! The Rust twin of `sdk/go/lib/i18n`. [`t`] reads the caller's language off
//! the request's `w17-language` metadata (its LAST non-empty value, as Go's
//! `LocaleFromContext`), picks that language's catalog, falls back to the
//! default language's (`en`) per message, then to the msgid itself, and
//! fills `{name}` placeholders from `params`.
//!
//! Catalogs are gettext `.po` files, one per language, named the way codegen
//! names them (`cs.po`, `pt_BR.po` serves `pt-BR`). The runtime loads every
//! `*.po` under `<ENV_PREFIX>_I18N_DIR` at boot (any depth; the file's base
//! name is the language); without it there are no catalogs and every
//! sentence renders as its msgid. Read: `msgid` / `msgstr` (multi-line, C
//! escapes), `msgstr[0]` of a plural entry; skipped: the header, an empty
//! msgstr (untranslated), a `#, fuzzy` entry, an obsolete `#~` one and any
//! entry with a `msgctxt` (the runtime has no context yet).
//!
//! Catalogs are process-global: registering a language twice merges the two,
//! the first translation of a msgid kept and the conflict reported.

use std::{
    collections::HashMap,
    path::Path,
    sync::{OnceLock, RwLock},
};

use crate::ctx::Ctx;

/// The metadata key carrying the caller's language.
pub const LANGUAGE_METADATA_KEY: &str = "w17-language";

/// The language a process starts with as its default (Go's
/// `CompileTimeDefaultLanguage`); [`set_default_language`] overrides it.
pub const DEFAULT_LANGUAGE: &str = "en";

/// The overridden default language, and whether it was set.
static DEFAULT: RwLock<Option<String>> = RwLock::new(None);

/// The part of a language value (an Accept-Language list) that is parsed.
const MAX_LANGUAGE_VALUE: usize = 512;

type Catalogs = HashMap<String, HashMap<String, String>>;

fn catalogs() -> &'static RwLock<Catalogs> {
    static C: OnceLock<RwLock<Catalogs>> = OnceLock::new();
    C.get_or_init(|| RwLock::new(HashMap::new()))
}

/// `msgid` in the language of `ctx`'s caller, `{name}` placeholders filled
/// from `params`. A language with no catalog, or a catalog that does not
/// translate `msgid`, falls back to the default language's catalog, then to
/// `msgid` itself. An empty msgid is `""` (never the catalog header).
pub fn t(ctx: &Ctx, msgid: &str, params: &[(&str, &str)]) -> String {
    t_in(&language(ctx), msgid, params)
}

/// [`t`] for a language value given directly (a tag such as `cs`, or an
/// Accept-Language list).
pub(crate) fn t_in(language: &str, msgid: &str, params: &[(&str, &str)]) -> String {
    if msgid.is_empty() {
        return String::new();
    }
    substitute(&lookup(language, msgid), params)
}

/// The caller's language: the last non-empty `w17-language` value of the
/// incoming metadata, else of the outgoing, else the default language
/// ([`default_language`]).
pub fn language(ctx: &Ctx) -> String {
    for md in [ctx.incoming(), ctx.outgoing()] {
        if let Some(v) = md
            .get_all(LANGUAGE_METADATA_KEY)
            .iter()
            .rev()
            .find(|v| !v.trim().is_empty())
        {
            return v.clone();
        }
    }
    default_language()
}

/// The default language: the one a request that names none gets, and the
/// second step of every lookup. [`DEFAULT_LANGUAGE`] unless
/// [`set_default_language`] changed it.
pub fn default_language() -> String {
    DEFAULT
        .read()
        .unwrap_or_else(|e| e.into_inner())
        .clone()
        .unwrap_or_else(|| DEFAULT_LANGUAGE.to_string())
}

/// Overrides the default language. Process-global: a second, different value
/// still wins, and the conflict is logged as a warning (two surfaces in one
/// process with different defaults cannot both be honoured). An empty
/// `lang` is a no-op. Go's `i18n.SetDefaultLanguage`.
pub fn set_default_language(lang: &str) {
    if lang.is_empty() {
        return;
    }
    let prev = DEFAULT
        .write()
        .unwrap_or_else(|e| e.into_inner())
        .replace(lang.to_string());
    if let Some(w) = second_default(prev.as_deref(), lang) {
        crate::observability::warn(&w);
    }
}

/// The warning a second, different default language earns.
pub(crate) fn second_default(prev: Option<&str>, lang: &str) -> Option<String> {
    let prev = prev?;
    (normalize_tag(prev) != normalize_tag(lang)).then(|| {
        format!(
            "i18n: default language set twice with different values ({prev}, now {lang}); the last one wins for the whole process"
        )
    })
}

/// Forgets every catalog and restores the default language
/// ([`DEFAULT_LANGUAGE`]). For tests.
pub fn reset() {
    catalogs()
        .write()
        .unwrap_or_else(|e| e.into_inner())
        .clear();
    *DEFAULT.write().unwrap_or_else(|e| e.into_inner()) = None;
}

/// What [`register_catalog`] found wrong with a catalog; whatever parsed is
/// registered all the same.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct CatalogError {
    /// The language the catalog was registered under.
    pub lang: String,
    /// Each problem: a line the reader does not understand, msgids an earlier
    /// registration translates differently (that one is kept).
    pub problems: Vec<String>,
}

impl std::fmt::Display for CatalogError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.lang, self.problems.join("; "))
    }
}

impl std::error::Error for CatalogError {}

/// The error's text, so code written while the error was a `String` keeps
/// compiling.
impl From<CatalogError> for String {
    fn from(e: CatalogError) -> Self {
        e.to_string()
    }
}

/// What [`register_dir`] registered: the languages, in walk order, and the
/// problems found (a file that cannot be read, a catalog's
/// [`CatalogError`], a tree with no catalog).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct RegisterDirResult {
    pub languages: Vec<String>,
    pub problems: Vec<String>,
}

/// A catalog in the MF2 translations mode: its header says
/// `X-W17-Translations: mf2`, its msgstrs are MessageFormat 2 messages.
fn is_mf2_catalog(po: &str) -> bool {
    po.lines().any(|l| {
        let l = l.trim();
        l.strip_prefix('"')
            .and_then(|r| r.strip_suffix("\\n\""))
            .and_then(|r| r.split_once(':'))
            .is_some_and(|(k, v)| {
                k.trim().eq_ignore_ascii_case("X-W17-Translations")
                    && v.trim().eq_ignore_ascii_case("mf2")
            })
    })
}

/// Adds the translations of a `.po` file under `lang`. Problems — lines the
/// reader does not understand, a msgid an earlier registration translates
/// differently (that one is kept) — are returned; whatever parses is
/// registered anyway. An empty `lang` is a no-op.
pub fn register_catalog(lang: &str, po: &str) -> Result<(), CatalogError> {
    if lang.is_empty() {
        return Ok(());
    }
    if is_mf2_catalog(po) {
        return Err(CatalogError {
            lang: lang.to_string(),
            problems: vec!["a MessageFormat 2 catalog (X-W17-Translations: mf2); this runtime does not format MF2 yet, so it is not served and its msgids are used".to_string()],
        });
    }
    let (entries, mut problems) = parse_po(po);
    let mut conflicts = Vec::new();
    {
        let mut all = catalogs().write().unwrap_or_else(|e| e.into_inner());
        let cat = all.entry(normalize_tag(lang)).or_default();
        for (id, s) in entries {
            match cat.get(&id) {
                Some(prev) if *prev != s => conflicts.push(id),
                Some(_) => {}
                None => {
                    cat.insert(id, s);
                }
            }
        }
    }
    if !conflicts.is_empty() {
        conflicts.sort();
        problems.push(format!(
            "{} message(s) already registered with a different translation; the first registration is kept: {conflicts:?}",
            conflicts.len()
        ));
    }
    if problems.is_empty() {
        Ok(())
    } else {
        Err(CatalogError {
            lang: lang.to_string(),
            problems,
        })
    }
}

/// [`register_catalog`] with the problems logged as warnings instead of
/// returned. Go's `i18n.Register`.
pub fn register(lang: &str, po: &str) {
    if let Err(e) = register_catalog(lang, po) {
        crate::observability::warn(&format!("i18n: {e}"));
    }
}

/// Registers every `*.po` file under `dir`, at any depth, under the language
/// its base name gives (`pt_BR.po` → `pt_BR`). Returns the languages
/// registered and the problems found; a problem with one file never stops
/// the others. The same in every SDK: Go's `i18n.RegisterDir`, Python's
/// `register_dir`, TypeScript's `registerDir`.
pub fn register_dir(dir: &Path) -> RegisterDirResult {
    let mut langs = Vec::new();
    let mut problems = Vec::new();
    let mut stack = vec![dir.to_path_buf()];
    while let Some(d) = stack.pop() {
        let rd = match std::fs::read_dir(&d) {
            Ok(rd) => rd,
            Err(e) => {
                problems.push(format!("{}: {e}", d.display()));
                continue;
            }
        };
        let mut paths: Vec<_> = rd.filter_map(|e| e.ok().map(|e| e.path())).collect();
        paths.sort();
        for p in paths.into_iter().rev() {
            if p.is_dir() {
                stack.push(p);
                continue;
            }
            if p.extension().and_then(|e| e.to_str()) != Some("po") {
                continue;
            }
            let Some(lang) = p.file_stem().and_then(|s| s.to_str()).map(str::to_string) else {
                continue;
            };
            match std::fs::read_to_string(&p) {
                Ok(body) => {
                    if let Err(e) = register_catalog(&lang, &body) {
                        problems.push(format!("{}: {e}", p.display()));
                    }
                    langs.push(lang);
                }
                Err(e) => problems.push(format!("{}: {e}", p.display())),
            }
        }
    }
    if langs.is_empty() && problems.is_empty() {
        problems.push(format!(
            "{}: no .po catalog found; messages render untranslated",
            dir.display()
        ));
    }
    RegisterDirResult {
        languages: langs,
        problems,
    }
}

/// The boot step: the catalogs under `<env_prefix>_I18N_DIR`, when it is
/// set. Problems are logged, never fatal: a sentence without a translation
/// still renders, as its msgid.
pub(crate) fn load_from_env(env_prefix: &str, env: &crate::secrets::Env) {
    let key = format!("{env_prefix}_I18N_DIR");
    let Some(dir) = env.get(&key).filter(|v| !v.is_empty()) else {
        return;
    };
    let RegisterDirResult {
        languages: langs,
        problems,
    } = register_dir(Path::new(dir));
    for p in &problems {
        crate::observability::warn(&format!("i18n: {p}"));
    }
    if !langs.is_empty() {
        crate::observability::info(&format!("i18n: catalogs {} from {dir}", langs.join(", ")));
    }
}

/// The per-message chain: the negotiated catalog, the default language's,
/// the msgid.
fn lookup(language: &str, msgid: &str) -> String {
    let all = catalogs().read().unwrap_or_else(|e| e.into_inner());
    if let Some(s) = negotiate(&all, language).and_then(|c| c.get(msgid)) {
        return s.clone();
    }
    if let Some(s) = all
        .get(&normalize_tag(&default_language()))
        .and_then(|c| c.get(msgid))
    {
        return s.clone();
    }
    msgid.to_string()
}

/// The catalog for a `w17-language` value: an exact (normalised) tag first,
/// else the value read as an Accept-Language list in q order, each member
/// matched by its tag, then by its base language.
fn negotiate<'a>(all: &'a Catalogs, language: &str) -> Option<&'a HashMap<String, String>> {
    if language.len() <= MAX_LANGUAGE_VALUE
        && let Some(c) = all.get(&normalize_tag(language))
    {
        return Some(c);
    }
    for tag in accept_language_tags(language) {
        if let Some(c) = all.get(&tag) {
            return Some(c);
        }
        if let Some(base) = tag.split('-').next()
            && base != "und"
            && let Some(c) = all.get(base)
        {
            return Some(c);
        }
    }
    None
}

/// The members of an Accept-Language list with q > 0, normalised, in q order
/// (stable). A member that does not parse is skipped, not the whole list.
/// Only the first 512 bytes count, cut at a member boundary.
fn accept_language_tags(v: &str) -> Vec<String> {
    let mut v = v;
    if v.len() > MAX_LANGUAGE_VALUE {
        let mut end = MAX_LANGUAGE_VALUE;
        while !v.is_char_boundary(end) {
            end -= 1;
        }
        v = &v[..end];
        if let Some(i) = v.rfind(',')
            && i > 0
        {
            v = &v[..i];
        }
    }
    let mut ms: Vec<(String, f32)> = Vec::new();
    for m in v.split(',') {
        let m = m.trim();
        if m.is_empty() {
            continue;
        }
        let mut parts = m.splitn(2, ';');
        let tag = parts.next().unwrap_or("").trim();
        let q = match parts.next() {
            None => 1.0,
            Some(p) => match parse_q(p) {
                Some(q) => q,
                None => continue,
            },
        };
        if q <= 0.0 || tag == "*" || !valid_tag(tag) {
            continue;
        }
        ms.push((normalize_tag(tag), q));
    }
    ms.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap_or(std::cmp::Ordering::Equal));
    ms.into_iter().map(|(t, _)| t).collect()
}

/// `q=<weight>` of a member.
fn parse_q(p: &str) -> Option<f32> {
    let (k, v) = p.split_once('=')?;
    if k.trim() != "q" {
        return None;
    }
    let q: f32 = v.trim().parse().ok()?;
    q.is_finite().then_some(q)
}

/// A BCP-47-shaped tag: a 2–8 letter language, then 1–8 character
/// alphanumeric subtags, `-` or `_` separated.
fn valid_tag(tag: &str) -> bool {
    let mut subtags = tag.split(['-', '_']);
    let Some(lang) = subtags.next() else {
        return false;
    };
    (2..=8).contains(&lang.len())
        && lang.bytes().all(|b| b.is_ascii_alphabetic())
        && subtags
            .all(|s| (1..=8).contains(&s.len()) && s.bytes().all(|b| b.is_ascii_alphanumeric()))
}

/// One map key for every spelling of a tag: lower case, `_` → `-`.
fn normalize_tag(tag: &str) -> String {
    tag.trim().replace('_', "-").to_lowercase()
}

/// Replaces each `{name}` of `msg` with its value from `params` in one pass,
/// left to right; a value is never scanned again, and a name `params` lacks
/// stays verbatim.
pub(crate) fn substitute(msg: &str, params: &[(&str, &str)]) -> String {
    if params.is_empty() || !msg.contains('{') {
        return msg.to_string();
    }
    let mut out = String::with_capacity(msg.len());
    let mut rest = msg;
    while let Some(i) = rest.find('{') {
        out.push_str(&rest[..i]);
        let after = &rest[i + 1..];
        if let Some(end) = after.find('}') {
            let name = &after[..end];
            if !name.contains('{')
                && let Some((_, v)) = params.iter().find(|(k, _)| *k == name)
            {
                out.push_str(v);
                rest = &after[end + 1..];
                continue;
            }
        }
        out.push('{');
        rest = after;
    }
    out.push_str(rest);
    out
}

/// Which string of an entry a continuation line extends.
#[derive(Clone, Copy, PartialEq)]
enum Field {
    None,
    Ctxt,
    Id,
    Plural,
    Str0,
    StrN,
}

#[derive(Default)]
struct Entry {
    ctxt: Option<String>,
    id: Option<String>,
    msgstr: String,
    fuzzy: bool,
}

/// The translated entries of a `.po` body (msgid → msgstr) and the lines it
/// could not read.
pub(crate) fn parse_po(body: &str) -> (Vec<(String, String)>, Vec<String>) {
    let mut out = Vec::new();
    let mut problems = Vec::new();
    let mut cur = Entry::default();
    let mut field = Field::None;
    let mut fuzzy_next = false;

    let flush = |e: &mut Entry, out: &mut Vec<(String, String)>| {
        let e = std::mem::take(e);
        if let Some(id) = e.id
            && !id.is_empty()
            && e.ctxt.is_none()
            && !e.fuzzy
            && !e.msgstr.is_empty()
        {
            out.push((id, e.msgstr));
        }
    };

    let body = body.strip_prefix('\u{feff}').unwrap_or(body);
    for (n, raw) in body.lines().enumerate() {
        let line = raw.trim();
        if line.is_empty() {
            continue;
        }
        if let Some(rest) = line.strip_prefix('#') {
            if rest.starts_with('~') {
                continue;
            }
            if let Some(flags) = rest.strip_prefix(',')
                && flags.split(',').any(|f| f.trim() == "fuzzy")
            {
                fuzzy_next = true;
            }
            continue;
        }
        let (kw, rest) = match line.find(|c: char| c.is_whitespace() || c == '"') {
            Some(i) => (&line[..i], line[i..].trim_start()),
            None => (line, ""),
        };
        // An entry starts at its msgctxt, or at a msgid no msgctxt opened.
        if kw == "msgctxt" || (kw == "msgid" && field != Field::Ctxt) {
            flush(&mut cur, &mut out);
            cur.fuzzy = std::mem::take(&mut fuzzy_next);
        }
        let text = if kw.is_empty() { line } else { rest };
        let Some(s) = unquote(text) else {
            problems.push(format!("line {}: cannot read {raw:?}", n + 1));
            continue;
        };
        match kw {
            "" => match field {
                Field::Ctxt => cur.ctxt.get_or_insert_default().push_str(&s),
                Field::Id => cur.id.get_or_insert_default().push_str(&s),
                Field::Str0 => cur.msgstr.push_str(&s),
                Field::Plural | Field::StrN => {}
                Field::None => problems.push(format!("line {}: a string outside an entry", n + 1)),
            },
            "msgctxt" => {
                cur.ctxt = Some(s);
                field = Field::Ctxt;
            }
            "msgid" => {
                cur.id = Some(s);
                field = Field::Id;
            }
            "msgid_plural" => field = Field::Plural,
            "msgstr" | "msgstr[0]" => {
                cur.msgstr = s;
                field = Field::Str0;
            }
            k if k.starts_with("msgstr[") => field = Field::StrN,
            _ => problems.push(format!("line {}: unknown keyword {kw:?}", n + 1)),
        }
    }
    flush(&mut cur, &mut out);
    (out, problems)
}

/// The text of a `"…"` po string, C escapes resolved.
fn unquote(s: &str) -> Option<String> {
    let inner = s.strip_prefix('"')?.strip_suffix('"')?;
    let mut out = String::with_capacity(inner.len());
    let mut chars = inner.chars();
    while let Some(c) = chars.next() {
        if c != '\\' {
            if c == '"' {
                return None;
            }
            out.push(c);
            continue;
        }
        match chars.next()? {
            'n' => out.push('\n'),
            't' => out.push('\t'),
            'r' => out.push('\r'),
            'a' => out.push('\x07'),
            'b' => out.push('\x08'),
            'f' => out.push('\x0c'),
            'v' => out.push('\x0b'),
            other => out.push(other),
        }
    }
    Some(out)
}
