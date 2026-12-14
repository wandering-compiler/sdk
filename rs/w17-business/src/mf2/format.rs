//! The formatter — `go/lib/mf2/format.go`, mirrored. It formats a message
//! in its compiled form (the specification's data model, written by the
//! w17 build); nothing is parsed here.

use std::collections::{HashMap, HashSet};

use super::{
    functions::{Call, Functions},
    model::{Expression, Key, Message, Operand, Part, Pattern},
    nfc,
    values::{Direction, Error, ErrorType, StringValue, Value, bad, locale_direction},
};

/// How formatted placeholders are isolated.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Bidi {
    /// The specification's default strategy: each placeholder wrapped in
    /// the isolate its direction needs (FSI/LRI/RLI … PDI).
    #[default]
    Default,
    /// No isolation characters.
    None,
}

const LRI: char = '\u{2066}';
const RLI: char = '\u{2067}';
const FSI: char = '\u{2068}';
const PDI: char = '\u{2069}';
const REPLACEMENT: char = '\u{fffd}';

#[derive(Clone)]
struct Resolved {
    v: Value,
    fb: bool,
    dir: String,
    source: String,
}

impl Resolved {
    fn fallback(source: String) -> Resolved {
        Resolved {
            v: Value::Fallback(source.clone()),
            fb: true,
            dir: String::new(),
            source,
        }
    }
}

fn escape_literal(s: &str) -> String {
    s.replace('\\', "\\\\").replace('|', "\\|")
}

fn expression_source(e: &Expression) -> String {
    match (&e.arg, &e.function) {
        (Some(Operand::Variable(n)), _) => format!("${n}"),
        (Some(Operand::Literal(v)), _) => format!("|{}|", escape_literal(v)),
        (None, Some(f)) => format!(":{}", f.name),
        (None, None) => REPLACEMENT.to_string(),
    }
}

struct Formatter<'a> {
    errs: Vec<Error>,
    decl: HashMap<&'a str, (bool, &'a Expression)>,
    cache: HashMap<String, Resolved>,
    visiting: HashSet<String>,
    args: HashMap<String, Value>,
    m: &'a Message,
    locale: &'a str,
    functions: &'a Functions,
    bidi: Bidi,
}

impl<'a> Formatter<'a> {
    fn run(&mut self) -> String {
        for d in self.m.declarations() {
            self.variable(&d.name);
        }
        let pattern = match self.m {
            Message::Select { .. } => self.select_pattern(),
            Message::Pattern { pattern, .. } => pattern.clone(),
        };
        self.format_pattern(&pattern)
    }

    fn emit(&mut self, e: Error) {
        self.errs.push(e);
    }

    fn variable(&mut self, name: &str) -> Resolved {
        if let Some(r) = self.cache.get(name) {
            return r.clone();
        }
        let r = match self.decl.get(name).copied() {
            Some((local, value)) if !self.visiting.contains(name) => {
                self.visiting.insert(name.to_string());
                let r = self.expression(value, !local);
                self.visiting.remove(name);
                if r.fb {
                    Resolved::fallback(format!("${name}"))
                } else {
                    r
                }
            }
            _ => self.argument(name),
        };
        self.cache.insert(name.to_string(), r.clone());
        r
    }

    fn argument(&mut self, name: &str) -> Resolved {
        match self.args.get(name) {
            None => {
                self.emit(bad(ErrorType::UnresolvedVariable, format!("${name}")));
                Resolved::fallback(format!("${name}"))
            }
            Some(v) => Resolved {
                v: v.clone(),
                fb: false,
                dir: String::new(),
                source: format!("${name}"),
            },
        }
    }

    fn expression(&mut self, e: &Expression, input: bool) -> Resolved {
        let source = expression_source(e);
        let operand = match &e.arg {
            Some(Operand::Literal(v)) => Some(Resolved {
                v: Value::String(StringValue::new(v.clone())),
                fb: false,
                dir: String::new(),
                source: source.clone(),
            }),
            Some(Operand::Variable(n)) if input => Some(self.argument(n)),
            Some(Operand::Variable(n)) => Some(self.variable(n)),
            None => None,
        };
        let Some(f) = &e.function else {
            // The data model has no expression with neither an operand nor
            // a function; treat one as a fallback.
            return operand.unwrap_or_else(|| Resolved::fallback(source));
        };
        let (options, literal, dir0, locale) = self.options(&f.options, false);
        let Some(handler) = self.functions.get(&f.name).cloned() else {
            self.emit(bad(ErrorType::UnknownFunction, format!(":{}", f.name)));
            return Resolved::fallback(source);
        };
        let mut c = Call {
            locale,
            operand: None,
            fallback: false,
            options,
            literal_options: literal,
        };
        if let Some(op) = &operand {
            c.operand = Some(op.v.clone());
            c.fallback = op.fb;
        }
        let (v, errs) = handler(&c);
        for e in errs {
            self.emit(e);
        }
        let Some(v) = v else {
            return Resolved::fallback(source);
        };
        let mut dir = dir0;
        if dir.is_empty()
            && let Some(op) = &operand
            && !op.fb
        {
            dir = op.dir.clone();
        }
        Resolved {
            v,
            fb: false,
            dir,
            source,
        }
    }

    #[allow(clippy::type_complexity)]
    fn options(
        &mut self,
        opts: &[(String, Operand)],
        markup: bool,
    ) -> (Vec<(String, Value)>, Vec<String>, String, String) {
        let mut out: Vec<(String, Value)> = Vec::new();
        let mut literal = Vec::new();
        let mut dir = String::new();
        let mut locale = self.locale.to_string();
        for (name, o) in opts {
            let v = match o {
                Operand::Variable(n) => {
                    let r = self.variable(n);
                    if r.fb {
                        continue;
                    }
                    r.v
                }
                Operand::Literal(s) => {
                    literal.push(name.clone());
                    Value::String(StringValue::new(s.clone()))
                }
            };
            match name.as_str() {
                "u:dir" => {
                    let s = v.option_string().unwrap_or_default();
                    if markup {
                        self.emit(bad(ErrorType::BadOption, "u:dir on markup"));
                        continue;
                    }
                    if matches!(s.as_str(), "ltr" | "rtl" | "auto" | "inherit") {
                        dir = s;
                    } else {
                        self.emit(bad(ErrorType::BadOption, format!("u:dir={s}")));
                    }
                }
                "u:id" => {
                    if v.option_string().is_none() {
                        self.emit(bad(ErrorType::BadOption, "u:id"));
                    }
                }
                "u:locale" => match v.option_string() {
                    Some(s) if !s.is_empty() => locale = s,
                    _ => self.emit(bad(ErrorType::BadOption, "u:locale")),
                },
                _ => match out.iter_mut().find(|(k, _)| k == name) {
                    Some(slot) => slot.1 = v,
                    None => out.push((name.clone(), v)),
                },
            }
        }
        (out, literal, dir, locale)
    }

    fn select_pattern(&mut self) -> Pattern {
        let Message::Select {
            selectors,
            variants,
            ..
        } = self.m
        else {
            return Vec::new();
        };
        let mut res: Vec<Option<Value>> = Vec::with_capacity(selectors.len());
        for name in selectors {
            let r = self.variable(name);
            if r.fb || !r.v.selectable() || r.v.select_error().is_some() {
                self.emit(bad(ErrorType::BadSelector, format!("${name}")));
                res.push(None);
                continue;
            }
            res.push(Some(r.v));
        }
        let mut bad_keys: HashSet<String> = HashSet::new();
        let key_value = |k: &str| nfc(k);
        let mut best: Option<&Vec<Key>> = None;
        let mut best_value: Option<&Pattern> = None;
        for variant in variants {
            // selectorsMatch
            let mut all = true;
            for (i, k) in variant.keys.iter().enumerate() {
                let Some(k) = k else { continue };
                let matched = match res.get(i).and_then(Option::as_ref) {
                    None => false,
                    Some(v) => match v.match_key(self.locale, &key_value(k)) {
                        Ok(b) => b,
                        Err(e) => {
                            if bad_keys.insert(e.detail.clone()) {
                                self.errs.push(e);
                            }
                            false
                        }
                    },
                };
                if !matched {
                    all = false;
                    break;
                }
            }
            if !all {
                continue;
            }
            let better = match best {
                None => true,
                Some(b) => self.selectors_compare(&res, &variant.keys, b),
            };
            if better {
                best = Some(&variant.keys);
                best_value = Some(&variant.value);
            }
        }
        match best_value {
            Some(p) => p.clone(),
            None => vec![Part::Text(REPLACEMENT.to_string())],
        }
    }

    fn selectors_compare(&self, res: &[Option<Value>], k1: &[Key], k2: &[Key]) -> bool {
        for (i, (a, b)) in k1.iter().zip(k2.iter()).enumerate() {
            match (a, b) {
                (None, Some(_)) => return false,
                (Some(_), None) => return true,
                (None, None) => continue,
                (Some(a), Some(b)) => {
                    let (na, nb) = (nfc(a), nfc(b));
                    if na == nb {
                        continue;
                    }
                    return match res.get(i).and_then(Option::as_ref) {
                        Some(v) => v.better_than(self.locale, &na, &nb),
                        None => false,
                    };
                }
            }
        }
        false
    }

    fn format_pattern(&mut self, p: &Pattern) -> String {
        let mut out = String::new();
        let msg_dir = locale_direction(self.locale);
        for part in p {
            let e = match part {
                Part::Text(s) => {
                    out.push_str(s);
                    continue;
                }
                Part::Markup(m) => {
                    self.options(&m.options, true);
                    continue;
                }
                Part::Expression(e) => e,
            };
            let mut r = self.expression(e, false);
            let s = if r.fb {
                format!("{{{}}}", r.source)
            } else {
                match r.v.format_string(self.locale) {
                    Ok(s) => s,
                    Err(err) => {
                        self.emit(err);
                        r.fb = true;
                        format!("{{{}}}", r.source)
                    }
                }
            };
            if self.bidi == Bidi::None {
                out.push_str(&s);
                continue;
            }
            let dir = match r.dir.as_str() {
                "ltr" => Direction::Ltr,
                "rtl" => Direction::Rtl,
                "auto" => Direction::Unknown,
                _ if !r.fb => r.v.direction(self.locale),
                _ => Direction::Unknown,
            };
            let isolate = !r.dir.is_empty() && r.dir != "inherit";
            match dir {
                Direction::Ltr if msg_dir == Direction::Ltr && !isolate => out.push_str(&s),
                Direction::Ltr => {
                    out.push(LRI);
                    out.push_str(&s);
                    out.push(PDI);
                }
                Direction::Rtl => {
                    out.push(RLI);
                    out.push_str(&s);
                    out.push(PDI);
                }
                Direction::Unknown => {
                    out.push(FSI);
                    out.push_str(&s);
                    out.push(PDI);
                }
            }
        }
        out
    }
}

/// Formats a compiled message in `locale` with `args` and the built-in
/// functions. Resolution errors are returned with the string, which then
/// carries fallbacks in their place.
pub fn format(
    message: &Message,
    locale: &str,
    args: &[(&str, Value)],
    bidi: Bidi,
) -> (String, Vec<Error>) {
    format_with(message, locale, args, bidi, &super::functions::builtins())
}

/// [`format`] with the functions a message may call given (start from
/// [`builtins`](super::builtins) to add to them).
pub fn format_with(
    message: &Message,
    locale: &str,
    args: &[(&str, Value)],
    bidi: Bidi,
    functions: &Functions,
) -> (String, Vec<Error>) {
    let mut decl = HashMap::new();
    for d in message.declarations() {
        decl.insert(d.name.as_str(), (d.local, &d.value));
    }
    let mut f = Formatter {
        errs: Vec::new(),
        decl,
        cache: HashMap::new(),
        visiting: HashSet::new(),
        args: args.iter().map(|(k, v)| (nfc(k), v.clone())).collect(),
        m: message,
        locale,
        functions,
        bidi,
    };
    let text = f.run();
    (text, f.errs)
}

const RTL_SCRIPTS: &[&str] = &["arab", "hebr", "nkoo", "syrc", "thaa"];

/// The isolation a translation in `locale` needs: [`Bidi::Default`] for a
/// right-to-left language ([`locale_direction`]) or script, where a
/// placeholder's value can reorder the text around it; [`Bidi::None`] for a
/// left-to-right one, where the isolating controls (U+2066–U+2069) are only
/// invisible characters in a message a client may compare, log or show as is.
pub fn bidi_for(locale: &str) -> Bidi {
    if locale_direction(locale) == Direction::Rtl {
        return Bidi::Default;
    }
    let l = locale.replace('_', "-").to_lowercase();
    if l.split('-').skip(1).any(|p| RTL_SCRIPTS.contains(&p)) {
        Bidi::Default
    } else {
        Bidi::None
    }
}
