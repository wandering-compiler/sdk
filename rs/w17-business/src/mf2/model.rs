//! The compiled form of a message: the Unicode MessageFormat 2 data model
//! (`spec/data-model/message.json`), as the w17 build writes it.

use serde_json::Value as Json;

/// An operand or option value: a literal or a variable reference.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Operand {
    Literal(String),
    Variable(String),
}

/// A function annotation and its options, in their written order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FunctionRef {
    pub name: String,
    pub options: Vec<(String, Operand)>,
}

/// A placeholder expression.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Expression {
    pub arg: Option<Operand>,
    pub function: Option<FunctionRef>,
}

/// The kind of a markup placeholder.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MarkupKind {
    Open,
    Standalone,
    Close,
}

/// A markup placeholder (formatted as nothing; its options are still
/// resolved).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Markup {
    pub kind: MarkupKind,
    pub name: String,
    pub options: Vec<(String, Operand)>,
}

/// One part of a pattern.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Part {
    Text(String),
    Expression(Expression),
    Markup(Markup),
}

/// A pattern: text and placeholders.
pub type Pattern = Vec<Part>;

/// A `.input` (`local` false) or `.local` declaration.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Declaration {
    pub local: bool,
    pub name: String,
    pub value: Expression,
}

/// A variant key: a literal or the catch-all `*` (`None`).
pub type Key = Option<String>;

/// A variant of a select message.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Variant {
    pub keys: Vec<Key>,
    pub value: Pattern,
}

/// A compiled message.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Message {
    Pattern {
        declarations: Vec<Declaration>,
        pattern: Pattern,
    },
    Select {
        declarations: Vec<Declaration>,
        selectors: Vec<String>,
        variants: Vec<Variant>,
    },
}

impl Message {
    /// The message's declarations.
    pub fn declarations(&self) -> &[Declaration] {
        match self {
            Message::Pattern { declarations, .. } | Message::Select { declarations, .. } => {
                declarations
            }
        }
    }

    /// Reads a message from its JSON text.
    pub fn parse_json(s: &str) -> Result<Message, String> {
        let v: Json = serde_json::from_str(s).map_err(|e| e.to_string())?;
        Message::from_json(&v)
    }

    /// Reads a message from the data model as JSON.
    pub fn from_json(v: &Json) -> Result<Message, String> {
        let declarations = match v.get("declarations") {
            None | Some(Json::Null) => Vec::new(),
            Some(d) => array(d, "declarations")?
                .iter()
                .map(declaration)
                .collect::<Result<_, _>>()?,
        };
        match str_field(v, "type")? {
            "message" => Ok(Message::Pattern {
                declarations,
                pattern: pattern(v.get("pattern").unwrap_or(&Json::Null))?,
            }),
            "select" => {
                let selectors = array(v.get("selectors").unwrap_or(&Json::Null), "selectors")?
                    .iter()
                    .map(|s| match operand(s)? {
                        Operand::Variable(n) => Ok(n),
                        Operand::Literal(_) => Err("a selector is a variable".to_string()),
                    })
                    .collect::<Result<_, String>>()?;
                let variants = array(v.get("variants").unwrap_or(&Json::Null), "variants")?
                    .iter()
                    .map(|var| {
                        let keys = array(var.get("keys").unwrap_or(&Json::Null), "keys")?
                            .iter()
                            .map(|k| match str_field(k, "type")? {
                                "*" => Ok(None),
                                "literal" => Ok(Some(opt_str(k, "value"))),
                                t => Err(format!("unknown key type {t:?}")),
                            })
                            .collect::<Result<_, String>>()?;
                        Ok(Variant {
                            keys,
                            value: pattern(var.get("value").unwrap_or(&Json::Null))?,
                        })
                    })
                    .collect::<Result<_, String>>()?;
                Ok(Message::Select {
                    declarations,
                    selectors,
                    variants,
                })
            }
            t => Err(format!("unknown message type {t:?}")),
        }
    }
}

fn array<'a>(v: &'a Json, what: &str) -> Result<&'a Vec<Json>, String> {
    v.as_array()
        .ok_or_else(|| format!("{what} is not an array"))
}

fn str_field<'a>(v: &'a Json, k: &str) -> Result<&'a str, String> {
    v.get(k)
        .and_then(Json::as_str)
        .ok_or_else(|| format!("missing {k:?}"))
}

fn opt_str(v: &Json, k: &str) -> String {
    v.get(k)
        .and_then(Json::as_str)
        .unwrap_or_default()
        .to_string()
}

fn declaration(d: &Json) -> Result<Declaration, String> {
    let local = match str_field(d, "type")? {
        "input" => false,
        "local" => true,
        t => return Err(format!("unknown declaration type {t:?}")),
    };
    Ok(Declaration {
        local,
        name: opt_str(d, "name"),
        value: expression(d.get("value").unwrap_or(&Json::Null))?,
    })
}

fn operand(o: &Json) -> Result<Operand, String> {
    match str_field(o, "type")? {
        "literal" => Ok(Operand::Literal(opt_str(o, "value"))),
        "variable" => Ok(Operand::Variable(opt_str(o, "name"))),
        t => Err(format!("unknown operand type {t:?}")),
    }
}

fn options(v: &Json) -> Result<Vec<(String, Operand)>, String> {
    match v.get("options") {
        None | Some(Json::Null) => Ok(Vec::new()),
        Some(Json::Object(m)) => m
            .iter()
            .map(|(k, o)| Ok((k.clone(), operand(o)?)))
            .collect(),
        Some(_) => Err("options is not an object".to_string()),
    }
}

fn expression(e: &Json) -> Result<Expression, String> {
    if str_field(e, "type")? != "expression" {
        return Err("not an expression".to_string());
    }
    let arg = match e.get("arg") {
        None | Some(Json::Null) => None,
        Some(a) => Some(operand(a)?),
    };
    let function = match e.get("function") {
        None | Some(Json::Null) => None,
        Some(f) => Some(FunctionRef {
            name: str_field(f, "name")?.to_string(),
            options: options(f)?,
        }),
    };
    Ok(Expression { arg, function })
}

fn pattern(p: &Json) -> Result<Pattern, String> {
    array(p, "pattern")?
        .iter()
        .map(|part| match part {
            Json::String(s) => Ok(Part::Text(s.clone())),
            _ => match str_field(part, "type")? {
                "expression" => Ok(Part::Expression(expression(part)?)),
                "markup" => Ok(Part::Markup(Markup {
                    kind: match str_field(part, "kind")? {
                        "open" => MarkupKind::Open,
                        "standalone" => MarkupKind::Standalone,
                        "close" => MarkupKind::Close,
                        k => return Err(format!("unknown markup kind {k:?}")),
                    },
                    name: opt_str(part, "name"),
                    options: options(part)?,
                })),
                t => Err(format!("unknown pattern part {t:?}")),
            },
        })
        .collect()
}
