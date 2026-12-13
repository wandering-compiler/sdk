//! CLDR plural rules, compiled by the Go runtime's generator
//! (`go/lib/mf2/internal/genplurals`) from the CLDR release w17 pins;
//! `plurals.gen.json` is that package's own copy.

use std::{collections::HashMap, sync::OnceLock};

use serde_json::Value as Json;

use super::decimal::{Decimal, divmod_small};

struct Relation {
    operand: String,
    modulo: u64,
    negated: bool,
    ranges: Vec<(u64, u64)>,
}

struct Rule {
    category: String,
    when: Vec<Vec<Relation>>,
}

struct Plurals {
    cldr: String,
    cardinal: HashMap<String, Vec<Rule>>,
    ordinal: HashMap<String, Vec<Rule>>,
}

fn plurals() -> &'static Plurals {
    static P: OnceLock<Plurals> = OnceLock::new();
    P.get_or_init(|| {
        let raw: Json = serde_json::from_str(include_str!("plurals.gen.json"))
            .expect("mf2: plurals.gen.json is the generator's JSON");
        Plurals {
            cldr: raw["cldr"].as_str().unwrap_or_default().to_string(),
            cardinal: table(&raw["cardinal"]),
            ordinal: table(&raw["ordinal"]),
        }
    })
}

// Keyed by lowercase tag: lookup lowercases (as the Go runtime does).
fn table(t: &Json) -> HashMap<String, Vec<Rule>> {
    let mut out = HashMap::new();
    for (tag, rules) in t.as_object().into_iter().flatten() {
        let rules = rules
            .as_array()
            .into_iter()
            .flatten()
            .map(|r| Rule {
                category: r["c"].as_str().unwrap_or_default().to_string(),
                when: r["w"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .map(|and| {
                        and.as_array()
                            .into_iter()
                            .flatten()
                            .map(|rel| Relation {
                                operand: rel["o"].as_str().unwrap_or_default().to_string(),
                                modulo: rel["m"].as_u64().unwrap_or(0),
                                negated: rel["x"].as_bool().unwrap_or(false),
                                ranges: rel["r"]
                                    .as_array()
                                    .into_iter()
                                    .flatten()
                                    .map(|p| {
                                        (p[0].as_u64().unwrap_or(0), p[1].as_u64().unwrap_or(0))
                                    })
                                    .collect(),
                            })
                            .collect()
                    })
                    .collect(),
            })
            .collect();
        out.insert(tag.to_lowercase(), rules);
    }
    out
}

/// The CLDR release the rules come from.
pub fn cldr_version() -> &'static str {
    &plurals().cldr
}

fn lookup<'a>(table: &'a HashMap<String, Vec<Rule>>, locale: &str) -> &'a [Rule] {
    let mut tag = locale.replace('_', "-").to_lowercase();
    while !tag.is_empty() {
        if let Some(r) = table.get(&tag) {
            return r;
        }
        match tag.rfind('-') {
            Some(i) => tag.truncate(i),
            None => break,
        }
    }
    &[]
}

/// An operand: its digits (no leading zeros) and whether it has a
/// fraction (`n` of a non-integer, which matches no range).
fn operand(op: &str, ip: &str, fp: &str) -> (String, bool) {
    let trimmed = fp.trim_end_matches('0');
    let int = |s: &str| {
        let t = s.trim_start_matches('0');
        if t.is_empty() {
            "0".to_string()
        } else {
            t.to_string()
        }
    };
    match op {
        "n" => (int(ip), !trimmed.is_empty()),
        "i" => (int(ip), false),
        "v" => (fp.len().to_string(), false),
        "w" => (trimmed.len().to_string(), false),
        "f" => (int(fp), false),
        "t" => (int(trimmed), false),
        _ => ("0".to_string(), false),
    }
}

fn match_relation(r: &Relation, ip: &str, fp: &str) -> bool {
    let (mut val, frac) = operand(&r.operand, ip, fp);
    if r.modulo != 0 {
        val = divmod_small(&val, r.modulo).1.to_string();
    }
    let mut inside = false;
    if !frac {
        // A value of more than 19 digits is above every range bound.
        let v = if val.len() > 19 {
            None
        } else {
            val.parse::<u64>().ok()
        };
        if let Some(v) = v {
            inside = r.ranges.iter().any(|&(lo, hi)| v >= lo && v <= hi);
        }
    }
    if r.negated { !inside } else { inside }
}

/// The CLDR plural category of a number as formatted.
pub fn plural_category(locale: &str, ordinal: bool, d: &Decimal) -> String {
    let p = plurals();
    let rules = lookup(if ordinal { &p.ordinal } else { &p.cardinal }, locale);
    let (ip, fp) = d.int_frac(d.frac_count());
    for rule in rules {
        for and in &rule.when {
            if and.iter().all(|rel| match_relation(rel, &ip, &fp)) {
                return rule.category.clone();
            }
        }
    }
    "other".to_string()
}
