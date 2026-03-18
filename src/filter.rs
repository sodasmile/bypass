/// Evaluates a set of rules against a decoded Avro record represented as a
/// `serde_json::Value`.
///
/// Field paths use dot-notation (`"user.profile.status"`).
/// Single-key JSON objects that originate from Avro union encoding
/// (`{"string": "value"}`) are automatically unwrapped so callers use plain
/// field names without needing to know the union discriminator.
use anyhow::{bail, Result};
use regex::Regex;
use serde_json::Value;

use crate::config::{FilterMode, FilterRule};

pub struct Engine {
    rules: Vec<CompiledRule>,
    mode: FilterMode,
}

struct CompiledRule {
    path: Vec<String>,
    op: Op,
}

enum Op {
    Eq(String),
    Ne(String),
    Gt(f64),
    Gte(f64),
    Lt(f64),
    Lte(f64),
    Contains(String),
    NotContains(String),
    Prefix(String),
    Suffix(String),
    Regex(Regex),
    Exists,
    NotExists,
}

impl Engine {
    pub fn new(rules: Vec<FilterRule>, mode: FilterMode) -> Result<Self> {
        let mut compiled = Vec::with_capacity(rules.len());
        for r in rules {
            let op = match r.op.as_str() {
                "eq" => Op::Eq(r.value),
                "ne" => Op::Ne(r.value),
                "gt" => Op::Gt(
                    r.value
                        .parse()
                        .map_err(|_| anyhow::anyhow!("rule [field={} op=gt]: value must be numeric, got {:?}", r.field, r.value))?,
                ),
                "gte" => Op::Gte(
                    r.value
                        .parse()
                        .map_err(|_| anyhow::anyhow!("rule [field={} op=gte]: value must be numeric, got {:?}", r.field, r.value))?,
                ),
                "lt" => Op::Lt(
                    r.value
                        .parse()
                        .map_err(|_| anyhow::anyhow!("rule [field={} op=lt]: value must be numeric, got {:?}", r.field, r.value))?,
                ),
                "lte" => Op::Lte(
                    r.value
                        .parse()
                        .map_err(|_| anyhow::anyhow!("rule [field={} op=lte]: value must be numeric, got {:?}", r.field, r.value))?,
                ),
                "contains" => Op::Contains(r.value),
                "not_contains" => Op::NotContains(r.value),
                "prefix" => Op::Prefix(r.value),
                "suffix" => Op::Suffix(r.value),
                "regex" => Op::Regex(
                    Regex::new(&r.value)
                        .map_err(|e| anyhow::anyhow!("rule [field={} op=regex]: {e}", r.field))?,
                ),
                "exists" => Op::Exists,
                "not_exists" => Op::NotExists,
                v => bail!("rule [field={}]: unknown op {:?}", r.field, v),
            };
            compiled.push(CompiledRule {
                path: r.field.split('.').map(|s| s.to_string()).collect(),
                op,
            });
        }
        Ok(Engine {
            rules: compiled,
            mode,
        })
    }

    /// Returns true when the record should be forwarded.
    /// With no rules every message passes.
    pub fn matches(&self, record: &Value) -> bool {
        if self.rules.is_empty() {
            return true;
        }
        for rule in &self.rules {
            let hit = rule.evaluate(record);
            match self.mode {
                FilterMode::Or if hit => return true,
                FilterMode::And if !hit => return false,
                _ => {}
            }
        }
        // AND: all rules passed. OR: no rule matched.
        matches!(self.mode, FilterMode::And)
    }
}

impl CompiledRule {
    fn evaluate(&self, record: &Value) -> bool {
        let raw = walk_path(record, &self.path);
        let val = raw.map(unwrap_union);

        match &self.op {
            Op::Exists => !is_absent(val),
            Op::NotExists => is_absent(val),
            op => {
                let s = stringify(val);
                match op {
                    Op::Eq(v) => s == *v,
                    Op::Ne(v) => s != *v,
                    Op::Contains(v) => s.contains(v.as_str()),
                    Op::NotContains(v) => !s.contains(v.as_str()),
                    Op::Prefix(v) => s.starts_with(v.as_str()),
                    Op::Suffix(v) => s.ends_with(v.as_str()),
                    Op::Regex(rx) => rx.is_match(&s),
                    Op::Gt(n) => to_f64(val).map_or(false, |v| v > *n),
                    Op::Gte(n) => to_f64(val).map_or(false, |v| v >= *n),
                    Op::Lt(n) => to_f64(val).map_or(false, |v| v < *n),
                    Op::Lte(n) => to_f64(val).map_or(false, |v| v <= *n),
                    // Exists / NotExists handled above.
                    _ => unreachable!(),
                }
            }
        }
    }
}

/// Traverses nested objects following dot-split path segments.
fn walk_path<'a>(record: &'a Value, path: &[String]) -> Option<&'a Value> {
    let mut cur = record;
    for key in path {
        match cur {
            Value::Object(map) => cur = map.get(key.as_str())?,
            _ => return None,
        }
    }
    Some(cur)
}

/// Strips Avro union discriminators produced by the Avro→JSON serde layer.
///
/// Avro encodes a union value as `{"typeName": actualValue}` (a single-key
/// object); we unwrap it so filter rules can reference plain field names
/// regardless of nullability.
fn unwrap_union(v: &Value) -> &Value {
    if let Value::Object(map) = v {
        if map.len() == 1 {
            if let Some(inner) = map.values().next() {
                return inner;
            }
        }
    }
    v
}

/// A value is "absent" (does not exist) when the path was not found or the
/// resolved value is JSON null.  This matches the Go behaviour where both
/// missing keys and Avro null values yield `nil`.
fn is_absent(val: Option<&Value>) -> bool {
    val.map_or(true, |v| v.is_null())
}

fn stringify(val: Option<&Value>) -> String {
    match val {
        None | Some(Value::Null) => String::new(),
        Some(Value::String(s)) => s.clone(),
        Some(Value::Bool(b)) => b.to_string(),
        Some(Value::Number(n)) => n.to_string(),
        Some(v) => v.to_string(),
    }
}

fn to_f64(val: Option<&Value>) -> Option<f64> {
    match val? {
        Value::Number(n) => n.as_f64(),
        Value::String(s) => s.parse().ok(),
        _ => None,
    }
}
