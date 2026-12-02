//! The JavaScript values `YAML.parse` returns. Not an upstream file.
//!
//! `toJS` builds plain JavaScript values: `null`, booleans, numbers, strings, arrays and objects, and for explicit
//! yaml-1.1 tags a `Date` (`!!timestamp`), a `Buffer` (`!!binary`), a `Set` (`!!set`), a `Map` (`!!omap`) and the
//! `Symbol(<<)` of an explicit `!!merge` scalar outside a map key. [`Value`] has one variant for each, so the
//! differential tests can compare them with the oracle. [`Value::to_json`] gives what `JSON.stringify` keeps of a
//! value.
//!
//! Deviations from upstream:
//! - JavaScript returns the same object for every alias of an anchor, so a document can hold one object in several
//!   places and even contain itself (`a: &x [*x]`). Here every alias holds a copy; the alias limit of `toJS` bounds
//!   the copies as it bounds upstream's work. An alias of a collection that is still being built (a cycle) is an
//!   empty collection of its type.

use indexmap::IndexMap;
use serde_json::Map as JsonMap;

#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    Null,
    Bool(bool),
    Number(f64),
    String(String),
    Array(Vec<Value>),
    /// A plain object; own keys in insertion order. JavaScript lists integer-like keys first, which
    /// [`Value::own_keys`] does.
    Object(IndexMap<String, Value>),
    /// A JavaScript `Map` in insertion order.
    Map(Vec<(Value, Value)>),
    /// A JavaScript `Set` in insertion order.
    Set(Vec<Value>),
    /// A `Date` as milliseconds since the epoch; NaN for an invalid date.
    Date(f64),
    /// A Node `Buffer`.
    Buffer(Vec<u8>),
    /// `Symbol(description)`.
    Symbol(String),
}

impl Value {
    /// The own enumerable keys of an object in JavaScript's order: integer-like keys ascending, then the others in
    /// insertion order.
    pub fn own_keys(map: &IndexMap<String, Value>) -> Vec<&String> {
        let mut index_keys: Vec<(u32, &String)> = map
            .keys()
            .filter_map(|key| pi_js::array_index(key).map(|index| (index, key)))
            .collect();
        index_keys.sort_by_key(|(index, _)| *index);
        let mut keys: Vec<&String> = index_keys.into_iter().map(|(_, key)| key).collect();
        keys.extend(map.keys().filter(|key| pi_js::array_index(key).is_none()));
        keys
    }

    /// What `JSON.parse(JSON.stringify(value))` gives, or `None` where `JSON.stringify` leaves the value out
    /// (a symbol).
    pub fn to_json(&self) -> Option<serde_json::Value> {
        crate::with_stack(|| self.to_json_value())
    }

    fn to_json_value(&self) -> Option<serde_json::Value> {
        Some(match self {
            Value::Null => serde_json::Value::Null,
            Value::Bool(b) => serde_json::Value::Bool(*b),
            Value::Number(n) => number_json(*n),
            Value::String(s) => serde_json::Value::String(s.clone()),
            Value::Array(items) => serde_json::Value::Array(
                items
                    .iter()
                    .map(|item| item.to_json().unwrap_or(serde_json::Value::Null))
                    .collect(),
            ),
            Value::Object(map) => {
                let mut out = JsonMap::new();
                for key in Value::own_keys(map) {
                    if let Some(value) = map[key].to_json() {
                        out.insert(key.clone(), value);
                    }
                }
                serde_json::Value::Object(out)
            }
            Value::Map(_) | Value::Set(_) => serde_json::Value::Object(JsonMap::new()),
            Value::Date(ms) => match date_to_iso_string(*ms) {
                Some(iso) => serde_json::Value::String(iso),
                None => serde_json::Value::Null,
            },
            Value::Buffer(bytes) => serde_json::json!({
                "type": "Buffer",
                "data": bytes,
            }),
            Value::Symbol(_) => return None,
        })
    }
}

fn number_json(n: f64) -> serde_json::Value {
    if !n.is_finite() {
        return serde_json::Value::Null;
    }
    if n == n.trunc() && n.abs() < 9_007_199_254_740_992.0 {
        return serde_json::Value::from(n as i64);
    }
    serde_json::Number::from_f64(n).map_or(serde_json::Value::Null, serde_json::Value::Number)
}

/// `Date.prototype.toISOString`, or `None` for an invalid date (where it throws and `toJSON` gives null).
pub fn date_to_iso_string(ms: f64) -> Option<String> {
    if !ms.is_finite() || ms.abs() > 8.64e15 {
        return None;
    }
    let ms = ms as i64;
    let days = ms.div_euclid(86_400_000);
    let rem = ms.rem_euclid(86_400_000);
    let (year, month, day) = civil_from_days(days);
    let (h, m, s, milli) = (
        rem / 3_600_000,
        rem / 60_000 % 60,
        rem / 1000 % 60,
        rem % 1000,
    );
    let year = if (0..=9999).contains(&year) {
        format!("{year:04}")
    } else if year < 0 {
        format!("-{:06}", -year)
    } else {
        format!("+{year:06}")
    };
    Some(format!(
        "{year}-{month:02}-{day:02}T{h:02}:{m:02}:{s:02}.{milli:03}Z"
    ))
}

/// Days since 1970-01-01 to a proleptic Gregorian date (Howard Hinnant's algorithm).
fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    (if m <= 2 { y + 1 } else { y }, m, d)
}

/// Days since 1970-01-01 of a proleptic Gregorian date.
pub fn days_from_civil(y: i64, m: i64, d: i64) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let yoe = y.rem_euclid(400);
    let mp = (m + 9) % 12;
    let doy = (153 * mp + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}
