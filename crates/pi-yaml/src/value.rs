//! The JavaScript values `YAML.parse` returns. Not an upstream file.
//!
//! `toJS` builds plain JavaScript values: `null`, booleans, numbers, strings, arrays and objects, and for explicit
//! yaml-1.1 tags a `Date` (`!!timestamp`), a `Buffer` (`!!binary`), a `Set` (`!!set`), a `Map` (`!!omap`) and the
//! `Symbol(<<)` of an explicit `!!merge` scalar outside a map key.
//!
//! JavaScript objects have identity: `toJS` returns the same object for every alias of an anchor, so a document can
//! hold one object in many places at no cost, and an alias inside its own anchor (`a: &x [*x]`) makes a cyclic
//! value. Here every object lives in a [`Heap`] and a [`Value`] refers to it by [`ObjectId`], so an alias costs one
//! id, as a reference costs JavaScript, cycles need no reference counting, and `SameValueZero` on objects compares
//! ids, as JavaScript compares identities. [`Parsed`] is a value with the heap it lives in.
//!
//! Strings are copied where JavaScript shares them: by an alias of a scalar, which counts against `maxAliasCount` (a
//! scalar's alias count is 1, so at most 100 copies per anchor), and by a merge, which converts the pairs of its
//! source again, as upstream does.

use indexmap::IndexMap;
use serde_json::Map as JsonMap;

/// A JavaScript value: a primitive, or a reference to an object in a [`Heap`].
#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    Null,
    Bool(bool),
    Number(f64),
    String(String),
    /// `Symbol(description)`. Each `!!merge` scalar makes its own symbol; no caller compares two.
    Symbol(String),
    Object(ObjectId),
}

/// An object's index in its [`Heap`]: its identity.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ObjectId(usize);

/// A JavaScript object of a type `YAML.parse` makes.
#[derive(Debug, Clone, PartialEq)]
pub enum Object {
    Array(Vec<Value>),
    /// A plain object; own keys in insertion order. JavaScript lists integer-like keys first, which
    /// [`own_keys`] does.
    Plain(IndexMap<String, Value>),
    /// A JavaScript `Map` in insertion order.
    Map(Vec<(Value, Value)>),
    /// A JavaScript `Set` in insertion order.
    Set(Vec<Value>),
    /// A `Date` as milliseconds since the epoch; NaN for an invalid date.
    Date(f64),
    /// A Node `Buffer`.
    Buffer(Vec<u8>),
}

/// The objects of one parse.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Heap {
    objects: Vec<Object>,
}

impl Heap {
    pub fn alloc(&mut self, object: Object) -> ObjectId {
        self.objects.push(object);
        ObjectId(self.objects.len() - 1)
    }

    pub fn get(&self, id: ObjectId) -> &Object {
        &self.objects[id.0]
    }

    pub fn get_mut(&mut self, id: ObjectId) -> &mut Object {
        &mut self.objects[id.0]
    }

    /// How many objects the heap holds.
    pub fn len(&self) -> usize {
        self.objects.len()
    }

    pub fn is_empty(&self) -> bool {
        self.objects.is_empty()
    }
}

/// What `YAML.parse` returned: a value and the objects it refers to.
#[derive(Debug, Clone, PartialEq)]
pub struct Parsed {
    pub heap: Heap,
    pub value: Value,
}

/// The result of reading a property, `value[key]`.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Property<'a> {
    Undefined,
    Value(&'a Value),
    /// A string the property computes, such as `Symbol.prototype.description`.
    String(&'a str),
}

impl<'a> Property<'a> {
    /// The string, where `typeof value === "string"`.
    pub fn as_str(&self) -> Option<&'a str> {
        match *self {
            Property::Value(Value::String(s)) => Some(s),
            Property::String(s) => Some(s),
            _ => None,
        }
    }

    /// `value === true`.
    pub fn is_true(&self) -> bool {
        matches!(self, Property::Value(Value::Bool(true)))
    }
}

impl PartialEq<&str> for Property<'_> {
    fn eq(&self, other: &&str) -> bool {
        self.as_str() == Some(*other)
    }
}

impl Parsed {
    /// `value[key]` for the properties callers read: an own property of a plain object, and the `description` of a
    /// symbol. Every other property reads as undefined: arrays, strings, `Map`, `Set`, `Date` and `Buffer` values
    /// have no own or inherited property that is not an index, `length`, a method or a typed array accessor.
    pub fn get(&self, key: &str) -> Property<'_> {
        match &self.value {
            Value::Object(id) => match self.heap.get(*id) {
                Object::Plain(map) => map.get(key).map_or(Property::Undefined, Property::Value),
                _ => Property::Undefined,
            },
            Value::Symbol(description) if key == "description" => Property::String(description),
            _ => Property::Undefined,
        }
    }

    /// Vitest's `toEqual(expected)` against a JSON value: plain objects and arrays compare member by member, and
    /// `Map`, `Set`, `Date`, `Buffer` and symbols equal no JSON value. It walks no further than `expected`, so a
    /// cyclic value compares in time linear in `expected`.
    pub fn equals_json(&self, expected: &serde_json::Value) -> bool {
        equals_json(&self.heap, &self.value, expected)
    }

    /// What `JSON.parse(JSON.stringify(value))` gives: `Ok(None)` where `JSON.stringify` gives undefined (a symbol),
    /// and `JSON.stringify`'s `TypeError` message for a cyclic value. It copies every shared object at every place
    /// it appears, as `JSON.stringify` does, so it is for tests and small values.
    pub fn to_json(&self) -> Result<Option<serde_json::Value>, String> {
        to_json(&self.heap, &self.value)
    }
}

fn equals_json(heap: &Heap, value: &Value, expected: &serde_json::Value) -> bool {
    use serde_json::Value as Json;
    crate::with_stack(|| match (value, expected) {
        (Value::Null, Json::Null) => true,
        (Value::Bool(a), Json::Bool(b)) => a == b,
        (Value::Number(a), Json::Number(b)) => b.as_f64() == Some(*a),
        (Value::String(a), Json::String(b)) => a == b,
        (Value::Object(id), expected) => match (heap.get(*id), expected) {
            (Object::Array(items), Json::Array(expected)) => {
                items.len() == expected.len()
                    && items
                        .iter()
                        .zip(expected)
                        .all(|(item, expected)| equals_json(heap, item, expected))
            }
            (Object::Plain(map), Json::Object(expected)) => {
                map.len() == expected.len()
                    && expected.iter().all(|(key, expected)| {
                        map.get(key)
                            .is_some_and(|value| equals_json(heap, value, expected))
                    })
            }
            _ => false,
        },
        _ => false,
    })
}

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

/// [`Parsed::to_json`] of a value in `heap`.
pub fn to_json(heap: &Heap, value: &Value) -> Result<Option<serde_json::Value>, String> {
    let mut path = Vec::new();
    to_json_value(heap, value, &mut path)
}

fn to_json_value(
    heap: &Heap,
    value: &Value,
    path: &mut Vec<ObjectId>,
) -> Result<Option<serde_json::Value>, String> {
    crate::with_stack(|| {
        Ok(Some(match value {
            Value::Null => serde_json::Value::Null,
            Value::Bool(b) => serde_json::Value::Bool(*b),
            Value::Number(n) => number_json(*n),
            Value::String(s) => serde_json::Value::String(s.clone()),
            Value::Symbol(_) => return Ok(None),
            Value::Object(id) => {
                if path.contains(id) {
                    return Err("Converting circular structure to JSON".to_owned());
                }
                path.push(*id);
                let json = object_to_json(heap, heap.get(*id), path);
                path.pop();
                json?
            }
        }))
    })
}

fn object_to_json(
    heap: &Heap,
    object: &Object,
    path: &mut Vec<ObjectId>,
) -> Result<serde_json::Value, String> {
    Ok(match object {
        Object::Array(items) => {
            let mut out = Vec::with_capacity(items.len());
            for item in items {
                out.push(to_json_value(heap, item, path)?.unwrap_or(serde_json::Value::Null));
            }
            serde_json::Value::Array(out)
        }
        Object::Plain(map) => {
            let mut out = JsonMap::new();
            for key in own_keys(map) {
                if let Some(value) = to_json_value(heap, &map[key], path)? {
                    out.insert(key.clone(), value);
                }
            }
            serde_json::Value::Object(out)
        }
        Object::Map(_) | Object::Set(_) => serde_json::Value::Object(JsonMap::new()),
        Object::Date(ms) => match date_to_iso_string(*ms) {
            Some(iso) => serde_json::Value::String(iso),
            None => serde_json::Value::Null,
        },
        Object::Buffer(bytes) => serde_json::json!({
            "type": "Buffer",
            "data": bytes,
        }),
    })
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
