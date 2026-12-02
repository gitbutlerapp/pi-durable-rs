//! Port of packages/chord/src/delta/index.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - Values are [`Json`], a persistent JSON tree whose containers sit behind `Arc` (PLAN.md, section 4,
//!   "Chord delta"). Cloning a value is O(1), and JavaScript identity (`===` on an object) is pointer identity
//!   ([`Json::same`]). Strings are [`pi_js::SharedText`], an append-only buffer that clones share: an append op
//!   extends the newest revision's string in place, as a JavaScript concatenation does not copy its left side, so
//!   streaming text into a document costs time and memory linear in its length (PORTING.md, "Streaming partials").
//!   Upstream re-exports `JsonValue` from `json.ts`; [`Json`] converts from and to that `serde_json::Value`.
//! - Objects are [`JsonObject`], which keeps JavaScript's own-keys order itself: array-index keys first, ascending,
//!   then the other keys in insertion order. A `serde_json::Map` or a plain `IndexMap` keeps insertion order only.
//! - Ops are typed ([`Op`], [`WireOp`]), so a Rust op cannot hold a negative index, a fractional count or a path that
//!   is not an array. Untrusted ops arrive as JSON: [`assert_valid_op`] and [`assert_valid_wire_op`] check them with
//!   upstream's rules and errors and return the typed op. [`apply`] checks what the type leaves open (an empty path
//!   for `s`, `d`, `a`, `t`, reserved segments, a permutation that is no bijection).
//! - Copy on write uses `Arc::make_mut`: a container is copied when anything else holds it, which is what upstream's
//!   `owned` sets track per call. [`apply`] and [`apply_immutable`] therefore share the walk; `apply` mutates
//!   containers only the caller owns, and `apply_immutable` starts from a clone of the target.
//! - `appendCopy` is the capacity reserved when a splice copies a shared array (see `splice_array`).
//! - `ownedSlice` exists to stop V8 sliced strings from keeping their source alive; every Rust slice owns its text.
//! - [`Json`]'s conversions from and to `serde_json::Value` and its equality add stack as a value nests
//!   (`pi_js::depth::grow`), where a recursion past the thread's stack would abort the process.
//! - Errors are [`DeltaError`]: upstream's `TypeError`, [`UnsafePathError`] and [`PathError`], with the same messages.
//! - `UnsafePathError.segment` and `PathError.path` are the offending JSON, since a Rust segment cannot be negative.
//! - A path segment or path id is a `usize`, so one of 2^64 or more (`1e21`) is refused as unsafe or as a bad id, where
//!   JavaScript takes it as an object key or a map key. Counts (a splice's index and remove count, a trim's count)
//!   take any non-negative integer and saturate at `usize::MAX`, which `splice` and `slice` clamp as JavaScript does.
//!   A saturated count is written back as `18446744073709552000` ([`Op::to_json`], [`WireOp::to_json`]), where
//!   upstream writes the number it was given (`1e+21`).

pub mod apply_immutable_trusted;
pub mod diff;
pub mod draft;
pub mod pending;
pub mod revision_validator;
pub mod tracker;

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::sync::Arc;

use indexmap::IndexMap;
use pi_js::SharedText;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

pub use crate::json::TypeError;

// ─── Values ──────────────────────────────────────────────────────────────────

/// The members of a JSON object, in JavaScript's own-keys order (`OrdinaryOwnPropertyKeys`): the array-index keys
/// ([`pi_js::array_index`]) first, ascending, then the other keys in insertion order. An insert puts a new index key
/// in its sorted place among the leading index keys and appends any other new key; replacing a value keeps the key's
/// place, and a removal keeps the order of the rest. So every iteration (`Object.keys`, `entries`, the order the
/// tracker and `diffRevisions` visit members) matches upstream's without sorting at each read.
#[derive(Clone, Default, PartialEq)]
pub struct JsonObject {
    members: IndexMap<String, Json>,
    /// How many leading keys are array indices.
    indices: usize,
}

impl JsonObject {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_capacity(capacity: usize) -> Self {
        Self {
            members: IndexMap::with_capacity(capacity),
            indices: 0,
        }
    }

    pub fn len(&self) -> usize {
        self.members.len()
    }

    pub fn is_empty(&self) -> bool {
        self.members.is_empty()
    }

    pub fn get(&self, key: &str) -> Option<&Json> {
        self.members.get(key)
    }

    pub fn get_mut(&mut self, key: &str) -> Option<&mut Json> {
        self.members.get_mut(key)
    }

    pub fn contains_key(&self, key: &str) -> bool {
        self.members.contains_key(key)
    }

    /// Sets the member as a JavaScript assignment does: an existing key keeps its place, a new key goes where
    /// JavaScript lists it. Returns the value it replaced.
    pub fn insert(&mut self, key: String, value: Json) -> Option<Json> {
        if let Some(slot) = self.members.get_mut(&key) {
            return Some(std::mem::replace(slot, value));
        }
        match pi_js::array_index(&key) {
            Some(index) => {
                let place = self.members.as_slice()[..self.indices]
                    .partition_point(|member, _| pi_js::array_index(member) < Some(index));
                self.members.shift_insert(place, key, value);
                self.indices += 1;
            }
            None => {
                self.members.insert(key, value);
            }
        }
        None
    }

    /// Removes the member as `delete` does, keeping the order of the others.
    pub fn shift_remove(&mut self, key: &str) -> Option<Json> {
        let (place, _, value) = self.members.shift_remove_full(key)?;
        if place < self.indices {
            self.indices -= 1;
        }
        Some(value)
    }

    pub fn iter(&self) -> indexmap::map::Iter<'_, String, Json> {
        self.members.iter()
    }

    pub fn iter_mut(&mut self) -> indexmap::map::IterMut<'_, String, Json> {
        self.members.iter_mut()
    }

    pub fn keys(&self) -> indexmap::map::Keys<'_, String, Json> {
        self.members.keys()
    }

    pub fn values(&self) -> indexmap::map::Values<'_, String, Json> {
        self.members.values()
    }

    pub fn values_mut(&mut self) -> indexmap::map::ValuesMut<'_, String, Json> {
        self.members.values_mut()
    }
}

impl fmt::Debug for JsonObject {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_map().entries(self.members.iter()).finish()
    }
}

impl FromIterator<(String, Json)> for JsonObject {
    fn from_iter<I: IntoIterator<Item = (String, Json)>>(members: I) -> Self {
        let mut object = Self::new();
        object.extend(members);
        object
    }
}

impl Extend<(String, Json)> for JsonObject {
    fn extend<I: IntoIterator<Item = (String, Json)>>(&mut self, members: I) {
        for (key, value) in members {
            self.insert(key, value);
        }
    }
}

impl IntoIterator for JsonObject {
    type Item = (String, Json);
    type IntoIter = indexmap::map::IntoIter<String, Json>;

    fn into_iter(self) -> Self::IntoIter {
        self.members.into_iter()
    }
}

impl<'a> IntoIterator for &'a JsonObject {
    type Item = (&'a String, &'a Json);
    type IntoIter = indexmap::map::Iter<'a, String, Json>;

    fn into_iter(self) -> Self::IntoIter {
        self.members.iter()
    }
}

impl<'a> IntoIterator for &'a mut JsonObject {
    type Item = (&'a String, &'a mut Json);
    type IntoIter = indexmap::map::IterMut<'a, String, Json>;

    fn into_iter(self) -> Self::IntoIter {
        self.members.iter_mut()
    }
}

impl std::ops::Index<&str> for JsonObject {
    type Output = Json;

    fn index(&self, key: &str) -> &Json {
        &self.members[key]
    }
}

/// A JSON value whose containers and strings are shared, so revisions share everything they did not change.
#[derive(Clone, Default)]
pub enum Json {
    #[default]
    Null,
    Bool(bool),
    Number(f64),
    String(SharedText),
    Array(Arc<Vec<Json>>),
    Object(Arc<JsonObject>),
}

static NULL: Json = Json::Null;

impl Json {
    pub fn array(items: Vec<Json>) -> Self {
        Self::Array(Arc::new(items))
    }

    pub fn object(members: JsonObject) -> Self {
        Self::Object(Arc::new(members))
    }

    pub fn is_container(&self) -> bool {
        matches!(self, Self::Array(_) | Self::Object(_))
    }

    pub fn is_null(&self) -> bool {
        matches!(self, Self::Null)
    }

    pub fn as_str(&self) -> Option<&str> {
        match self {
            Self::String(text) => Some(text),
            _ => None,
        }
    }

    pub fn as_f64(&self) -> Option<f64> {
        match self {
            Self::Number(number) => Some(*number),
            _ => None,
        }
    }

    pub fn as_bool(&self) -> Option<bool> {
        match self {
            Self::Bool(value) => Some(*value),
            _ => None,
        }
    }

    pub fn as_array(&self) -> Option<&Vec<Json>> {
        match self {
            Self::Array(items) => Some(items),
            _ => None,
        }
    }

    pub fn as_object(&self) -> Option<&JsonObject> {
        match self {
            Self::Object(members) => Some(members),
            _ => None,
        }
    }

    /// The own member or element at `seg`, as `Object.hasOwn` and a property read find it.
    pub fn get(&self, seg: impl Into<Seg>) -> Option<&Json> {
        let seg = seg.into();
        match self {
            Self::Object(members) => members.get(seg.key().as_ref()),
            Self::Array(items) => match seg {
                Seg::Index(index) => items.get(index),
                Seg::Key(key) => array_index(&key).and_then(|index| items.get(index)),
            },
            _ => None,
        }
    }

    /// The value at `path`, if every step exists.
    pub fn at_path(&self, path: &[Seg]) -> Option<&Json> {
        path.iter()
            .try_fold(self, |node, seg| node.get(seg.clone()))
    }

    /// JavaScript's `===`: containers by identity, primitives by value.
    pub fn same(&self, other: &Json) -> bool {
        match (self, other) {
            (Self::Array(left), Self::Array(right)) => Arc::ptr_eq(left, right),
            (Self::Object(left), Self::Object(right)) => Arc::ptr_eq(left, right),
            (Self::Array(_) | Self::Object(_), _) | (_, Self::Array(_) | Self::Object(_)) => false,
            _ => self == other,
        }
    }

    /// The `serde_json::Value` with the same content.
    pub fn to_value(&self) -> serde_json::Value {
        match self {
            Self::Null => serde_json::Value::Null,
            Self::Bool(value) => serde_json::Value::Bool(*value),
            Self::Number(number) => number_value(*number),
            Self::String(text) => serde_json::Value::String(text.to_string()),
            Self::Array(items) => pi_js::depth::grow(|| {
                serde_json::Value::Array(items.iter().map(Json::to_value).collect())
            }),
            Self::Object(members) => pi_js::depth::grow(|| {
                serde_json::Value::Object(
                    members
                        .iter()
                        .map(|(key, value)| (key.clone(), value.to_value()))
                        .collect(),
                )
            }),
        }
    }
}

/// A number as `JSON.stringify` writes it: integers without a fraction, non-finite numbers as `null`.
fn number_value(number: f64) -> serde_json::Value {
    const SAFE: f64 = 9_007_199_254_740_991.0;
    if number.fract() == 0.0 && number.abs() <= SAFE {
        serde_json::Value::from(number as i64)
    } else {
        serde_json::Number::from_f64(number)
            .map_or(serde_json::Value::Null, serde_json::Value::Number)
    }
}

impl PartialEq for Json {
    /// Deep equality as `toEqual` checks it: object member order does not count.
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Null, Self::Null) => true,
            (Self::Bool(left), Self::Bool(right)) => left == right,
            (Self::Number(left), Self::Number(right)) => left == right,
            (Self::String(left), Self::String(right)) => left == right,
            (Self::Array(left), Self::Array(right)) => {
                Arc::ptr_eq(left, right) || pi_js::depth::grow(|| left == right)
            }
            (Self::Object(left), Self::Object(right)) => {
                Arc::ptr_eq(left, right) || pi_js::depth::grow(|| left == right)
            }
            _ => false,
        }
    }
}

impl fmt::Debug for Json {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&pi_js::stringify(&self.to_value()))
    }
}

impl Serialize for Json {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.to_value().serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for Json {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        serde_json::Value::deserialize(deserializer).map(Json::from)
    }
}

impl From<serde_json::Value> for Json {
    fn from(value: serde_json::Value) -> Self {
        match value {
            serde_json::Value::Null => Self::Null,
            serde_json::Value::Bool(value) => Self::Bool(value),
            serde_json::Value::Number(number) => Self::Number(number.as_f64().unwrap_or(f64::NAN)),
            serde_json::Value::String(text) => Self::String(text.into()),
            serde_json::Value::Array(items) => {
                pi_js::depth::grow(|| Self::array(items.into_iter().map(Json::from).collect()))
            }
            serde_json::Value::Object(members) => pi_js::depth::grow(|| {
                Self::object(
                    members
                        .into_iter()
                        .map(|(key, value)| (key, Json::from(value)))
                        .collect(),
                )
            }),
        }
    }
}

impl From<&Json> for serde_json::Value {
    fn from(value: &Json) -> Self {
        value.to_value()
    }
}

impl From<&str> for Json {
    fn from(value: &str) -> Self {
        Self::String(value.into())
    }
}

impl From<String> for Json {
    fn from(value: String) -> Self {
        Self::String(value.into())
    }
}

impl From<f64> for Json {
    fn from(value: f64) -> Self {
        Self::Number(value)
    }
}

impl From<i64> for Json {
    fn from(value: i64) -> Self {
        Self::Number(value as f64)
    }
}

impl From<usize> for Json {
    fn from(value: usize) -> Self {
        Self::Number(value as f64)
    }
}

impl From<bool> for Json {
    fn from(value: bool) -> Self {
        Self::Bool(value)
    }
}

impl From<Vec<Json>> for Json {
    fn from(items: Vec<Json>) -> Self {
        Self::array(items)
    }
}

impl From<JsonObject> for Json {
    fn from(members: JsonObject) -> Self {
        Self::object(members)
    }
}

impl std::ops::Index<&str> for Json {
    type Output = Json;

    /// The member, or `null` when there is none, as `serde_json::Value` indexes.
    fn index(&self, key: &str) -> &Json {
        self.get(key).unwrap_or(&NULL)
    }
}

impl std::ops::Index<usize> for Json {
    type Output = Json;

    fn index(&self, index: usize) -> &Json {
        self.get(index).unwrap_or(&NULL)
    }
}

/// `String(value)` for the values a path segment or an error message can hold.
pub(crate) fn js_string(value: &Json) -> String {
    match value {
        Json::Null => "null".to_owned(),
        Json::Bool(value) => value.to_string(),
        Json::Number(number) => pi_js::number_to_string(*number),
        Json::String(text) => text.to_string(),
        Json::Array(items) => items
            .iter()
            .map(|item| {
                if item.is_null() {
                    String::new()
                } else {
                    js_string(item)
                }
            })
            .collect::<Vec<_>>()
            .join(","),
        Json::Object(_) => "[object Object]".to_owned(),
    }
}

/// The index an array property name spells (`"0"`, `"12"`), as JavaScript's canonical array index.
fn array_index(key: &str) -> Option<usize> {
    pi_js::array_index(key).and_then(|index| usize::try_from(index).ok())
}

/// A JSON number that is a non-negative integer (`Number.isInteger(n) && n >= 0`) below 2^64, where a `usize` holds
/// it exactly. A path segment or path id of 2^64 or more is refused (see the header).
fn non_negative_integer(value: &Json) -> Option<usize> {
    const LIMIT: f64 = 18_446_744_073_709_551_616.0;
    match value {
        Json::Number(number) if number.fract() == 0.0 && *number >= 0.0 && *number < LIMIT => {
            Some(*number as usize)
        }
        _ => None,
    }
}

/// A count (a splice's index and remove count, a trim's count) that is a non-negative integer
/// (`Number.isInteger(n) && n >= 0`). One past `usize::MAX` saturates: `splice` and `slice` clamp it to the length
/// anyway, as JavaScript does.
fn non_negative_count(value: &Json) -> Option<usize> {
    match value {
        Json::Number(number) if number.fract() == 0.0 && *number >= 0.0 => Some(*number as usize),
        _ => None,
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// chord/delta — immutable revision tracking and operations over plain JSON.
//
// Depends on nothing else in the harness. Session storage, the runtime and the
// facet host consume it; keep the arrows pointing that way.
// ─────────────────────────────────────────────────────────────────────────────

/// A path step: an object key or an array index.
#[derive(Clone, PartialEq, Eq, Hash)]
pub enum Seg {
    Key(String),
    Index(usize),
}

impl Seg {
    /// The property name JavaScript uses for this step: `String(index)`, which past 2^53 is the shortest decimal
    /// that reads back as the same number (`2 ** 60` is `"1152921504606847000"`).
    pub fn key(&self) -> std::borrow::Cow<'_, str> {
        const SAFE: usize = 9_007_199_254_740_991;
        match self {
            Self::Key(key) => std::borrow::Cow::Borrowed(key),
            Self::Index(index) if *index > SAFE => {
                std::borrow::Cow::Owned(pi_js::number_to_string(*index as f64))
            }
            Self::Index(index) => std::borrow::Cow::Owned(index.to_string()),
        }
    }

    pub fn to_json(&self) -> Json {
        match self {
            Self::Key(key) => Json::from(key.as_str()),
            Self::Index(index) => Json::from(*index),
        }
    }
}

impl fmt::Debug for Seg {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Key(key) => write!(f, "{key:?}"),
            Self::Index(index) => write!(f, "{index}"),
        }
    }
}

impl From<&str> for Seg {
    fn from(key: &str) -> Self {
        Self::Key(key.to_owned())
    }
}

impl From<String> for Seg {
    fn from(key: String) -> Self {
        Self::Key(key)
    }
}

impl From<usize> for Seg {
    fn from(index: usize) -> Self {
        Self::Index(index)
    }
}

impl From<&Seg> for Seg {
    fn from(seg: &Seg) -> Self {
        seg.clone()
    }
}

/// A path from the root. `s`, `d`, `a` and `t` need a non-empty one; [`apply`] checks it.
pub type Path = Vec<Seg>;

fn path_json(path: &[Seg]) -> Json {
    Json::array(path.iter().map(Seg::to_json).collect())
}

/// A path inline, or an id assigned by the encoder on second use.
#[derive(Clone, PartialEq)]
pub enum PathRef {
    Path(Path),
    Id(usize),
}

impl PathRef {
    fn to_json(&self) -> Json {
        match self {
            Self::Path(path) => path_json(path),
            Self::Id(id) => Json::from(*id),
        }
    }
}

/// Tuples are the form — in memory, on the wire, on disk.
///
/// `r` is the ONLY op that replaces a whole value. `s`/`d`/`a`/`t` cannot target
/// the root. `p` and `m` may, because a tracked value can
/// itself be an array. Operation shape is not canonical: an array may be emptied by either
/// a replacement or a root splice.
///
/// `Op` knows nothing about the path dictionary. Interning, id references and
/// omitted paths live in `WireOp` and exist only between `encode` and `decode`.
#[derive(Clone, PartialEq)]
pub enum Op {
    /// `["r", value]`
    Replace(Json),
    /// `["s", path, value]`
    Set(Path, Json),
    /// `["d", path]`
    Delete(Path),
    /// `["a", path, text]`
    Append(Path, String),
    /// `["t", path, count]`: remove `count` UTF-16 code units from the string's front.
    Trim(Path, usize),
    /// `["p", path, index, remove, items]`
    Splice(Path, usize, usize, Vec<Json>),
    /// `["m", path, permutation]`: reorder an array in place, `new[i] = old[permutation[i]]`.
    Permute(Path, Vec<usize>),
}

impl Op {
    /// The tuple's first element.
    pub fn verb(&self) -> &'static str {
        match self {
            Self::Replace(_) => "r",
            Self::Set(..) => "s",
            Self::Delete(_) => "d",
            Self::Append(..) => "a",
            Self::Trim(..) => "t",
            Self::Splice(..) => "p",
            Self::Permute(..) => "m",
        }
    }

    /// The op's path; `None` for `r`.
    pub fn path(&self) -> Option<&Path> {
        match self {
            Self::Replace(_) => None,
            Self::Set(path, _)
            | Self::Delete(path)
            | Self::Append(path, _)
            | Self::Trim(path, _)
            | Self::Splice(path, ..)
            | Self::Permute(path, _) => Some(path),
        }
    }

    /// The tuple as JSON.
    pub fn to_json(&self) -> Json {
        let verb = Json::from(self.verb());
        Json::array(match self {
            Self::Replace(value) => vec![verb, value.clone()],
            Self::Set(path, value) => vec![verb, path_json(path), value.clone()],
            Self::Delete(path) => vec![verb, path_json(path)],
            Self::Append(path, text) => vec![verb, path_json(path), Json::from(text.as_str())],
            Self::Trim(path, count) => vec![verb, path_json(path), Json::from(*count)],
            Self::Splice(path, index, remove, items) => vec![
                verb,
                path_json(path),
                Json::from(*index),
                Json::from(*remove),
                Json::array(items.clone()),
            ],
            Self::Permute(path, permutation) => {
                vec![verb, path_json(path), permutation_json(permutation)]
            }
        })
    }
}

fn permutation_json(permutation: &[usize]) -> Json {
    Json::array(permutation.iter().map(|index| Json::from(*index)).collect())
}

impl fmt::Debug for Op {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.to_json().fmt(f)
    }
}

impl Serialize for Op {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.to_json().serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for Op {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = Json::deserialize(deserializer)?;
        assert_valid_op(&value).map_err(serde::de::Error::custom)
    }
}

/// What crosses a boundary. Adds two compressions and nothing else:
///
///   `["#", id, path]`    defines an id, emitted on a path's SECOND use
///   a numeric PathRef  references a previously defined id
///   a shortened tuple  reuses the previous op's path; arity disambiguates
///
/// `["r", value]` carries no path, so it encodes to itself — which is why `is_base`
/// works unchanged on either vocabulary. A `None` path is the shortened tuple.
#[derive(Clone, PartialEq)]
pub enum WireOp {
    Replace(Json),
    Set(Option<PathRef>, Json),
    Delete(Option<PathRef>),
    Append(Option<PathRef>, String),
    Trim(Option<PathRef>, usize),
    Splice(Option<PathRef>, usize, usize, Vec<Json>),
    Permute(Option<PathRef>, Vec<usize>),
    Define(usize, Path),
}

impl WireOp {
    pub fn verb(&self) -> &'static str {
        match self {
            Self::Replace(_) => "r",
            Self::Set(..) => "s",
            Self::Delete(_) => "d",
            Self::Append(..) => "a",
            Self::Trim(..) => "t",
            Self::Splice(..) => "p",
            Self::Permute(..) => "m",
            Self::Define(..) => "#",
        }
    }

    /// The tuple as JSON.
    pub fn to_json(&self) -> Json {
        let mut tuple = vec![Json::from(self.verb())];
        let mut reference = |reference: &Option<PathRef>| {
            if let Some(reference) = reference {
                tuple.push(reference.to_json());
            }
        };
        match self {
            Self::Replace(_) | Self::Define(..) => {}
            Self::Set(path, _)
            | Self::Delete(path)
            | Self::Append(path, _)
            | Self::Trim(path, _)
            | Self::Splice(path, ..)
            | Self::Permute(path, _) => reference(path),
        }
        match self {
            Self::Replace(value) | Self::Set(_, value) => tuple.push(value.clone()),
            Self::Delete(_) => {}
            Self::Append(_, text) => tuple.push(Json::from(text.as_str())),
            Self::Trim(_, count) => tuple.push(Json::from(*count)),
            Self::Splice(_, index, remove, items) => {
                tuple.push(Json::from(*index));
                tuple.push(Json::from(*remove));
                tuple.push(Json::array(items.clone()));
            }
            Self::Permute(_, permutation) => tuple.push(permutation_json(permutation)),
            Self::Define(id, path) => {
                tuple.push(Json::from(*id));
                tuple.push(path_json(path));
            }
        }
        Json::array(tuple)
    }
}

impl fmt::Debug for WireOp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.to_json().fmt(f)
    }
}

impl Serialize for WireOp {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.to_json().serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for WireOp {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = Json::deserialize(deserializer)?;
        assert_valid_wire_op(&value).map_err(serde::de::Error::custom)
    }
}

// ─── Classification ──────────────────────────────────────────────────────────

/// An op of either vocabulary, for the classifiers that work on both.
pub trait OpVerb {
    fn op_verb(&self) -> &'static str;
}

impl OpVerb for Op {
    fn op_verb(&self) -> &'static str {
        self.verb()
    }
}

impl OpVerb for WireOp {
    fn op_verb(&self) -> &'static str {
        self.verb()
    }
}

pub fn is_replace(op: &impl OpVerb) -> bool {
    op.op_verb() == "r"
}

/// A batch begins with a replacement. Flush guarantees `r` is at index 0 or absent,
/// so this is exact rather than a heuristic.
pub fn is_base(ops: &[impl OpVerb]) -> bool {
    ops.first().is_some_and(|op| op.op_verb() == "r")
}

/// `op`, made on a value, as the op on that value at `path` inside a larger one: a replacement becomes a set there.
pub fn op_at(path: &[Seg], op: &Op) -> Op {
    let joined = |inner: &Path| -> Path { path.iter().chain(inner).cloned().collect() };
    match op {
        Op::Replace(value) => Op::Set(path.to_vec(), value.clone()),
        Op::Set(inner, value) => Op::Set(joined(inner), value.clone()),
        Op::Delete(inner) => Op::Delete(joined(inner)),
        Op::Append(inner, text) => Op::Append(joined(inner), text.clone()),
        Op::Trim(inner, count) => Op::Trim(joined(inner), *count),
        Op::Splice(inner, index, remove, items) => {
            Op::Splice(joined(inner), *index, *remove, items.clone())
        }
        Op::Permute(inner, permutation) => Op::Permute(joined(inner), permutation.clone()),
    }
}

// ─── Overlap ─────────────────────────────────────────────────────────────────

/// `overlap` with upstream's default `probe` (64) and `maxCandidates` (8).
pub fn overlap(a: &str, b: &str, scan: usize) -> usize {
    overlap_with(a, b, scan, 64, 8)
}

/// Longest suffix of `a` that is a prefix of `b`, in UTF-16 code units. Probes with
/// a search and verifies exact substring equality.
///
/// Always correct: the returned n satisfies a.slice(a.length - n) === b.slice(0, n).
pub fn overlap_with(a: &str, b: &str, scan: usize, probe: usize, max_candidates: usize) -> usize {
    if a.is_empty() || b.is_empty() || scan == 0 {
        return 0;
    }
    let tail = tail_units(a, scan);
    let b_length = pi_js::utf16_len(b);
    let b_units: Vec<u16> = b.encode_utf16().take(tail.len().max(probe)).collect();

    // A probe of length h can only find overlaps of at least h — the head must
    // actually occur in `a`. So try a long head first (few candidates, and it
    // catches the large overlaps a rolling window produces), then fall back to one
    // character, which finds any overlap at the cost of more candidates.
    //
    // Candidates are bounded because repetitive output — a build log, or any run of
    // one character — makes a long head match at thousands of positions. Giving up
    // returns 0, which emits a set: larger, never wrong.
    for h in [probe.min(b_length), 1] {
        let head = &b_units[..h];
        let mut tried = 0;
        let mut from = 0;
        while let Some(k) = index_of(&tail, head, from) {
            tried += 1;
            if tried > max_candidates {
                break;
            }
            let n = tail.len() - k;
            if n <= b_length && tail[k..] == b_units[..n] {
                return n;
            }
            from = k + 1;
        }
        if h == 1 {
            break;
        }
    }
    0
}

/// The last `count` UTF-16 code units of `text` (all of it when shorter).
fn tail_units(text: &str, count: usize) -> Vec<u16> {
    let mut units = Vec::new();
    for c in text.chars().rev() {
        let mut buffer = [0u16; 2];
        for unit in c.encode_utf16(&mut buffer).iter().rev() {
            if units.len() == count {
                units.reverse();
                return units;
            }
            units.push(*unit);
        }
    }
    units.reverse();
    units
}

/// `haystack.indexOf(needle, from)` over code units.
fn index_of(haystack: &[u16], needle: &[u16], from: usize) -> Option<usize> {
    if needle.is_empty() {
        return (from <= haystack.len()).then_some(from);
    }
    if needle.len() > haystack.len() {
        return None;
    }
    (from..=haystack.len() - needle.len())
        .find(|&start| haystack[start..start + needle.len()] == *needle)
}

/// `text.slice(start, end)` in UTF-16 code units, as a string of its own. Upstream copies the slice so that V8 does
/// not keep the whole source string alive through it; every Rust slice owns its text already.
pub fn owned_slice(text: &str, start: usize, end: Option<usize>) -> String {
    // Past isize::MAX an offset is past the end of any string; the cast would make it negative.
    let offset = |offset: usize| offset.min(isize::MAX as usize) as isize;
    pi_js::utf16_slice(text, offset(start), end.map(offset))
}

// ─── Immutable revision tracking ─────────────────────────────────────────────

pub use diff::diff_revisions;
pub use draft::Draft;
pub use tracker::{Change, Prepared, Tracker, TrackerError, append_text, track};

// ─── Pending ops of a slow consumer ──────────────────────────────────────────

// early: needed by chord-watch, which ported pending.ts ahead of task chord-delta-pending.
pub use pending::{PendingOps, PendingTake};

// ─── Path safety ─────────────────────────────────────────────────────────────

/// Segments that reach the prototype chain.
///
/// `JSON.parse` is safe on its own — it makes `__proto__` an own property. What is
/// not safe is `parent[key] = value`, which is exactly what an applier does, and
/// paths are data: `["s", ["__proto__", "isAdmin"], true]` pollutes
/// `Object.prototype` for the whole process.
///
/// Ops arrive from a facet, a plugin compartment, or a tool whose details may echo
/// model output, so none of it is trusted input.
pub const RESERVED_SEGMENTS: [&str; 3] = ["__proto__", "constructor", "prototype"];

fn is_reserved(key: &str) -> bool {
    RESERVED_SEGMENTS.contains(&key)
}

#[derive(Clone, PartialEq, thiserror::Error)]
#[error("unsafe path segment: {}", js_string(.segment))]
pub struct UnsafePathError {
    pub segment: Json,
}

impl UnsafePathError {
    fn new(segment: impl Into<SegJson>) -> Self {
        Self {
            segment: segment.into().0,
        }
    }
}

impl fmt::Debug for UnsafePathError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "UnsafePathError({self})")
    }
}

/// A segment as JSON, from a typed segment or from untrusted JSON.
struct SegJson(Json);

impl From<&Seg> for SegJson {
    fn from(seg: &Seg) -> Self {
        Self(seg.to_json())
    }
}

impl From<&Json> for SegJson {
    fn from(value: &Json) -> Self {
        Self(value.clone())
    }
}

impl From<usize> for SegJson {
    fn from(index: usize) -> Self {
        Self(Json::from(index))
    }
}

#[derive(Clone, PartialEq, thiserror::Error)]
#[error("unresolvable path: {}", pi_js::stringify(&.path.to_value()))]
pub struct PathError {
    /// The path, or the path id a decoder could not resolve.
    pub path: Json,
}

impl PathError {
    fn new(path: &[Seg]) -> Self {
        Self {
            path: path_json(path),
        }
    }

    fn id(id: usize) -> Self {
        Self {
            path: Json::from(id),
        }
    }
}

impl fmt::Debug for PathError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "PathError({self})")
    }
}

/// What the delta functions throw.
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub enum DeltaError {
    #[error(transparent)]
    Type(#[from] TypeError),
    #[error(transparent)]
    UnsafePath(#[from] UnsafePathError),
    #[error(transparent)]
    Path(#[from] PathError),
}

impl DeltaError {
    fn type_error(message: impl Into<String>) -> Self {
        Self::Type(TypeError {
            message: message.into(),
        })
    }
}

/// Verb, arity and payload shape for a **decoded** op: paths inline, no `#`, no
/// short forms. Returns the typed op.
///
/// Validating `Op` against the wire grammar would be laxer than the type: a
/// two-element `["s", value]` would pass, and `apply` would then read the value as
/// a path. Each vocabulary gets the validator that matches it.
pub fn assert_valid_op(op: &Json) -> Result<Op, DeltaError> {
    let tuple = match op {
        Json::Array(tuple) if !tuple.is_empty() => tuple,
        _ => return Err(DeltaError::type_error("op is not a tuple")),
    };
    let arity = |expected: usize, message: &str| {
        if tuple.len() == expected {
            Ok(())
        } else {
            Err(DeltaError::type_error(message))
        }
    };
    match tuple[0].as_str() {
        Some("r") => {
            arity(2, "r arity")?;
            Ok(Op::Replace(tuple[1].clone()))
        }
        Some("s") => {
            arity(3, "s arity")?;
            Ok(Op::Set(assert_path_arg(&tuple[1], true)?, tuple[2].clone()))
        }
        Some("d") => {
            arity(2, "d arity")?;
            Ok(Op::Delete(assert_path_arg(&tuple[1], true)?))
        }
        Some("a") => {
            let text = match (tuple.len(), &tuple[tuple.len() - 1]) {
                (3, Json::String(text)) => text.to_string(),
                _ => return Err(DeltaError::type_error("a shape")),
            };
            Ok(Op::Append(assert_path_arg(&tuple[1], true)?, text))
        }
        Some("t") => {
            let count = match tuple.len() {
                3 => non_negative_count(&tuple[2]),
                _ => None,
            };
            let Some(count) = count else {
                return Err(DeltaError::type_error("t shape"));
            };
            Ok(Op::Trim(assert_path_arg(&tuple[1], true)?, count))
        }
        Some("p") => {
            arity(5, "p arity")?;
            let path = assert_path_arg(&tuple[1], false)?;
            let index =
                non_negative_count(&tuple[2]).ok_or_else(|| DeltaError::type_error("p index"))?;
            let remove =
                non_negative_count(&tuple[3]).ok_or_else(|| DeltaError::type_error("p remove"))?;
            let Json::Array(items) = &tuple[4] else {
                return Err(DeltaError::type_error("p items"));
            };
            Ok(Op::Splice(path, index, remove, items.as_ref().clone()))
        }
        Some("m") => {
            arity(3, "m arity")?;
            let path = assert_path_arg(&tuple[1], false)?;
            Ok(Op::Permute(path, assert_permutation(&tuple[2])?))
        }
        // Silently skipping an unknown verb is how a newer producer's op vanishes.
        _ => Err(DeltaError::type_error(format!(
            "unknown op verb: {}",
            js_string(&tuple[0])
        ))),
    }
}

fn assert_path_arg(path: &Json, non_empty: bool) -> Result<Path, DeltaError> {
    let Json::Array(segments) = path else {
        return Err(DeltaError::type_error("path is not an array"));
    };
    if non_empty && segments.is_empty() {
        return Err(DeltaError::type_error("path is empty"));
    }
    safe_path_of_json(segments)
}

fn assert_permutation(value: &Json) -> Result<Vec<usize>, DeltaError> {
    let Json::Array(indices) = value else {
        return Err(DeltaError::type_error("m permutation is not an array"));
    };
    let mut seen = vec![false; indices.len()];
    let mut permutation = Vec::with_capacity(indices.len());
    for index in indices.iter() {
        match non_negative_integer(index) {
            Some(index) if index < indices.len() && !seen[index] => {
                seen[index] = true;
                permutation.push(index);
            }
            _ => return Err(DeltaError::type_error("m permutation is not a bijection")),
        }
    }
    Ok(permutation)
}

/// A typed permutation's bijection check.
fn check_permutation(permutation: &[usize]) -> Result<(), DeltaError> {
    let mut seen = vec![false; permutation.len()];
    for &index in permutation {
        if index >= permutation.len() || seen[index] {
            return Err(DeltaError::type_error("m permutation is not a bijection"));
        }
        seen[index] = true;
    }
    Ok(())
}

/// What `assertValidOp` checks that the `Op` type does not guarantee.
fn check_op(op: &Op) -> Result<(), DeltaError> {
    match op {
        Op::Replace(_) => Ok(()),
        Op::Set(path, _) | Op::Delete(path) | Op::Append(path, _) | Op::Trim(path, _) => {
            if path.is_empty() {
                return Err(DeltaError::type_error("path is empty"));
            }
            assert_safe_path(path)
        }
        Op::Splice(path, ..) => assert_safe_path(path),
        Op::Permute(path, permutation) => {
            assert_safe_path(path)?;
            check_permutation(permutation)
        }
    }
}

/// The same, for the wire grammar: ids and short forms are legal here.
pub fn assert_valid_wire_op(op: &Json) -> Result<WireOp, DeltaError> {
    let tuple = match op {
        Json::Array(tuple) if !tuple.is_empty() => tuple,
        _ => return Err(DeltaError::type_error("op is not a tuple")),
    };
    let ok_ref = |reference: &Json| -> Result<PathRef, DeltaError> {
        if let Json::Number(_) = reference {
            return non_negative_integer(reference)
                .map(PathRef::Id)
                .ok_or_else(|| DeltaError::type_error("bad path id"));
        }
        // A string is not a path. Unchecked, `"a".slice(0, -1)` is `""`, so it
        // resolves to the ROOT and writes there — a path that is not a path, accepted.
        let Json::Array(segments) = reference else {
            return Err(DeltaError::type_error("path is not an array"));
        };
        safe_path_of_json(segments).map(PathRef::Path)
    };
    let length = tuple.len();
    match tuple[0].as_str() {
        Some("r") => {
            if length != 2 {
                return Err(DeltaError::type_error("r arity"));
            }
            Ok(WireOp::Replace(tuple[1].clone()))
        }
        Some("s") => match length {
            3 => Ok(WireOp::Set(Some(ok_ref(&tuple[1])?), tuple[2].clone())),
            2 => Ok(WireOp::Set(None, tuple[1].clone())),
            _ => Err(DeltaError::type_error("s arity")),
        },
        Some("d") => match length {
            2 => Ok(WireOp::Delete(Some(ok_ref(&tuple[1])?))),
            1 => Ok(WireOp::Delete(None)),
            _ => Err(DeltaError::type_error("d arity")),
        },
        Some("a") => match length {
            3 => {
                let reference = ok_ref(&tuple[1])?;
                let text = tuple[2]
                    .as_str()
                    .ok_or_else(|| DeltaError::type_error("a value"))?;
                Ok(WireOp::Append(Some(reference), text.to_owned()))
            }
            2 => {
                let text = tuple[1]
                    .as_str()
                    .ok_or_else(|| DeltaError::type_error("a value"))?;
                Ok(WireOp::Append(None, text.to_owned()))
            }
            _ => Err(DeltaError::type_error("a arity")),
        },
        Some("t") => match length {
            3 => {
                let reference = ok_ref(&tuple[1])?;
                let count = non_negative_count(&tuple[2])
                    .ok_or_else(|| DeltaError::type_error("t count"))?;
                Ok(WireOp::Trim(Some(reference), count))
            }
            2 => {
                let count = non_negative_count(&tuple[1])
                    .ok_or_else(|| DeltaError::type_error("t count"))?;
                Ok(WireOp::Trim(None, count))
            }
            _ => Err(DeltaError::type_error("t arity")),
        },
        Some("p") => {
            let (index, remove, items) = match length {
                5 => (&tuple[2], &tuple[3], &tuple[4]),
                4 => (&tuple[1], &tuple[2], &tuple[3]),
                _ => return Err(DeltaError::type_error("p arity")),
            };
            let reference = if length == 5 {
                Some(ok_ref(&tuple[1])?)
            } else {
                None
            };
            let index =
                non_negative_count(index).ok_or_else(|| DeltaError::type_error("p index"))?;
            let remove =
                non_negative_count(remove).ok_or_else(|| DeltaError::type_error("p remove"))?;
            let Json::Array(items) = items else {
                return Err(DeltaError::type_error("p items"));
            };
            Ok(WireOp::Splice(
                reference,
                index,
                remove,
                items.as_ref().clone(),
            ))
        }
        Some("m") => {
            let reference = match length {
                3 => Some(ok_ref(&tuple[1])?),
                2 => None,
                _ => return Err(DeltaError::type_error("m arity")),
            };
            Ok(WireOp::Permute(
                reference,
                assert_permutation(&tuple[length - 1])?,
            ))
        }
        Some("#") => {
            let id = match (
                length,
                tuple.get(1).and_then(non_negative_integer),
                tuple.get(2),
            ) {
                (3, Some(id), Some(Json::Array(_))) => id,
                _ => return Err(DeltaError::type_error("# shape")),
            };
            let Json::Array(segments) = &tuple[2] else {
                unreachable!("checked above");
            };
            Ok(WireOp::Define(id, safe_path_of_json(segments)?))
        }
        // Silently skipping an unknown verb is how a newer producer's op vanishes.
        _ => Err(DeltaError::type_error(format!(
            "unknown op verb: {}",
            js_string(&tuple[0])
        ))),
    }
}

/// `assertSafePath` over untrusted JSON segments, returning the typed path.
fn safe_path_of_json(segments: &[Json]) -> Result<Path, DeltaError> {
    segments
        .iter()
        .map(|seg| match seg {
            Json::String(key) if is_reserved(key) => Err(UnsafePathError::new(seg).into()),
            Json::String(key) => Ok(Seg::Key(key.to_string())),
            _ => non_negative_integer(seg)
                .map(Seg::Index)
                .ok_or_else(|| UnsafePathError::new(seg).into()),
        })
        .collect()
}

pub fn assert_safe_path(path: &[Seg]) -> Result<(), DeltaError> {
    for seg in path {
        if let Seg::Key(key) = seg
            && is_reserved(key)
        {
            return Err(UnsafePathError::new(seg).into());
        }
    }
    Ok(())
}

/// An index may address an existing element or append exactly one past the end.
///
/// This is not an arbitrary cap — it is what keeps the value a `JsonValue`. A
/// sparse array does not survive a JSON round trip: holes serialise to `null` and
/// return as real properties, so `arr[7] = x` on a length-3 array already produces
/// state a replica cannot match. Rejecting the write is more honest than silently
/// diverging.
///
/// It also removes the denial of service it would otherwise permit:
/// `["s", ["xs", 4294967290], 1]` allocates a 4.29-billion-entry array from one op.
fn assert_index_in_range(parent: &[Json], index: usize) -> Result<(), DeltaError> {
    if index > parent.len() {
        return Err(UnsafePathError::new(index).into());
    }
    Ok(())
}

// ─── Applier ─────────────────────────────────────────────────────────────────

/// Apply ops to a value the caller owns. Returns the value, because `r` replaces it
/// outright. Containers nothing else holds are changed in place; shared ones are copied first.
/// `undefined` is `Json::Null`.
///
/// Takes decoded ops. Path ids and omitted paths are a wire concern — run
/// `decode` first if the ops came from a boundary.
pub fn apply(target: Json, ops: &[Op]) -> Result<Json, DeltaError> {
    apply_ops(target, ops)
}

fn apply_ops(mut root: Json, ops: &[Op]) -> Result<Json, DeltaError> {
    for op in ops {
        check_op(op)?;
        apply_op(&mut root, op)?;
    }
    Ok(root)
}

/// One checked op on `root`, copying each shared container on its path.
fn apply_op(root: &mut Json, op: &Op) -> Result<(), DeltaError> {
    let path = match op {
        // Adopted, not copied: the value shares the payload's containers.
        Op::Replace(value) => {
            *root = value.clone();
            return Ok(());
        }
        Op::Set(path, _) | Op::Delete(path) | Op::Append(path, _) | Op::Trim(path, _) => path,
        Op::Splice(path, index, remove, items) => {
            if !path.is_empty() {
                resolve(root, path)?;
            }
            let Json::Array(array) = walk_mut(root, path) else {
                return Err(PathError::new(path).into());
            };
            splice_array(array, *index, *remove, items);
            return Ok(());
        }
        Op::Permute(path, permutation) => {
            if !path.is_empty() {
                resolve(root, path)?;
            }
            match walk_mut(root, path) {
                Json::Array(array) if array.len() == permutation.len() => {
                    let previous = array.as_ref().clone();
                    let array = Arc::make_mut(array);
                    for (index, &from) in permutation.iter().enumerate() {
                        array[index] = previous[from].clone();
                    }
                    return Ok(());
                }
                _ => return Err(PathError::new(path).into()),
            }
        }
    };

    // s/d/a/t can never target the root — check_op rejected an empty path.
    let (key, parent_path) = path.split_last().expect("checked non-empty");
    resolve(root, parent_path)?;
    match walk_mut(root, parent_path) {
        Json::Array(parent) => {
            let Seg::Index(index) = key else {
                return Err(UnsafePathError::new(key).into());
            };
            let index = *index;
            assert_index_in_range(parent, index)?;
            let read = |parent: &Vec<Json>| parent.get(index).cloned();
            match op {
                Op::Set(_, value) => write_index(Arc::make_mut(parent), index, value.clone()),
                Op::Delete(_) => {
                    if index >= parent.len() {
                        return Err(PathError::new(path).into());
                    }
                    Arc::make_mut(parent).remove(index);
                }
                Op::Append(_, text) => {
                    let Some(Json::String(mut current)) = read(parent) else {
                        return Err(PathError::new(path).into());
                    };
                    current.push_str(text);
                    write_index(Arc::make_mut(parent), index, Json::String(current));
                }
                Op::Trim(_, count) => {
                    let Some(Json::String(current)) = read(parent) else {
                        return Err(PathError::new(path).into());
                    };
                    write_index(
                        Arc::make_mut(parent),
                        index,
                        Json::from(owned_slice(&current, *count, None)),
                    );
                }
                _ => unreachable!("handled above"),
            }
        }
        Json::Object(parent) => {
            let key = key.key();
            let read = |parent: &JsonObject| parent.get(key.as_ref()).cloned();
            match op {
                Op::Set(_, value) => {
                    Arc::make_mut(parent).insert(key.into_owned(), value.clone());
                }
                // Copied even when the key is missing, as upstream's `applyImmutable` copies every container on the
                // parent path before it deletes: the result never shares the parent with the target.
                Op::Delete(_) => {
                    Arc::make_mut(parent).shift_remove(key.as_ref());
                }
                Op::Append(_, text) => {
                    let Some(Json::String(mut current)) = read(parent) else {
                        return Err(PathError::new(path).into());
                    };
                    current.push_str(text);
                    Arc::make_mut(parent).insert(key.into_owned(), Json::String(current));
                }
                Op::Trim(_, count) => {
                    let Some(Json::String(current)) = read(parent) else {
                        return Err(PathError::new(path).into());
                    };
                    let trimmed = owned_slice(&current, *count, None);
                    Arc::make_mut(parent).insert(key.into_owned(), Json::from(trimmed));
                }
                _ => unreachable!("handled above"),
            }
        }
        _ => unreachable!("resolve checked the parent is a container"),
    }
    Ok(())
}

fn write_index(parent: &mut Vec<Json>, index: usize, value: Json) {
    if index == parent.len() {
        parent.push(value);
    } else {
        parent[index] = value;
    }
}

/// `Array.prototype.splice(index, remove, ...items)` on a shared array. An array something else holds is copied into
/// one allocation sized for the result, so an append copies once instead of copying and then growing (upstream's
/// `appendCopy`).
fn splice_array(array: &mut Arc<Vec<Json>>, index: usize, remove: usize, items: &[Json]) {
    let length = array.len();
    let start = index.min(length);
    let end = start.saturating_add(remove).min(length);
    if Arc::get_mut(array).is_none() {
        let mut copy = Vec::with_capacity(length - (end - start) + items.len());
        copy.extend_from_slice(&array[..start]);
        copy.extend_from_slice(items);
        copy.extend_from_slice(&array[end..]);
        *array = Arc::new(copy);
        return;
    }
    Arc::make_mut(array).splice(start..end, items.iter().cloned());
}

/// Apply one decoded operation batch without changing the previous immutable value.
pub fn apply_immutable(target: &Json, ops: &[Op]) -> Result<Json, DeltaError> {
    apply_immutable_batches(target, [ops])
}

/// Apply decoded operation batches as one final-result-only replay.
///
/// Containers copied for an earlier batch may be changed while applying a later
/// batch, so this exposes no intermediate revisions. Iteration stops at the first error.
pub fn apply_immutable_batches<I>(target: &Json, batches: I) -> Result<Json, DeltaError>
where
    I: IntoIterator,
    I::Item: AsRef<[Op]>,
{
    let mut root = target.clone();
    for ops in batches {
        for op in ops.as_ref() {
            check_op(op)?;
            let copied = match op {
                Op::Replace(value) => {
                    root = value.clone();
                    continue;
                }
                Op::Splice(path, ..) | Op::Permute(path, _) => &path[..],
                Op::Set(path, _) | Op::Delete(path) | Op::Append(path, _) | Op::Trim(path, _) => {
                    &path[..path.len() - 1]
                }
            };
            check_copy_containers(&root, copied)?;
            apply_op(&mut root, op)?;
        }
    }
    Ok(root)
}

/// The checks upstream's `copyContainers` makes while it copies the containers on `path`. The copies themselves happen
/// in `apply_op`, through `Arc::make_mut`.
fn check_copy_containers(root: &Json, path: &[Seg]) -> Result<(), DeltaError> {
    if !root.is_container() {
        return Err(PathError::new(path).into());
    }
    let mut destination = root;
    for seg in path {
        let Some(child) = own(destination, seg) else {
            return Err(PathError::new(path).into());
        };
        if matches!(destination, Json::Array(_)) && matches!(seg, Seg::Key(_)) {
            return Err(UnsafePathError::new(seg).into());
        }
        if !child.is_container() {
            return Err(PathError::new(path).into());
        }
        destination = child;
    }
    Ok(())
}

/// `Object.hasOwn(container, seg)` and the property it finds. An array owns its indices below its length and `length`;
/// `length` reads as no value here, since no path may walk through it.
fn own<'a>(container: &'a Json, seg: &Seg) -> Option<&'a Json> {
    match (container, seg) {
        (Json::Array(_), Seg::Key(key)) if key == "length" => Some(&NULL),
        _ => container.get(seg),
    }
}

fn resolve_value<'a>(root: &'a Json, path: &[Seg]) -> Result<&'a Json, DeltaError> {
    let mut node = root;
    for seg in path {
        if !node.is_container() {
            return Err(PathError::new(path).into());
        }
        if matches!(node, Json::Array(_)) && matches!(seg, Seg::Key(_)) {
            return Err(UnsafePathError::new(seg).into());
        }
        // Own properties only: a walk must not escape the value.
        node = node.get(seg).ok_or_else(|| PathError::new(path))?;
    }
    Ok(node)
}

fn resolve<'a>(root: &'a Json, path: &[Seg]) -> Result<&'a Json, DeltaError> {
    let node = resolve_value(root, path)?;
    if !node.is_container() {
        return Err(PathError::new(path).into());
    }
    Ok(node)
}

/// The node at `path`, which `resolve_value` found, made unique along the way.
fn walk_mut<'a>(root: &'a mut Json, path: &[Seg]) -> &'a mut Json {
    let mut node = root;
    for seg in path {
        node = match node {
            Json::Array(items) => {
                let Seg::Index(index) = seg else {
                    unreachable!("resolve_value checked the segment")
                };
                &mut Arc::make_mut(items)[*index]
            }
            Json::Object(members) => Arc::make_mut(members)
                .get_mut(seg.key().as_ref())
                .expect("resolve_value checked the member"),
            _ => unreachable!("resolve_value checked the container"),
        };
    }
    node
}

// ─── Codec ───────────────────────────────────────────────────────────────────
//
// Path interning and arity omission live between the tracker and a boundary;
// `Op` and `apply` know nothing about them.
//
// Consecutive batches of one encoder may be concatenated into one batch (links
// coalesce waiting state this way): only path ids span batches, and every batch
// starts with an explicit path.
//
// ONE PAIR PER INDEPENDENT STATE STREAM. Every decoder must observe exactly the
// batches encoded by its matching encoder, beginning with that state's base.
// Sharing a transport connection does not make separately hydrated states one
// stream.

/// Intern on SECOND use. A definition costs more than the path it replaces, so
/// interning on first use loses on the many paths written exactly once.
#[derive(Debug, Default)]
pub struct Encoder {
    seen: HashSet<Path>,
    ids: HashMap<Path, usize>,
    next_id: usize,
}

pub fn encoder() -> Encoder {
    Encoder::default()
}

impl Encoder {
    pub fn encode(&mut self, ops: &[Op]) -> Vec<WireOp> {
        // Arity omission is scoped to a batch. Letting it span batches would make
        // a batch's first op depend on the previous batch's last one, so a reader
        // that skips or reorders a batch decodes into the wrong path. Ids are the
        // only cross-batch state, and the dictionary makes those explicit.
        let mut previous: Option<&Path> = None; // last path in THIS batch
        let mut out = Vec::new();
        for op in ops {
            let Some(path) = op.path() else {
                out.push(WireOp::Replace(match op {
                    Op::Replace(value) => value.clone(),
                    _ => unreachable!("only r has no path"),
                }));
                // A base batch is a RECOVERY POINT: a reader replays from the last one
                // with a fresh decoder. So everything after it must be self-contained.
                // Keeping ids across a replacement emits references to definitions the
                // reader never saw — recovery fails with an unresolvable path id.
                self.seen.clear();
                self.ids.clear();
                self.next_id = 0;
                previous = None;
                continue;
            };

            // Same path as the previous op: drop the ref entirely.
            if previous == Some(path) {
                out.push(wire_op(op, None));
                continue;
            }

            let reference = if let Some(&existing) = self.ids.get(path) {
                PathRef::Id(existing)
            } else if self.seen.contains(path) {
                let id = self.next_id;
                self.next_id += 1;
                self.ids.insert(path.clone(), id);
                out.push(WireOp::Define(id, path.clone())); // second use: define, then reference
                PathRef::Id(id)
            } else {
                self.seen.insert(path.clone()); // first use: inline
                PathRef::Path(path.clone())
            };
            out.push(wire_op(op, Some(reference)));
            previous = Some(path);
        }
        out
    }
}

fn wire_op(op: &Op, reference: Option<PathRef>) -> WireOp {
    match op {
        Op::Replace(value) => WireOp::Replace(value.clone()),
        Op::Set(_, value) => WireOp::Set(reference, value.clone()),
        Op::Delete(_) => WireOp::Delete(reference),
        Op::Append(_, text) => WireOp::Append(reference, text.clone()),
        Op::Trim(_, count) => WireOp::Trim(reference, *count),
        Op::Splice(_, index, remove, items) => {
            WireOp::Splice(reference, *index, *remove, items.clone())
        }
        Op::Permute(_, permutation) => WireOp::Permute(reference, permutation.clone()),
    }
}

#[derive(Debug, Default)]
pub struct Decoder {
    paths: HashMap<usize, Path>,
}

pub fn decoder() -> Decoder {
    Decoder::default()
}

impl Decoder {
    /// Ops as received: each is validated (`assert_valid_wire_op`) before use.
    pub fn decode(&mut self, wire: &[Json]) -> Result<Vec<Op>, DeltaError> {
        let mut previous: Option<Path> = None; // scoped to the batch, as in encode
        let mut out = Vec::new();
        for op in wire {
            let op = assert_valid_wire_op(op)?;
            self.decode_op(&op, &mut previous, &mut out)?;
        }
        Ok(out)
    }

    /// Typed wire ops, as an in-process encoder made them.
    pub fn decode_wire(&mut self, wire: &[WireOp]) -> Result<Vec<Op>, DeltaError> {
        let mut previous: Option<Path> = None;
        let mut out = Vec::new();
        for op in wire {
            self.decode_op(op, &mut previous, &mut out)?;
        }
        Ok(out)
    }

    fn decode_op(
        &mut self,
        op: &WireOp,
        previous: &mut Option<Path>,
        out: &mut Vec<Op>,
    ) -> Result<(), DeltaError> {
        {
            let reference = match op {
                WireOp::Define(id, path) => {
                    assert_safe_path(path)?;
                    self.paths.insert(*id, path.clone());
                    return Ok(());
                }
                WireOp::Replace(value) => {
                    out.push(Op::Replace(value.clone()));
                    self.paths.clear();
                    *previous = None;
                    return Ok(());
                }
                WireOp::Set(reference, _)
                | WireOp::Delete(reference)
                | WireOp::Append(reference, _)
                | WireOp::Trim(reference, _)
                | WireOp::Splice(reference, ..)
                | WireOp::Permute(reference, _) => reference,
            };

            // Arity tells us whether a ref is present: the short forms omit it.
            let path = match reference {
                None => previous.clone().ok_or_else(|| PathError::new(&[]))?,
                Some(PathRef::Id(id)) => self
                    .paths
                    .get(id)
                    .cloned()
                    .ok_or_else(|| PathError::id(*id))?,
                Some(PathRef::Path(path)) => {
                    assert_safe_path(path)?;
                    path.clone()
                }
            };
            if reference.is_some() {
                *previous = Some(path.clone());
            }

            if !matches!(op, WireOp::Splice(..) | WireOp::Permute(..)) && path.is_empty() {
                return Err(PathError::new(&path).into());
            }
            out.push(match op {
                WireOp::Set(_, value) => Op::Set(path, value.clone()),
                WireOp::Delete(_) => Op::Delete(path),
                WireOp::Append(_, text) => Op::Append(path, text.clone()),
                WireOp::Trim(_, count) => Op::Trim(path, *count),
                WireOp::Splice(_, index, remove, items) => {
                    Op::Splice(path, *index, *remove, items.clone())
                }
                WireOp::Permute(_, permutation) => {
                    check_permutation(permutation)?;
                    Op::Permute(path, permutation.clone())
                }
                WireOp::Replace(_) | WireOp::Define(..) => unreachable!("handled above"),
            });
        }
        Ok(())
    }
}
