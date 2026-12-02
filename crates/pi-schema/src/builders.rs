//! Port of packages/schema/src/builders.ts at upstream 0b251093e.
//!
//! Schema builders: short functions that return plain JSON Schema objects and carry the type of the values they
//! accept, so `Static<Schema<T>>` is `T`. The objects are ordinary data: they serialize like any JSON value and
//! compile with compile() like any other schema.
//!
//! Deviations:
//! - TypeScript infers a builder's static type from its arguments; Rust can't, so `T` is the Rust type a valid
//!   value deserializes into with serde. Builders of one JSON type give it (`str()` is `Schema<String>`, `arr` of a
//!   `Schema<T>` is `Schema<Vec<T>>`); builders whose type TypeScript computes from several schemas (`obj`, `union`,
//!   `tuple`, `lit`, `one_of`) give `Schema` (`Schema<Value>`), and `unsafe_` (or `Schema::typed`) names the type, as
//!   `recursive` does upstream. `StaticObject` and the type-level `Simplify` are not ported.
//! - Options objects become methods that set one keyword each, in call order: `str({ description, minLength })` is
//!   `str().description(..).min_length(..)`, and `obj(props, { open: true })` is `obj(props).open()`. A keyword set
//!   twice keeps its first position, as an object spread does.
//! - `bigint()` and `bytes()` describe values that never pass through JSON; no `serde_json::Value` is one, so their
//!   bounds are plain numbers and their schemas pass no value.
//! - `unsafe` is `unsafe_` (a Rust keyword).

use std::fmt;
use std::marker::PhantomData;
use std::ops::Deref;

use indexmap::IndexMap;
use serde::Serialize;
use serde_json::{Map, Value, json};

use crate::shared::js_order;

/// A JSON Schema object whose valid values have type `T` (a type-level brand; nothing extra exists at run time).
pub struct Schema<T = Value> {
    value: Value,
    _static: PhantomData<fn() -> T>,
}

impl<T> Schema<T> {
    fn new(value: Value) -> Self {
        Schema {
            value,
            _static: PhantomData,
        }
    }

    /// The JSON Schema.
    pub fn as_value(&self) -> &Value {
        &self.value
    }

    /// The JSON Schema.
    pub fn into_value(self) -> Value {
        self.value
    }

    /// This schema typed as accepting `U`, as `unsafe_` does: nothing checks that its values are `U`.
    pub fn typed<U>(self) -> Schema<U> {
        Schema::new(self.value)
    }

    // Sets one keyword: a new one goes last, an existing one keeps its place (an object spread's order).
    fn set(mut self, key: &str, value: Value) -> Self {
        if let Value::Object(map) = &mut self.value {
            map.insert(key.to_string(), value);
        }
        self
    }
}

impl<T> Clone for Schema<T> {
    fn clone(&self) -> Self {
        Schema::new(self.value.clone())
    }
}

impl<T> fmt::Debug for Schema<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.value.fmt(f)
    }
}

impl<T, U> PartialEq<Schema<U>> for Schema<T> {
    fn eq(&self, other: &Schema<U>) -> bool {
        self.value == other.value
    }
}

impl<T> PartialEq<Value> for Schema<T> {
    fn eq(&self, other: &Value) -> bool {
        self.value == *other
    }
}

impl<T> Deref for Schema<T> {
    type Target = Value;

    fn deref(&self) -> &Value {
        &self.value
    }
}

impl<T> From<Schema<T>> for Value {
    fn from(schema: Schema<T>) -> Value {
        schema.value
    }
}

impl<T> Serialize for Schema<T> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.value.serialize(serializer)
    }
}

/// What a schema's static type is: `T` for a `Schema<T>`.
pub trait HasStatic {
    type Static;
}

impl<T> HasStatic for Schema<T> {
    type Static = T;
}

/// A plain schema object the builders did not make has no recorded type (upstream's `unknown`): its values are JSON
/// values.
impl HasStatic for Value {
    type Static = Value;
}

/// The type of the values `S` accepts: the type a builder recorded.
///
/// Upstream also reads TypeBox's static types (`TypeBoxStatic`); a TypeBox schema in Rust is a JSON value, whose
/// values are `serde_json::Value`.
pub type Static<S> = <S as HasStatic>::Static;

/// Annotations every builder accepts: they describe the schema and never change what it accepts.
impl<T> Schema<T> {
    pub fn title(self, title: impl Into<String>) -> Self {
        self.set("title", Value::String(title.into()))
    }

    pub fn description(self, description: impl Into<String>) -> Self {
        self.set("description", Value::String(description.into()))
    }

    pub fn examples(self, examples: impl IntoIterator<Item = T>) -> Self
    where
        T: Serialize,
    {
        let examples = examples.into_iter().map(|x| to_value(&x)).collect();
        self.set("examples", Value::Array(examples))
    }

    pub fn deprecated(self, deprecated: bool) -> Self {
        self.set("deprecated", Value::Bool(deprecated))
    }

    /// A default value, an annotation for tools and forms; validation never inserts it.
    pub fn default(self, value: T) -> Self
    where
        T: Serialize,
    {
        self.set("default", to_value(&value))
    }
}

fn to_value<T: Serialize>(value: &T) -> Value {
    serde_json::to_value(value).expect("an annotation value is JSON")
}

fn number(n: f64) -> Value {
    json!(n_or_int(n))
}

// A whole number as an integer, as JavaScript writes 1 (not 1.0).
fn n_or_int(n: f64) -> serde_json::Number {
    if n.fract() == 0.0 && n.abs() < 9.007_199_254_740_992e15 {
        serde_json::Number::from(n as i64)
    } else {
        serde_json::Number::from_f64(n).unwrap_or_else(|| serde_json::Number::from(0))
    }
}

/// Length bounds of a string, an array or bytes.
impl<T> Schema<T> {
    pub fn min_length(self, n: impl Into<f64>) -> Self {
        self.set("minLength", number(n.into()))
    }

    pub fn max_length(self, n: impl Into<f64>) -> Self {
        self.set("maxLength", number(n.into()))
    }
}

/// A string's pattern and format.
impl Schema<String> {
    pub fn pattern(self, pattern: impl Into<String>) -> Self {
        self.set("pattern", Value::String(pattern.into()))
    }

    pub fn format(self, format: impl Into<String>) -> Self {
        self.set("format", Value::String(format.into()))
    }
}

/// A string, with optional length bounds (in code points), pattern and format.
pub fn str() -> Schema<String> {
    Schema::new(json!({ "type": "string" }))
}

/// Bounds of a number (and of a bigint: TypeBox's `Type.BigInt` options, `BigintBounds` upstream).
impl<T> Schema<T> {
    pub fn minimum(self, n: impl Into<f64>) -> Self {
        self.set("minimum", number(n.into()))
    }

    pub fn maximum(self, n: impl Into<f64>) -> Self {
        self.set("maximum", number(n.into()))
    }

    pub fn exclusive_minimum(self, n: impl Into<f64>) -> Self {
        self.set("exclusiveMinimum", number(n.into()))
    }

    pub fn exclusive_maximum(self, n: impl Into<f64>) -> Self {
        self.set("exclusiveMaximum", number(n.into()))
    }

    pub fn multiple_of(self, n: impl Into<f64>) -> Self {
        self.set("multipleOf", number(n.into()))
    }
}

/// A number within optional bounds.
pub fn num() -> Schema<f64> {
    Schema::new(json!({ "type": "number" }))
}

/// An integer within optional bounds.
pub fn int() -> Schema<f64> {
    Schema::new(json!({ "type": "integer" }))
}

/// A bigint within optional bounds (`{ type: "bigint" }`, as TypeBox's `Type.BigInt`): an extension of JSON Schema
/// for values that never pass through JSON, such as 64-bit integers a Parquet reader decodes.
pub fn bigint() -> Schema<i128> {
    Schema::new(json!({ "type": "bigint" }))
}

/// A boolean.
pub fn bool() -> Schema<bool> {
    Schema::new(json!({ "type": "boolean" }))
}

/// `null`.
pub fn nul() -> Schema<()> {
    Schema::new(json!({ "type": "null" }))
}

/// Any value.
pub fn unknown() -> Schema<Value> {
    Schema::new(Value::Object(Map::new()))
}

/// Exactly `value` (a string, number, boolean or null).
pub fn lit(value: impl Into<Value>) -> Schema {
    Schema::new(json!({ "const": value.into() }))
}

/// One of the given values.
pub fn one_of<V: Into<Value>>(values: impl IntoIterator<Item = V>) -> Schema {
    let values: Vec<Value> = values.into_iter().map(Into::into).collect();
    Schema::new(json!({ "enum": values }))
}

/// Any of the given schemas. A union of objects tagged by a `lit()` property (`{ kind: lit("text"), ... }`) is
/// checked by the tag: only the branch it selects runs, and its errors are the ones reported.
pub fn union(schemas: impl IntoIterator<Item = Value>) -> Schema {
    let schemas: Vec<Value> = schemas.into_iter().collect();
    Schema::new(json!({ "anyOf": schemas }))
}

/// `schema` or `null`.
pub fn nullable<T>(schema: Schema<T>) -> Schema<Option<T>> {
    Schema::new(json!({ "anyOf": [schema.value, { "type": "null" }] }))
}

/// An array's length bounds and unique items.
impl<T> Schema<Vec<T>> {
    pub fn min_items(self, n: impl Into<f64>) -> Self {
        self.set("minItems", number(n.into()))
    }

    pub fn max_items(self, n: impl Into<f64>) -> Self {
        self.set("maxItems", number(n.into()))
    }

    pub fn unique_items(self, unique: bool) -> Self {
        self.set("uniqueItems", Value::Bool(unique))
    }
}

/// An array of `items`, with optional length bounds and unique items.
pub fn arr<T>(items: Schema<T>) -> Schema<Vec<T>> {
    Schema::new(json!({ "type": "array", "items": items.value }))
}

/// A fixed-length array whose items match `items` in order.
pub fn tuple(items: impl IntoIterator<Item = Value>) -> Schema {
    let items: Vec<Value> = items.into_iter().collect();
    let n = items.len();
    Schema::new(json!({ "type": "array", "prefixItems": items, "items": false, "minItems": n }))
}

/// An object with string keys and values of `value` (a record).
pub fn map<T>(value: Schema<T>) -> Schema<IndexMap<String, T>> {
    Schema::new(json!({ "type": "object", "additionalProperties": value.value }))
}

/// `schema` typed as accepting `T`, for values the builders cannot express (a type checked elsewhere, a schema from
/// another system). The schema is returned as it is: nothing checks that its values are `T`. Upstream's default
/// argument `{}` is `unsafe_::<T>(json!({}))`.
pub fn unsafe_<T>(schema: impl Into<Value>) -> Schema<T> {
    Schema::new(schema.into())
}

/// A schema that contains itself, as a tree's children are trees: `build` receives a reference to the schema it
/// returns. `T` is given: `recursive::<Tree>("Tree", |tree| obj([...("children", arr(tree).into())]))`. `id` becomes
/// the schema's `$id` and the target of the reference, so it must be unique among the recursive schemas within one
/// schema.
///
/// The counterpart of TypeBox's `Type.Cyclic` + `Type.Ref`, with other JSON: an `$id` on the schema instead of
/// `$defs` and a root `$ref`. It validates the same values.
pub fn recursive<T, U>(id: &str, build: impl FnOnce(Schema<T>) -> Schema<U>) -> Schema<T> {
    let built = build(Schema::new(json!({ "$ref": id })));
    Schema::new(built.value).set("$id", Value::String(id.to_string()))
}

/// A Uint8Array with optional length bounds (an extension of JSON Schema for values that never pass through JSON).
pub fn bytes() -> Schema<Vec<u8>> {
    Schema::new(json!({ "type": "bytes" }))
}

/// An optional property of obj(): `obj([("name", opt(str()).into())])` may omit `name`.
#[derive(Clone, Debug)]
pub struct Optional<S = Schema> {
    pub schema: S,
}

impl<S> Optional<S> {
    pub fn new(schema: S) -> Self {
        Optional { schema }
    }
}

/// Marks an obj() property as optional.
pub fn opt<S>(schema: S) -> Optional<S> {
    Optional::new(schema)
}

/// A property of obj(): a schema, or an opt() schema.
#[derive(Clone, Debug, PartialEq)]
pub enum Property {
    Required(Value),
    Optional(Value),
}

impl<T> From<Schema<T>> for Property {
    fn from(schema: Schema<T>) -> Self {
        Property::Required(schema.value)
    }
}

impl<T> From<Optional<Schema<T>>> for Property {
    fn from(optional: Optional<Schema<T>>) -> Self {
        Property::Optional(optional.schema.value)
    }
}

/// The properties of obj(): a schema or an opt() schema per name.
pub type Properties = Vec<(String, Property)>;

/// A closed object: the given properties (required unless opt()) and no others. `.open()` allows other properties,
/// as tool schemas from other systems often do.
pub fn obj<K: Into<String>>(properties: impl IntoIterator<Item = (K, Property)>) -> Schema {
    let mut props = Map::new();
    let mut required: Vec<Value> = Vec::new();
    // `Object.entries` order: an object literal holds its index keys first.
    let mut properties: Vec<(String, Property)> = properties
        .into_iter()
        .map(|(name, property)| (name.into(), property))
        .collect();
    js_order(&mut properties);
    for (name, property) in properties {
        match property {
            Property::Optional(schema) => {
                props.insert(name, schema);
            }
            Property::Required(schema) => {
                props.insert(name.clone(), schema);
                required.push(Value::String(name));
            }
        }
    }
    let mut object = Map::new();
    object.insert("type".to_string(), json!("object"));
    object.insert("properties".to_string(), Value::Object(props));
    if !required.is_empty() {
        object.insert("required".to_string(), Value::Array(required));
    }
    object.insert("additionalProperties".to_string(), Value::Bool(false));
    Schema::new(Value::Object(object))
}

impl<T> Schema<T> {
    /// obj()'s `open: true`: allows properties besides the declared ones (drops `additionalProperties: false`).
    pub fn open(mut self) -> Self {
        if let Value::Object(map) = &mut self.value
            && map.get("additionalProperties") == Some(&Value::Bool(false))
        {
            map.shift_remove("additionalProperties");
        }
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn options_keep_call_order() {
        let schema = str().description("d").min_length(1.0);
        assert_eq!(
            pi_js::stringify(&schema),
            r#"{"type":"string","description":"d","minLength":1}"#
        );
    }

    #[test]
    fn obj_lists_index_keys_first_as_an_object_literal_does() {
        let schema = obj([
            ("b", str().into()),
            ("1", num().into()),
            ("0", bool().into()),
        ]);
        assert_eq!(
            schema.get("required"),
            Some(&json!(["0", "1", "b"])),
            "{}",
            pi_js::stringify(&schema)
        );
    }
}
