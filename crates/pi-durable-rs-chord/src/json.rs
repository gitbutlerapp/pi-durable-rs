//! - `JsonValue` is `serde_json::Value`, with key order as JavaScript keeps it (the workspace enables
//!   `preserve_order`). JSON text comes from `pi_durable_rs_js::stringify`.
//! - `copyJson` and `isJsonValue` take `unknown`. Rust takes any `Serialize` value and copies what it serializes to,
//!   with TypeScript chord's rules on what serde can express: a non-finite number is rejected, `None` is `undefined`
//!   (rejected, or left out of an object with `omitUndefinedProperties`; `skip_serializing_if` fields never appear),
//!   `()` and unit structs are `null`, bytes are a typed array (not a plain object or array), and a map key that is no
//!   string, character, integer, finite number or boolean is a symbol key. Cycles, prototypes, property descriptors,
//!   sparse arrays' extra keys and symbols do not exist in a serialized Rust value, so the checks for them have nothing
//!   to check. `isJsonValue` checks with the same rules as `copyJson` without `omitUndefinedProperties`, as TypeScript
//!   chord's `check` does.
//! - The thrown `TypeError` is [`TypeError`], with TypeScript chord's message text. `copy_json` fails with
//!   [`CopyJsonError`], which is that `TypeError` or the `RangeError` V8 throws when TypeScript chord's recursive
//!   `copy` runs out of stack (`pi_durable_rs_js::StackOverflow`): Rust refuses a value nested more than `pi_durable_rs_js::MAX_DEPTH` levels
//!   deep with it, before serde's recursion would abort the process. `is_json_value` is false for such a value, where
//!   TypeScript chord's `check` throws the RangeError; callers that must tell the two apart run `copy_json`.
//! - Rust serializes a type itself, so there is no `JsonRepresentation<T>`. A copy is a new `serde_json::Value`, so
//!   there is no `DATA_DESCRIPTOR` or `defineData`.

use serde::Serialize;
use serde::ser::{self, Impossible};
use serde_json::{Map, Number};

pub type JsonValue = serde_json::Value;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CopyJsonOptions {
    /// Omit undefined object properties while preserving strict array semantics.
    pub omit_undefined_properties: bool,
}

/// The `TypeError` TypeScript chord throws for a value that is not strict JSON.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{message}")]
pub struct TypeError {
    pub message: String,
}

impl TypeError {
    fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }
}

/// What `copyJson` throws: the `TypeError` for a value that is not strict JSON, or V8's `RangeError` ("Maximum call
/// stack size exceeded") for one nested more than `pi_durable_rs_js::MAX_DEPTH` levels deep.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum CopyJsonError {
    #[error(transparent)]
    Type(#[from] TypeError),
    #[error(transparent)]
    StackOverflow(#[from] pi_durable_rs_js::StackOverflow),
}

impl CopyJsonError {
    /// The error as an abort reason holding the `TypeError` or `StackOverflow` itself, so callers that downcast the
    /// reason find the error TypeScript chord throws.
    pub fn into_abort_reason(self) -> pi_durable_rs_js::AbortReason {
        match self {
            Self::Type(error) => pi_durable_rs_js::AbortReason::error(error),
            Self::StackOverflow(error) => pi_durable_rs_js::AbortReason::error(error),
        }
    }
}

/// Copy a value into an alias-free strict-JSON tree owned by the caller.
pub fn copy_json<T: Serialize + ?Sized>(
    value: &T,
    options: Option<CopyJsonOptions>,
) -> Result<JsonValue, CopyJsonError> {
    copy(
        value,
        options.is_some_and(|options| options.omit_undefined_properties),
    )
}

const NON_FINITE: &str = "Value contains a non-finite number and is not strict JSON";
const UNDEFINED: &str = "Value contains a non-JSON undefined; expected strict JSON";
const NOT_PLAIN: &str = "Value must contain strict JSON plain objects or arrays";
const SYMBOL_KEY: &str = "Value contains a symbol key and is not strict JSON";

fn copy<T: Serialize + ?Sized>(
    value: &T,
    omit_undefined_properties: bool,
) -> Result<JsonValue, CopyJsonError> {
    value
        .serialize(Copier {
            omit_undefined_properties,
            depth: 0,
        })
        .map_err(Failure::into_error)
}

/// Why a copy failed. `Undefined` is kept apart until the object property holding it decides whether to omit it.
#[derive(Debug)]
enum Failure {
    Undefined,
    Type(TypeError),
    StackOverflow,
}

impl Failure {
    fn into_error(self) -> CopyJsonError {
        match self {
            Self::Undefined => CopyJsonError::Type(TypeError::new(UNDEFINED)),
            Self::Type(error) => CopyJsonError::Type(error),
            Self::StackOverflow => CopyJsonError::StackOverflow(pi_durable_rs_js::StackOverflow),
        }
    }

    /// The failure of an array element or object property: `undefined` there is the `TypeError`.
    fn of_member(self) -> Self {
        match self {
            Self::Undefined => Self::type_error(UNDEFINED),
            failure => failure,
        }
    }

    fn type_error(message: &str) -> Self {
        Self::Type(TypeError::new(message))
    }
}

impl std::fmt::Display for Failure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Undefined => f.write_str(UNDEFINED),
            Self::Type(error) => error.fmt(f),
            Self::StackOverflow => pi_durable_rs_js::StackOverflow.fmt(f),
        }
    }
}

impl std::error::Error for Failure {}

impl ser::Error for Failure {
    /// A `Serialize` impl that fails. One that refuses a value nested too deeply (`pi_durable_rs_js::DropDeep`, pi-ai's tool call
    /// arguments) fails with `pi_durable_rs_js::StackOverflow`, which reaches here only as its message: that is the RangeError
    /// TypeScript chord's recursion throws, so it stays one.
    fn custom<M: std::fmt::Display>(message: M) -> Self {
        let message = message.to_string();
        if message == pi_durable_rs_js::StackOverflow.to_string() {
            return Self::StackOverflow;
        }
        Self::Type(TypeError::new(message))
    }
}

/// TypeScript chord's `copy`, as a serde serializer that builds the copy.
#[derive(Clone, Copy)]
struct Copier {
    omit_undefined_properties: bool,
    /// How many arrays and objects the value being copied sits in.
    depth: usize,
}

impl Copier {
    /// The copier for the members of an array or object. TypeScript chord's `copy` recurses once per level and throws a
    /// `RangeError` when V8's stack runs out; serde's recursion here would abort the process instead, so a value
    /// nested more than `pi_durable_rs_js::MAX_DEPTH` levels deep fails with that error (`pi_durable_rs_js::StackOverflow`).
    fn nested(self) -> Result<Copier, Failure> {
        if self.depth >= pi_durable_rs_js::MAX_DEPTH {
            return Err(Failure::StackOverflow);
        }
        Ok(Copier {
            depth: self.depth + 1,
            ..self
        })
    }

    /// An array element: `undefined` is no element of strict JSON, whatever the options say.
    /// Each member is copied on a stack with room for it (`pi_durable_rs_js::depth::grow`): serde's recursion takes several KiB
    /// per level.
    fn element<T: Serialize + ?Sized>(self, value: &T) -> Result<JsonValue, Failure> {
        pi_durable_rs_js::depth::grow(|| value.serialize(self)).map_err(Failure::of_member)
    }

    /// An object property: `None` when it is `undefined` and the options omit those.
    fn property<T: Serialize + ?Sized>(self, value: &T) -> Result<Option<JsonValue>, Failure> {
        match pi_durable_rs_js::depth::grow(|| value.serialize(self)) {
            Ok(value) => Ok(Some(value)),
            Err(Failure::Undefined) if self.omit_undefined_properties => Ok(None),
            Err(failure) => Err(failure.of_member()),
        }
    }

    fn number(value: f64) -> Result<JsonValue, Failure> {
        Number::from_f64(value)
            .map(JsonValue::Number)
            .ok_or_else(|| Failure::type_error(NON_FINITE))
    }

    fn variant(variant: &str, value: JsonValue) -> JsonValue {
        let mut object = Map::new();
        object.insert(variant.to_owned(), value);
        JsonValue::Object(object)
    }
}

impl ser::Serializer for Copier {
    type Ok = JsonValue;
    type Error = Failure;
    type SerializeSeq = CopyArray;
    type SerializeTuple = CopyArray;
    type SerializeTupleStruct = CopyArray;
    type SerializeTupleVariant = CopyArray;
    type SerializeMap = CopyObject;
    type SerializeStruct = CopyObject;
    type SerializeStructVariant = CopyObject;

    fn serialize_bool(self, value: bool) -> Result<JsonValue, Failure> {
        Ok(JsonValue::Bool(value))
    }

    fn serialize_i8(self, value: i8) -> Result<JsonValue, Failure> {
        self.serialize_i64(i64::from(value))
    }

    fn serialize_i16(self, value: i16) -> Result<JsonValue, Failure> {
        self.serialize_i64(i64::from(value))
    }

    fn serialize_i32(self, value: i32) -> Result<JsonValue, Failure> {
        self.serialize_i64(i64::from(value))
    }

    fn serialize_i64(self, value: i64) -> Result<JsonValue, Failure> {
        Ok(JsonValue::Number(value.into()))
    }

    fn serialize_i128(self, value: i128) -> Result<JsonValue, Failure> {
        match i64::try_from(value) {
            Ok(value) => self.serialize_i64(value),
            // A JavaScript number holds it only approximately, as `Number(value)` does.
            Err(_) => Self::number(value as f64),
        }
    }

    fn serialize_u8(self, value: u8) -> Result<JsonValue, Failure> {
        self.serialize_u64(u64::from(value))
    }

    fn serialize_u16(self, value: u16) -> Result<JsonValue, Failure> {
        self.serialize_u64(u64::from(value))
    }

    fn serialize_u32(self, value: u32) -> Result<JsonValue, Failure> {
        self.serialize_u64(u64::from(value))
    }

    fn serialize_u64(self, value: u64) -> Result<JsonValue, Failure> {
        Ok(JsonValue::Number(value.into()))
    }

    fn serialize_u128(self, value: u128) -> Result<JsonValue, Failure> {
        match u64::try_from(value) {
            Ok(value) => self.serialize_u64(value),
            Err(_) => Self::number(value as f64),
        }
    }

    fn serialize_f32(self, value: f32) -> Result<JsonValue, Failure> {
        Self::number(f64::from(value))
    }

    fn serialize_f64(self, value: f64) -> Result<JsonValue, Failure> {
        Self::number(value)
    }

    fn serialize_char(self, value: char) -> Result<JsonValue, Failure> {
        Ok(JsonValue::String(value.to_string()))
    }

    fn serialize_str(self, value: &str) -> Result<JsonValue, Failure> {
        Ok(JsonValue::String(value.to_owned()))
    }

    /// Bytes are a typed array: an object whose prototype is not `Object.prototype`.
    fn serialize_bytes(self, _value: &[u8]) -> Result<JsonValue, Failure> {
        Err(Failure::type_error(NOT_PLAIN))
    }

    fn serialize_none(self) -> Result<JsonValue, Failure> {
        Err(Failure::Undefined)
    }

    fn serialize_some<T: Serialize + ?Sized>(self, value: &T) -> Result<JsonValue, Failure> {
        value.serialize(self)
    }

    fn serialize_unit(self) -> Result<JsonValue, Failure> {
        Ok(JsonValue::Null)
    }

    fn serialize_unit_struct(self, _name: &'static str) -> Result<JsonValue, Failure> {
        self.serialize_unit()
    }

    fn serialize_unit_variant(
        self,
        _name: &'static str,
        _index: u32,
        variant: &'static str,
    ) -> Result<JsonValue, Failure> {
        self.serialize_str(variant)
    }

    fn serialize_newtype_struct<T: Serialize + ?Sized>(
        self,
        _name: &'static str,
        value: &T,
    ) -> Result<JsonValue, Failure> {
        value.serialize(self)
    }

    fn serialize_newtype_variant<T: Serialize + ?Sized>(
        self,
        _name: &'static str,
        _index: u32,
        variant: &'static str,
        value: &T,
    ) -> Result<JsonValue, Failure> {
        let mut object = Map::new();
        if let Some(value) = self.property(value)? {
            object.insert(variant.to_owned(), value);
        }
        Ok(JsonValue::Object(object))
    }

    fn serialize_seq(self, len: Option<usize>) -> Result<CopyArray, Failure> {
        Ok(CopyArray {
            copy: self.nested()?,
            variant: None,
            items: Vec::with_capacity(len.unwrap_or(0)),
        })
    }

    fn serialize_tuple(self, len: usize) -> Result<CopyArray, Failure> {
        self.serialize_seq(Some(len))
    }

    fn serialize_tuple_struct(self, _name: &'static str, len: usize) -> Result<CopyArray, Failure> {
        self.serialize_seq(Some(len))
    }

    fn serialize_tuple_variant(
        self,
        _name: &'static str,
        _index: u32,
        variant: &'static str,
        len: usize,
    ) -> Result<CopyArray, Failure> {
        Ok(CopyArray {
            copy: self.nested()?,
            variant: Some(variant),
            items: Vec::with_capacity(len),
        })
    }

    fn serialize_map(self, _len: Option<usize>) -> Result<CopyObject, Failure> {
        Ok(CopyObject {
            copy: self.nested()?,
            variant: None,
            object: Map::new(),
            next_key: None,
        })
    }

    fn serialize_struct(self, _name: &'static str, len: usize) -> Result<CopyObject, Failure> {
        self.serialize_map(Some(len))
    }

    fn serialize_struct_variant(
        self,
        _name: &'static str,
        _index: u32,
        variant: &'static str,
        _len: usize,
    ) -> Result<CopyObject, Failure> {
        Ok(CopyObject {
            copy: self.nested()?,
            variant: Some(variant),
            object: Map::new(),
            next_key: None,
        })
    }
}

struct CopyArray {
    copy: Copier,
    variant: Option<&'static str>,
    items: Vec<JsonValue>,
}

impl CopyArray {
    fn push<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), Failure> {
        let value = self.copy.element(value)?;
        self.items.push(value);
        Ok(())
    }

    fn finish(self) -> JsonValue {
        let array = JsonValue::Array(self.items);
        match self.variant {
            None => array,
            Some(variant) => Copier::variant(variant, array),
        }
    }
}

impl ser::SerializeSeq for CopyArray {
    type Ok = JsonValue;
    type Error = Failure;

    fn serialize_element<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), Failure> {
        self.push(value)
    }

    fn end(self) -> Result<JsonValue, Failure> {
        Ok(self.finish())
    }
}

impl ser::SerializeTuple for CopyArray {
    type Ok = JsonValue;
    type Error = Failure;

    fn serialize_element<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), Failure> {
        self.push(value)
    }

    fn end(self) -> Result<JsonValue, Failure> {
        Ok(self.finish())
    }
}

impl ser::SerializeTupleStruct for CopyArray {
    type Ok = JsonValue;
    type Error = Failure;

    fn serialize_field<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), Failure> {
        self.push(value)
    }

    fn end(self) -> Result<JsonValue, Failure> {
        Ok(self.finish())
    }
}

impl ser::SerializeTupleVariant for CopyArray {
    type Ok = JsonValue;
    type Error = Failure;

    fn serialize_field<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), Failure> {
        self.push(value)
    }

    fn end(self) -> Result<JsonValue, Failure> {
        Ok(self.finish())
    }
}

struct CopyObject {
    copy: Copier,
    variant: Option<&'static str>,
    object: Map<String, JsonValue>,
    next_key: Option<String>,
}

impl CopyObject {
    fn insert<T: Serialize + ?Sized>(&mut self, key: String, value: &T) -> Result<(), Failure> {
        if let Some(value) = self.copy.property(value)? {
            self.object.insert(key, value);
        }
        Ok(())
    }

    fn finish(self) -> JsonValue {
        let object = JsonValue::Object(self.object);
        match self.variant {
            None => object,
            Some(variant) => Copier::variant(variant, object),
        }
    }
}

impl ser::SerializeMap for CopyObject {
    type Ok = JsonValue;
    type Error = Failure;

    fn serialize_key<T: Serialize + ?Sized>(&mut self, key: &T) -> Result<(), Failure> {
        self.next_key = Some(key.serialize(PropertyKey)?);
        Ok(())
    }

    fn serialize_value<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), Failure> {
        let key = self
            .next_key
            .take()
            .expect("serde calls serialize_key before serialize_value");
        self.insert(key, value)
    }

    fn end(self) -> Result<JsonValue, Failure> {
        Ok(self.finish())
    }
}

impl ser::SerializeStruct for CopyObject {
    type Ok = JsonValue;
    type Error = Failure;

    fn serialize_field<T: Serialize + ?Sized>(
        &mut self,
        key: &'static str,
        value: &T,
    ) -> Result<(), Failure> {
        self.insert(key.to_owned(), value)
    }

    fn end(self) -> Result<JsonValue, Failure> {
        Ok(self.finish())
    }
}

impl ser::SerializeStructVariant for CopyObject {
    type Ok = JsonValue;
    type Error = Failure;

    fn serialize_field<T: Serialize + ?Sized>(
        &mut self,
        key: &'static str,
        value: &T,
    ) -> Result<(), Failure> {
        self.insert(key.to_owned(), value)
    }

    fn end(self) -> Result<JsonValue, Failure> {
        Ok(self.finish())
    }
}

/// A map key as JavaScript makes a property key of it: strings stay, numbers and booleans become their text. Any
/// other key has no string form, as a symbol key has none.
struct PropertyKey;

impl PropertyKey {
    fn symbol() -> Failure {
        Failure::type_error(SYMBOL_KEY)
    }
}

impl ser::Serializer for PropertyKey {
    type Ok = String;
    type Error = Failure;
    type SerializeSeq = Impossible<String, Failure>;
    type SerializeTuple = Impossible<String, Failure>;
    type SerializeTupleStruct = Impossible<String, Failure>;
    type SerializeTupleVariant = Impossible<String, Failure>;
    type SerializeMap = Impossible<String, Failure>;
    type SerializeStruct = Impossible<String, Failure>;
    type SerializeStructVariant = Impossible<String, Failure>;

    fn serialize_bool(self, value: bool) -> Result<String, Failure> {
        Ok(value.to_string())
    }

    fn serialize_i8(self, value: i8) -> Result<String, Failure> {
        Ok(value.to_string())
    }

    fn serialize_i16(self, value: i16) -> Result<String, Failure> {
        Ok(value.to_string())
    }

    fn serialize_i32(self, value: i32) -> Result<String, Failure> {
        Ok(value.to_string())
    }

    fn serialize_i64(self, value: i64) -> Result<String, Failure> {
        Ok(value.to_string())
    }

    fn serialize_i128(self, value: i128) -> Result<String, Failure> {
        Ok(value.to_string())
    }

    fn serialize_u8(self, value: u8) -> Result<String, Failure> {
        Ok(value.to_string())
    }

    fn serialize_u16(self, value: u16) -> Result<String, Failure> {
        Ok(value.to_string())
    }

    fn serialize_u32(self, value: u32) -> Result<String, Failure> {
        Ok(value.to_string())
    }

    fn serialize_u64(self, value: u64) -> Result<String, Failure> {
        Ok(value.to_string())
    }

    fn serialize_u128(self, value: u128) -> Result<String, Failure> {
        Ok(value.to_string())
    }

    fn serialize_f32(self, value: f32) -> Result<String, Failure> {
        self.serialize_f64(f64::from(value))
    }

    /// `String(value)`, as `{ [1.5]: x }` names its property `"1.5"`.
    fn serialize_f64(self, value: f64) -> Result<String, Failure> {
        Ok(pi_durable_rs_js::number_to_string(value))
    }

    fn serialize_char(self, value: char) -> Result<String, Failure> {
        Ok(value.to_string())
    }

    fn serialize_str(self, value: &str) -> Result<String, Failure> {
        Ok(value.to_owned())
    }

    fn serialize_bytes(self, _value: &[u8]) -> Result<String, Failure> {
        Err(Self::symbol())
    }

    fn serialize_none(self) -> Result<String, Failure> {
        Err(Self::symbol())
    }

    fn serialize_some<T: Serialize + ?Sized>(self, value: &T) -> Result<String, Failure> {
        value.serialize(self)
    }

    fn serialize_unit(self) -> Result<String, Failure> {
        Err(Self::symbol())
    }

    fn serialize_unit_struct(self, _name: &'static str) -> Result<String, Failure> {
        Err(Self::symbol())
    }

    fn serialize_unit_variant(
        self,
        _name: &'static str,
        _index: u32,
        variant: &'static str,
    ) -> Result<String, Failure> {
        Ok(variant.to_owned())
    }

    fn serialize_newtype_struct<T: Serialize + ?Sized>(
        self,
        _name: &'static str,
        value: &T,
    ) -> Result<String, Failure> {
        value.serialize(self)
    }

    fn serialize_newtype_variant<T: Serialize + ?Sized>(
        self,
        _name: &'static str,
        _index: u32,
        _variant: &'static str,
        _value: &T,
    ) -> Result<String, Failure> {
        Err(Self::symbol())
    }

    fn serialize_seq(self, _len: Option<usize>) -> Result<Self::SerializeSeq, Failure> {
        Err(Self::symbol())
    }

    fn serialize_tuple(self, _len: usize) -> Result<Self::SerializeTuple, Failure> {
        Err(Self::symbol())
    }

    fn serialize_tuple_struct(
        self,
        _name: &'static str,
        _len: usize,
    ) -> Result<Self::SerializeTupleStruct, Failure> {
        Err(Self::symbol())
    }

    fn serialize_tuple_variant(
        self,
        _name: &'static str,
        _index: u32,
        _variant: &'static str,
        _len: usize,
    ) -> Result<Self::SerializeTupleVariant, Failure> {
        Err(Self::symbol())
    }

    fn serialize_map(self, _len: Option<usize>) -> Result<Self::SerializeMap, Failure> {
        Err(Self::symbol())
    }

    fn serialize_struct(
        self,
        _name: &'static str,
        _len: usize,
    ) -> Result<Self::SerializeStruct, Failure> {
        Err(Self::symbol())
    }

    fn serialize_struct_variant(
        self,
        _name: &'static str,
        _index: u32,
        _variant: &'static str,
        _len: usize,
    ) -> Result<Self::SerializeStructVariant, Failure> {
        Err(Self::symbol())
    }
}

/// Return whether a value is finite strict JSON with plain objects and no cycles.
pub fn is_json_value<T: Serialize + ?Sized>(value: &T) -> bool {
    check(value)
}

/// TypeScript chord's `check` applies `copy`'s rules without `omitUndefinedProperties` and builds nothing; Rust runs
/// the copy.
fn check<T: Serialize + ?Sized>(value: &T) -> bool {
    copy(value, false).is_ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A value nested 100,000 levels deep, as `JSON.parse` reads one from the wire, fails the copy with TypeScript
    /// chord's RangeError on a thread with a 2 MiB stack, also when a `pi_durable_rs_js::DropDeep` inside it refuses to serialize
    /// it; one nested `pi_durable_rs_js::MAX_DEPTH` levels copies. Only the RangeError makes `is_json_value` false here.
    #[test]
    fn a_value_nested_past_the_depth_limit_fails_the_copy_without_overflowing() {
        std::thread::Builder::new()
            .stack_size(2 * 1024 * 1024)
            .spawn(|| {
                let nested = |depth: usize| {
                    let mut value = JsonValue::Array(Vec::new());
                    for _ in 1..depth {
                        value = JsonValue::Array(vec![value]);
                    }
                    value
                };
                let deep = nested(100_000);
                let error = copy_json(&deep, None).unwrap_err();
                assert_eq!(
                    error,
                    CopyJsonError::StackOverflow(pi_durable_rs_js::StackOverflow)
                );
                assert_eq!(error.to_string(), "Maximum call stack size exceeded");
                assert!(!is_json_value(&deep));
                let held = vec![pi_durable_rs_js::DropDeep(deep)];
                assert_eq!(
                    copy_json(&held, None),
                    Err(CopyJsonError::StackOverflow(
                        pi_durable_rs_js::StackOverflow
                    ))
                );
                drop(held);
                let limit = nested(pi_durable_rs_js::MAX_DEPTH);
                let copy = copy_json(&limit, None).unwrap();
                assert_eq!(
                    pi_durable_rs_js::depth::depth_of(&copy),
                    pi_durable_rs_js::MAX_DEPTH
                );
                assert_eq!(
                    copy_json(&JsonValue::Array(vec![limit]), None),
                    Err(CopyJsonError::StackOverflow(
                        pi_durable_rs_js::StackOverflow
                    ))
                );
            })
            .unwrap()
            .join()
            .unwrap();
    }
}
