//! Port of packages/ai/src/providers/schema-builders.ts at upstream 0b251093e.
//!
//! Builders for pi-ai's own configuration schemas (model metadata, compat settings): pi-schema's builders, shaped like
//! the TypeBox schemas they replace, so models.json and the catalog validate exactly as before.
//!
//! Deviations:
//! - Options objects become pi-schema's annotation methods, called on the result in upstream's key order:
//!   `stringLiteral(v, { description })` is `string_literal(v).description(..)`.
//! - `openObject`'s `additionalProperties: true` option is `allow_additional_properties`, applied after the
//!   annotations, because upstream adds the key after them (`{ ...schema, additionalProperties }`).
//! - The static types are given by the caller with `Schema::typed`, as for pi-schema's `obj`.

use indexmap::IndexMap;
use pi_schema::builders::{Property, Schema, obj, unsafe_};
use serde_json::{Value, json};

/// An object that allows other properties; `allow_additional_properties` says so explicitly.
pub fn open_object<K: Into<String>>(properties: impl IntoIterator<Item = (K, Property)>) -> Schema {
    obj(properties).open()
}

/// `openObject`'s `additionalProperties: true`: adds the key last, after the annotations.
pub fn allow_additional_properties<T>(schema: Schema<T>) -> Schema<T> {
    let mut value = schema.into_value();
    if let Value::Object(map) = &mut value {
        map.insert("additionalProperties".to_owned(), Value::Bool(true));
    }
    unsafe_(value)
}

/// One string: `{ type: "string", const: value }`.
pub fn string_literal(value: &str) -> Schema<String> {
    unsafe_(json!({ "type": "string", "const": value }))
}

/// An object with any string keys and values of `value`: `{ type: "object", patternProperties: { "^.*$": value } }`.
pub fn string_record<T>(value: Schema<T>) -> Schema<IndexMap<String, T>> {
    unsafe_(json!({ "type": "object", "patternProperties": { "^.*$": value.into_value() } }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use pi_schema::builders::{opt, str};

    #[test]
    fn open_object_puts_additional_properties_after_annotations() {
        let schema =
            allow_additional_properties(open_object([("a", opt(str()).into())]).description("d"));
        assert_eq!(
            pi_js::stringify(&schema),
            r#"{"type":"object","properties":{"a":{"type":"string"}},"description":"d","additionalProperties":true}"#
        );
        assert_eq!(
            pi_js::stringify(&string_literal("x").description("d")),
            r#"{"type":"string","const":"x","description":"d"}"#
        );
        assert_eq!(
            pi_js::stringify(&string_record(str())),
            r#"{"type":"object","patternProperties":{"^.*$":{"type":"string"}}}"#
        );
    }
}
