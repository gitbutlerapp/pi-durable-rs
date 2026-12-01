//! Port of packages/ai/src/utils/string-enum.ts at upstream 0b251093e.

use pi_schema::builders::{Schema, unsafe_};
use serde_json::{Map, Value};

/// The options of `StringEnum`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct StringEnumOptions {
    pub description: Option<String>,
    pub default: Option<String>,
}

/// Creates a string enum schema compatible with Google's API and other providers
/// that don't support anyOf/const patterns: `{ type: "string", enum: [...] }`.
///
/// ```
/// use pi_ai::utils::string_enum::{StringEnumOptions, string_enum};
///
/// let operation_schema = string_enum(
///     &["add", "subtract", "multiply", "divide"],
///     Some(StringEnumOptions { description: Some("The operation to perform".to_owned()), default: None }),
/// );
/// ```
pub fn string_enum(values: &[&str], options: Option<StringEnumOptions>) -> Schema<String> {
    let options = options.unwrap_or_default();
    let mut schema = Map::new();
    schema.insert("type".to_owned(), Value::from("string"));
    schema.insert("enum".to_owned(), Value::from(values.to_vec()));
    // `options?.description && {...}`: an empty string adds nothing.
    if let Some(description) = options
        .description
        .filter(|description| !description.is_empty())
    {
        schema.insert("description".to_owned(), Value::from(description));
    }
    if let Some(default) = options.default.filter(|default| !default.is_empty()) {
        schema.insert("default".to_owned(), Value::from(default));
    }
    unsafe_(Value::Object(schema))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn builds_a_string_enum_schema() {
        let schema = string_enum(
            &["a", "b"],
            Some(StringEnumOptions {
                description: Some("pick".to_owned()),
                default: Some("b".to_owned()),
            }),
        );
        assert_eq!(
            schema,
            json!({ "type": "string", "enum": ["a", "b"], "description": "pick", "default": "b" })
        );
        assert_eq!(
            string_enum(&["a"], None),
            json!({ "type": "string", "enum": ["a"] })
        );
    }
}
