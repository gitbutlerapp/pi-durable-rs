//! Port of packages/ai/src/api/constrained-sampling.ts at upstream 0b251093e.
//!
//! Deviations:
//! - Schemas are `serde_json::Value`s. A key is "defined" when it is present: JSON has no `undefined`.
//! - Upstream throws an `UnsupportedStrictJsonSchemaError` from `makeStrictJsonSchema` and plain `Error`s from the
//!   rest. In Rust these are [`UnsupportedStrictJsonSchemaError`] and [`ConstrainedSamplingError`], with the same
//!   messages. `resolveJsonSchemaStrictSampling` rethrows any other error; only a keyword check could throw one
//!   upstream, and a Rust check returns a bool.
//! - `ReadonlyMap<string, string>` is an `IndexMap`, which keeps insertion order as a JavaScript `Map` does.

use indexmap::IndexMap;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::types::{
    ConstrainedSamplingConfig, GrammarFormat, JsonObject, JsonSchemaStrictness, Tool,
    ToolConstrainedSampling,
};

/// `UnsupportedStrictJsonSchemaError`: a schema has a construct strict mode does not support.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
pub struct UnsupportedStrictJsonSchemaError(pub String);

/// The plain `Error`s this module throws.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
pub struct ConstrainedSamplingError(pub String);

fn unsupported(message: impl Into<String>) -> UnsupportedStrictJsonSchemaError {
    UnsupportedStrictJsonSchemaError(message.into())
}

/// Returns true when a provider's strict mode rejects this schema keyword with this value.
pub type UnsupportedStrictSchemaKeywordCheck<'a> = &'a dyn Fn(&str, &Value) -> bool;

const UNSUPPORTED_STRICT_SCHEMA_KEYS: [&str; 16] = [
    "$ref",
    "$defs",
    "definitions",
    "allOf",
    "oneOf",
    "patternProperties",
    "dependentSchemas",
    "dependencies",
    "unevaluatedProperties",
    "propertyNames",
    "contains",
    "prefixItems",
    "not",
    "if",
    "then",
    "else",
];

fn is_structured_schema(schema: &Value) -> bool {
    let Some(schema) = schema.as_object() else {
        return false;
    };
    let types: Vec<&Value> = match schema.get("type") {
        Some(Value::String(_)) => vec![&schema["type"]],
        Some(Value::Array(types)) => types.iter().collect(),
        _ => Vec::new(),
    };
    types.iter().any(|kind| *kind == "object")
        || types.iter().any(|kind| *kind == "array")
        || schema.contains_key("properties")
        || schema.contains_key("items")
}

fn schema_allows_null(schema: &Value) -> bool {
    let Some(schema) = schema.as_object() else {
        return false;
    };
    let kind = schema.get("type");
    if kind.is_some_and(|kind| kind == "null")
        || kind
            .and_then(Value::as_array)
            .is_some_and(|kinds| kinds.iter().any(|kind| kind == "null"))
    {
        return true;
    }
    if schema.get("const").is_some_and(Value::is_null)
        || schema
            .get("enum")
            .and_then(Value::as_array)
            .is_some_and(|values| values.iter().any(Value::is_null))
    {
        return true;
    }
    schema
        .get("anyOf")
        .and_then(Value::as_array)
        .is_some_and(|variants| variants.iter().any(schema_allows_null))
}

fn make_json_schema_node_strict(
    schema: &mut Value,
    is_unsupported_keyword: Option<UnsupportedStrictSchemaKeywordCheck<'_>>,
) -> Result<(), UnsupportedStrictJsonSchemaError> {
    let Some(schema) = schema.as_object_mut() else {
        return Err(unsupported("boolean schemas are unsupported"));
    };
    for key in UNSUPPORTED_STRICT_SCHEMA_KEYS {
        if schema.contains_key(key) {
            return Err(unsupported(format!("{key} schemas are unsupported")));
        }
    }
    if let Some(is_unsupported_keyword) = is_unsupported_keyword {
        for (key, value) in schema.iter() {
            if is_unsupported_keyword(key, value) {
                return Err(unsupported(format!(
                    "{key}: {} is unsupported",
                    pi_js::stringify(value)
                )));
            }
        }
    }

    // OpenAI strict mode rejects nodes without a type; a bare enum counts as typed, a bare const does not.
    if !schema.contains_key("type") && !schema.contains_key("anyOf") && !schema.contains_key("enum")
    {
        return Err(unsupported("schemas without a type are unsupported"));
    }

    if let Some(any_of) = schema.get_mut("anyOf") {
        let variants = match any_of {
            Value::Array(variants) if !variants.is_empty() => variants,
            _ => return Err(unsupported("anyOf must contain at least one schema")),
        };
        for variant in variants {
            if is_structured_schema(variant) {
                return Err(unsupported("object and array unions are unsupported"));
            }
            make_json_schema_node_strict(variant, is_unsupported_keyword)?;
        }
    }

    if let Some(items) = schema.get_mut("items") {
        if items.is_array() {
            return Err(unsupported("tuple schemas are unsupported"));
        }
        make_json_schema_node_strict(items, is_unsupported_keyword)?;
    }

    let is_object_schema = schema.get("type").is_some_and(|kind| kind == "object");
    if schema.contains_key("properties") && !is_object_schema {
        return Err(unsupported("properties require type object"));
    }
    if !is_object_schema {
        return Ok(());
    }
    if schema
        .get("additionalProperties")
        .is_some_and(|additional| *additional != Value::Bool(false))
    {
        return Err(unsupported(
            "schema-valued or true additionalProperties is unsupported",
        ));
    }
    if schema
        .get("properties")
        .is_some_and(|properties| !properties.is_object())
    {
        return Err(unsupported("object properties must be a schema map"));
    }
    if let Some(required) = schema.get("required")
        && !required
            .as_array()
            .is_some_and(|required| required.iter().all(Value::is_string))
    {
        return Err(unsupported("object required must be a string array"));
    }

    let required: Vec<String> = schema
        .get("required")
        .and_then(Value::as_array)
        .map(|required| {
            required
                .iter()
                .filter_map(|key| key.as_str().map(str::to_owned))
                .collect()
        })
        .unwrap_or_default();
    let mut empty = Map::new();
    let properties = match schema.get_mut("properties") {
        Some(Value::Object(properties)) => properties,
        _ => &mut empty,
    };
    let property_names: Vec<String> = properties.keys().cloned().collect();
    if required.iter().any(|key| !property_names.contains(key)) {
        return Err(unsupported("required contains an unknown property"));
    }
    for (key, property) in properties.iter_mut() {
        make_json_schema_node_strict(property, is_unsupported_keyword)?;
        if !required.contains(key) && !schema_allows_null(property) {
            let original = property.take();
            *property = serde_json::json!({ "anyOf": [original, { "type": "null" }] });
        }
    }
    schema.insert(
        "required".to_owned(),
        Value::Array(property_names.into_iter().map(Value::String).collect()),
    );
    schema.insert("additionalProperties".to_owned(), Value::Bool(false));
    Ok(())
}

/// Convert a tool schema to the strict subset expected by provider constrained sampling.
pub fn make_strict_json_schema(
    schema: &Value,
    is_unsupported_keyword: Option<UnsupportedStrictSchemaKeywordCheck<'_>>,
) -> Result<JsonObject, UnsupportedStrictJsonSchemaError> {
    let mut cloned = schema.clone();
    if !cloned.is_object() {
        return Err(unsupported("root schema must have type object"));
    }
    make_json_schema_node_strict(&mut cloned, is_unsupported_keyword)?;
    match cloned {
        Value::Object(cloned) if cloned.get("type").is_some_and(|kind| kind == "object") => {
            Ok(cloned)
        }
        _ => Err(unsupported("root schema must have type object")),
    }
}

fn json_schema_strictness(tool: &Tool) -> Option<JsonSchemaStrictness> {
    match &tool.constrained_sampling {
        Some(ToolConstrainedSampling::Config(ConstrainedSamplingConfig::JsonSchema { strict })) => {
            Some(*strict)
        }
        _ => None,
    }
}

/// Returns true for a tool that asks for strict JSON-schema sampling only when possible (`strict: "prefer"`).
pub fn prefers_json_schema_strict_sampling(tool: &Tool) -> bool {
    json_schema_strictness(tool) == Some(JsonSchemaStrictness::Prefer)
}

pub fn get_json_schema_tool_parameters(
    tool: &Tool,
    strict: Option<bool>,
) -> Result<Value, UnsupportedStrictJsonSchemaError> {
    if strict == Some(true) {
        return make_strict_json_schema(&tool.parameters, None).map(Value::Object);
    }
    Ok(tool.parameters.clone())
}

/// `format` of a [`GrammarConstrainedSampling`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum GrammarSyntax {
    Lark,
    Regex,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GrammarConstrainedSampling {
    pub format: GrammarSyntax,
    pub definition: String,
    pub input_property: String,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct GrammarToolInputJsonBuffer {
    pub input: String,
    pub started: bool,
    pub closed: bool,
}

pub fn get_grammar_tool_input(
    tool_name: &str,
    arguments: &JsonObject,
    input_property: &str,
) -> Result<String, ConstrainedSamplingError> {
    match arguments.get(input_property) {
        Some(Value::String(input)) => Ok(input.clone()),
        _ => Err(ConstrainedSamplingError(format!(
            "Grammar tool call \"{tool_name}\" requires argument \"{input_property}\" to be a string."
        ))),
    }
}

/// `JSON.stringify(text).slice(1, -1)`: the escaped text without its quotes.
fn json_string_body(text: &str) -> String {
    let quoted = pi_js::stringify(&Value::String(text.to_owned()));
    quoted[1..quoted.len() - 1].to_owned()
}

/// Append `inputDelta` to a streaming grammar tool input and return the matching piece of its JSON arguments text, or
/// `undefined` for an empty delta. Costs time linear in the delta, never in the input so far.
pub fn append_grammar_tool_input_json_delta(
    buffer: &mut GrammarToolInputJsonBuffer,
    input_property: &str,
    input_delta: &str,
) -> Result<Option<String>, ConstrainedSamplingError> {
    if buffer.closed {
        return Err(ConstrainedSamplingError(format!(
            "grammar tool input for property \"{input_property}\" changed after it was closed"
        )));
    }
    if input_delta.is_empty() {
        return Ok(None);
    }
    buffer.input.push_str(input_delta);
    Ok(Some(
        grammar_tool_input_json_start(buffer, input_property) + &json_string_body(input_delta),
    ))
}

/// Close a streaming grammar tool input and return the rest of its JSON arguments text. `finalInput` is the complete
/// input when the provider sends one; it must continue the input streamed so far. Closing again with the same input
/// returns `undefined`.
pub fn close_grammar_tool_input_json(
    buffer: &mut GrammarToolInputJsonBuffer,
    input_property: &str,
    final_input: Option<&str>,
) -> Result<Option<String>, ConstrainedSamplingError> {
    if buffer.closed {
        if final_input.is_none_or(|final_input| final_input == buffer.input) {
            return Ok(None);
        }
        return Err(ConstrainedSamplingError(format!(
            "grammar tool input for property \"{input_property}\" changed after it was closed"
        )));
    }
    if let Some(final_input) = final_input
        && !final_input.starts_with(&buffer.input)
    {
        return Err(ConstrainedSamplingError(format!(
            "grammar tool input for property \"{input_property}\" changed non-monotonically"
        )));
    }
    let rest = match final_input {
        None => String::new(),
        Some(final_input) => final_input[buffer.input.len()..].to_owned(),
    };
    if let Some(final_input) = final_input {
        buffer.input = final_input.to_owned();
    }
    buffer.closed = true;
    Ok(Some(format!(
        "{}{}\"}}",
        grammar_tool_input_json_start(buffer, input_property),
        json_string_body(&rest)
    )))
}

/// The opening of the JSON arguments text, once.
fn grammar_tool_input_json_start(
    buffer: &mut GrammarToolInputJsonBuffer,
    input_property: &str,
) -> String {
    if buffer.started {
        return String::new();
    }
    buffer.started = true;
    format!(
        "{{{}:\"",
        pi_js::stringify(&Value::String(input_property.to_owned()))
    )
}

/// JavaScript truthiness of a JSON value.
fn is_truthy(value: &Value) -> bool {
    match value {
        Value::Null => false,
        Value::Bool(value) => *value,
        Value::Number(number) => number.as_f64().is_some_and(|number| number != 0.0),
        Value::String(text) => !text.is_empty(),
        Value::Array(_) | Value::Object(_) => true,
    }
}

fn infer_grammar_input_property(tool: &Tool) -> Result<String, String> {
    let schema = &tool.parameters;
    if !schema.get("type").is_some_and(|kind| kind == "object") {
        return Err("grammar constrained sampling requires an object parameter schema".to_owned());
    }
    let input_property = match schema.get("required").and_then(Value::as_array) {
        Some(required) if required.len() == 1 && required[0].is_string() => {
            required[0].as_str().unwrap_or_default().to_owned()
        }
        _ => {
            return Err(
                "grammar constrained sampling requires exactly one required string property"
                    .to_owned(),
            );
        }
    };

    let property = schema
        .get("properties")
        .and_then(|properties| properties.get(&input_property));
    let Some(property) = property.filter(|property| is_truthy(property)) else {
        return Err(format!(
            "grammar constrained sampling requires a properties entry for {input_property}"
        ));
    };
    if !property.get("type").is_some_and(|kind| kind == "string") {
        return Err(format!(
            "grammar constrained sampling property {input_property} must have type string"
        ));
    }
    Ok(input_property)
}

/// Decide whether a JSON-schema tool is sent in strict mode. `isUnsupportedKeyword` lets a provider
/// reject extra keywords its strict mode does not accept, so "prefer" tools fall back to non-strict.
pub fn resolve_json_schema_strict_sampling(
    tool: &Tool,
    supports_strict_mode: bool,
    is_unsupported_keyword: Option<UnsupportedStrictSchemaKeywordCheck<'_>>,
) -> Result<Option<bool>, ConstrainedSamplingError> {
    let Some(strict) = json_schema_strictness(tool) else {
        return Ok(None);
    };

    if supports_strict_mode {
        return match make_strict_json_schema(&tool.parameters, is_unsupported_keyword) {
            Ok(_) => Ok(Some(true)),
            Err(error) => {
                if strict != JsonSchemaStrictness::Require {
                    return Ok(None);
                }
                Err(ConstrainedSamplingError(format!(
                    "Tool \"{}\" requires JSON-schema constrained sampling, but {}.",
                    tool.name, error.0
                )))
            }
        };
    }
    if strict == JsonSchemaStrictness::Require {
        return Err(ConstrainedSamplingError(format!(
            "Tool \"{}\" requires JSON-schema constrained sampling, but strict tools are unsupported.",
            tool.name
        )));
    }
    Ok(None)
}

pub fn resolve_grammar_constrained_sampling(
    tool: &Tool,
    supports_openai_grammar_tools: bool,
) -> Result<Option<GrammarConstrainedSampling>, ConstrainedSamplingError> {
    let Some(ToolConstrainedSampling::Config(ConstrainedSamplingConfig::Grammar { variants })) =
        &tool.constrained_sampling
    else {
        return Ok(None);
    };

    if !supports_openai_grammar_tools {
        return Ok(None);
    }

    let lark_definition = variants.get(&GrammarFormat::OpenaiLark);
    let regex_definition = variants.get(&GrammarFormat::OpenaiRegex);
    let has_definition =
        |definition: Option<&String>| definition.is_some_and(|text| !pi_js::trim(text).is_empty());
    let has_lark_definition = has_definition(lark_definition);
    let has_regex_definition = has_definition(regex_definition);
    if !has_lark_definition && !has_regex_definition {
        return Err(ConstrainedSamplingError(format!(
            "Tool \"{}\" cannot use grammar constrained sampling: no supported grammar variant was provided.",
            tool.name
        )));
    }

    match infer_grammar_input_property(tool) {
        Ok(input_property) => Ok(Some(GrammarConstrainedSampling {
            format: if has_lark_definition {
                GrammarSyntax::Lark
            } else {
                GrammarSyntax::Regex
            },
            definition: if has_lark_definition {
                lark_definition
            } else {
                regex_definition
            }
            .cloned()
            .unwrap_or_default(),
            input_property,
        })),
        Err(message) => Err(ConstrainedSamplingError(format!(
            "Tool \"{}\" cannot use grammar constrained sampling: {message}.",
            tool.name
        ))),
    }
}

pub fn create_grammar_tool_input_properties(
    tools: Option<&[Tool]>,
    supports_openai_grammar_tools: bool,
) -> Result<IndexMap<String, String>, ConstrainedSamplingError> {
    let mut properties = IndexMap::new();
    for tool in tools.unwrap_or_default() {
        let grammar = resolve_grammar_constrained_sampling(tool, supports_openai_grammar_tools)?;
        if let Some(grammar) = grammar {
            properties.insert(tool.name.clone(), grammar.input_property);
        }
    }
    Ok(properties)
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn grammar_tool(variants: Value, parameters: Value) -> Tool {
        serde_json::from_value(json!({
            "name": "sample_tool",
            "description": "Sample tool",
            "parameters": parameters,
            "constrainedSampling": { "type": "grammar", "variants": variants },
        }))
        .unwrap()
    }

    #[test]
    fn resolves_grammar_variants_and_input_properties() {
        let parameters = json!({
            "type": "object",
            "properties": { "payload": { "type": "string" } },
            "required": ["payload"],
        });
        let tool = grammar_tool(json!({ "openai_regex": "[a-z]+" }), parameters.clone());
        assert_eq!(
            resolve_grammar_constrained_sampling(&tool, true).unwrap(),
            Some(GrammarConstrainedSampling {
                format: GrammarSyntax::Regex,
                definition: "[a-z]+".to_owned(),
                input_property: "payload".to_owned(),
            })
        );
        assert_eq!(
            resolve_grammar_constrained_sampling(&tool, false).unwrap(),
            None
        );
        assert_eq!(
            create_grammar_tool_input_properties(Some(&[tool]), true).unwrap(),
            IndexMap::from([("sample_tool".to_owned(), "payload".to_owned())])
        );

        let blank = grammar_tool(json!({ "openai_lark": " \u{feff}" }), parameters);
        assert_eq!(
            resolve_grammar_constrained_sampling(&blank, true)
                .unwrap_err()
                .0,
            "Tool \"sample_tool\" cannot use grammar constrained sampling: no supported grammar variant was provided."
        );

        let untyped = grammar_tool(
            json!({ "openai_lark": "start: /x/" }),
            json!({ "type": "object", "properties": { "payload": {} }, "required": ["payload"] }),
        );
        assert_eq!(
            resolve_grammar_constrained_sampling(&untyped, true)
                .unwrap_err()
                .0,
            "Tool \"sample_tool\" cannot use grammar constrained sampling: grammar constrained sampling property payload must have type string."
        );
    }

    // The schemas of upstream's "falls back or rejects schemas that cannot be safely converted", whose
    // convertResponsesTools assertions wait for task ai-responses-shared.
    #[test]
    fn falls_back_or_rejects_schemas_that_cannot_be_safely_converted() {
        let cases = [
            (
                json!({ "type": "object", "required": ["metadata"], "properties": { "metadata": { "type": "object", "properties": {}, "additionalProperties": { "type": "string" } } } }),
                "schema-valued or true additionalProperties is unsupported",
            ),
            (
                json!({ "allOf": [{ "type": "object" }, { "type": "object" }] }),
                "allOf schemas are unsupported",
            ),
            (
                json!({ "type": "object", "required": ["value"], "properties": { "value": { "anyOf": [{ "type": "object", "properties": {} }, { "type": "null" }] } } }),
                "object and array unions are unsupported",
            ),
            (
                json!({ "type": "object", "properties": { "child": { "$ref": "https://example.com/child.json" } }, "required": ["child"] }),
                "$ref schemas are unsupported",
            ),
            (
                json!({ "type": "object", "properties": { "commandArguments": { "type": "array", "items": {} } } }),
                "schemas without a type are unsupported",
            ),
            (
                json!({ "type": "object", "properties": { "mode": { "const": "fast" } }, "required": ["mode"] }),
                "schemas without a type are unsupported",
            ),
        ];
        for (parameters, error) in cases {
            let mut tool: Tool = serde_json::from_value(json!({
                "name": "sample_tool",
                "description": "Sample tool",
                "parameters": parameters,
                "constrainedSampling": { "type": "json_schema", "strict": "prefer" },
            }))
            .unwrap();
            assert_eq!(
                make_strict_json_schema(&parameters, None).unwrap_err().0,
                error
            );
            assert_eq!(
                resolve_json_schema_strict_sampling(&tool, true, None).unwrap(),
                None
            );
            tool.constrained_sampling = Some(ToolConstrainedSampling::Config(
                ConstrainedSamplingConfig::JsonSchema {
                    strict: JsonSchemaStrictness::Require,
                },
            ));
            assert_eq!(
                resolve_json_schema_strict_sampling(&tool, true, None)
                    .unwrap_err()
                    .0,
                format!(
                    "Tool \"sample_tool\" requires JSON-schema constrained sampling, but {error}."
                )
            );
            assert_eq!(
                resolve_json_schema_strict_sampling(&tool, false, None)
                    .unwrap_err()
                    .0,
                "Tool \"sample_tool\" requires JSON-schema constrained sampling, but strict tools are unsupported."
            );
        }
    }

    #[test]
    fn reports_unsupported_keywords_with_their_json_value() {
        let schema = json!({ "type": "object", "properties": { "n": { "type": "number", "minimum": 1.0 } } });
        let check = |key: &str, _: &Value| key == "minimum";
        assert_eq!(
            make_strict_json_schema(&schema, Some(&check))
                .unwrap_err()
                .0,
            "minimum: 1 is unsupported"
        );
        assert_eq!(
            make_strict_json_schema(&json!({ "type": "string" }), None)
                .unwrap_err()
                .0,
            "root schema must have type object"
        );
        assert_eq!(
            make_strict_json_schema(&json!({ "type": "object", "items": [] }), None)
                .unwrap_err()
                .0,
            "tuple schemas are unsupported"
        );
    }
}
