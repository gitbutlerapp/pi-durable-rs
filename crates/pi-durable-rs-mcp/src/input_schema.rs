//! An MCP tool's input schema in the shape LLM tool APIs accept.

use serde_json::{Map, Value};

/// The tool's input schema as an object schema. Tool parameters must be objects, MCP servers may omit
/// `type`, and some providers reject object schemas without `properties`. Other keywords are kept.
pub fn normalize_mcp_input_schema(schema: &Map<String, Value>) -> Map<String, Value> {
    let mut normalized = schema.clone();
    // `schema.type ?? "object"`: a `null` type is replaced too, in its place.
    if matches!(schema.get("type"), None | Some(Value::Null)) {
        normalized.insert("type".to_string(), Value::String("object".to_string()));
    }
    if !schema.contains_key("properties") {
        normalized.insert("properties".to_string(), Value::Object(Map::new()));
    }
    normalized
}

/// Whether `name` is a property name every provider accepts: `^[a-zA-Z0-9_.-]{1,64}$`. Anthropic rejects a whole
/// request with a tool schema that has another.
fn is_declarable_property_name(name: &str) -> bool {
    (1..=64).contains(&name.len())
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'.' | b'-'))
}

/// Whether every property name in the input schema, at any depth, is one LLM tool APIs accept. A tool with another
/// name (`$vectorSearch`, `StartTime<`) cannot be declared to the model, only called by programs such as code mode
/// scripts.
pub fn is_mcp_input_schema_declarable(schema: &Value) -> bool {
    // The server's schema is wire input of any JSON shape.
    match schema {
        Value::Array(items) => items.iter().all(is_mcp_input_schema_declarable),
        Value::Object(schema) => schema
            .iter()
            .all(|(key, value)| match (key.as_str(), value) {
                ("properties", Value::Object(properties)) => {
                    properties.iter().all(|(name, property)| {
                        is_declarable_property_name(name)
                            && is_mcp_input_schema_declarable(property)
                    })
                }
                // Names in data (enum values, defaults) are not property names.
                ("const" | "enum" | "default" | "examples", _) => true,
                _ => is_mcp_input_schema_declarable(value),
            }),
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => true,
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::normalize_mcp_input_schema;

    #[test]
    fn keeps_a_null_type_in_its_place() {
        let schema = json!({ "type": null, "a": 1 });
        let normalized = normalize_mcp_input_schema(schema.as_object().unwrap());
        assert_eq!(
            normalized.keys().collect::<Vec<_>>(),
            ["type", "a", "properties"]
        );
    }
}
