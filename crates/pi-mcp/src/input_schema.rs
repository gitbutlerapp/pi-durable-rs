//! Port of packages/mcp/src/input-schema.ts at upstream 0b251093e.
//!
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
