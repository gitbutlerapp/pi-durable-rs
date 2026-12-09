//! The output schema of an MCP tool for programs that call it: the whole `CallToolResult`, with the tool's own output
//! schema as `structuredContent`.

use std::sync::LazyLock;

use serde_json::{Map, Value, json};

/// MCP content blocks as one compact type with the fields of text and image blocks, which scripts
/// read most. Rendered into every MCP tool's declaration.
static CONTENT_BLOCK_SCHEMA: LazyLock<Value> = LazyLock::new(|| {
    json!({
        // Code mode's `api()` declares a titled type once per answer instead of repeating it in every signature.
        "title": "McpContent",
        "type": "object",
        "properties": {
            "type": { "enum": ["text", "image", "audio", "resource_link", "resource"] },
            "text": { "type": "string" },
            "data": { "type": "string" },
            "mimeType": { "type": "string" },
        },
        "required": ["type"],
        "additionalProperties": true,
    })
});

/// Output schema of an MCP tool: the `CallToolResult` programs receive (without `_meta`, which callers drop), with the
/// tool's own output schema as `structuredContent`. Without one, structured content may be any JSON value.
pub fn create_mcp_result_schema(
    structured_content_schema: Option<&Map<String, Value>>,
) -> Map<String, Value> {
    let structured_content = match structured_content_schema {
        Some(schema) => relocate_schema(
            &Value::Object(schema.clone()),
            "#/properties/structuredContent",
        ),
        None => json!({}),
    };
    let schema = json!({
        "type": "object",
        "properties": {
            "content": { "type": "array", "items": CONTENT_BLOCK_SCHEMA.clone() },
            "structuredContent": structured_content,
            "isError": { "type": "boolean" },
        },
        "required": ["content"],
        // Fields newer protocol versions add.
        "additionalProperties": true,
    });
    match schema {
        Value::Object(schema) => schema,
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) | Value::Array(_) => {
            Map::new()
        }
    }
}

/// Keywords whose values are data, so a `$ref` key in them is not a reference.
const SCHEMA_DATA_KEYWORDS: [&str; 4] = ["const", "enum", "default", "examples"];

/// Keywords whose values map names to schemas, so their keys are names, not keywords.
const SCHEMA_MAP_KEYWORDS: [&str; 6] = [
    "properties",
    "patternProperties",
    "dependentSchemas",
    "dependencies",
    "$defs",
    "definitions",
];

/// `schema` as a subschema at the JSON pointer `pointer` (`#/properties/structuredContent`) of
/// another schema: its local references (`#`, `#/$defs/Item`) are rewritten to point below
/// `pointer`, so they resolve to the same subschemas as before.
fn relocate_schema(schema: &Value, pointer: &str) -> Value {
    // The server's schema is wire input of any JSON shape.
    let object = match schema {
        Value::Array(items) => {
            return Value::Array(
                items
                    .iter()
                    .map(|item| relocate_schema(item, pointer))
                    .collect(),
            );
        }
        Value::Object(object) => object,
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => {
            return schema.clone();
        }
    };
    let mut relocated = Map::new();
    for (key, value) in object {
        let value = match value {
            Value::String(reference)
                if key == "$ref" && (reference == "#" || reference.starts_with("#/")) =>
            {
                Value::String(format!("{pointer}{}", &reference[1..]))
            }
            _ if SCHEMA_DATA_KEYWORDS.contains(&key.as_str()) => value.clone(),
            Value::Object(map) if SCHEMA_MAP_KEYWORDS.contains(&key.as_str()) => Value::Object(
                map.iter()
                    .map(|(name, subschema)| (name.clone(), relocate_schema(subschema, pointer)))
                    .collect(),
            ),
            _ => relocate_schema(value, pointer),
        };
        relocated.insert(key.clone(), value);
    }
    Value::Object(relocated)
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::create_mcp_result_schema;

    #[test]
    fn rewrites_root_references() {
        let output = json!({ "items": { "$ref": "#" } });
        let schema = create_mcp_result_schema(output.as_object());
        assert_eq!(
            schema["properties"]["structuredContent"],
            json!({ "items": { "$ref": "#/properties/structuredContent" } })
        );
    }
}
