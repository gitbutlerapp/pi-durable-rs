//! Port of packages/mcp/test/input-schema.test.ts at upstream 0b251093e.

mod normalizemcpinputschema {
    use pi_mcp::input_schema::normalize_mcp_input_schema;
    use serde_json::{Value, json};

    fn normalize(schema: Value) -> Value {
        Value::Object(normalize_mcp_input_schema(schema.as_object().unwrap()))
    }

    #[test]
    fn adds_type_object_and_empty_properties_when_missing() {
        assert_eq!(
            normalize(json!({})),
            json!({ "type": "object", "properties": {} })
        );
        assert_eq!(
            normalize(json!({ "type": "object" })),
            json!({ "type": "object", "properties": {} })
        );
    }

    #[test]
    fn keeps_the_schema_s_own_keywords() {
        let schema = json!({
            "type": "object",
            "properties": { "query": { "type": "string" } },
            "required": ["query"],
            "additionalProperties": false,
        });
        assert_eq!(normalize(schema.clone()), schema);
        assert_eq!(
            normalize(json!({ "properties": { "a": {} }, "$defs": { "x": {} } })),
            json!({ "type": "object", "properties": { "a": {} }, "$defs": { "x": {} } })
        );
    }
}
