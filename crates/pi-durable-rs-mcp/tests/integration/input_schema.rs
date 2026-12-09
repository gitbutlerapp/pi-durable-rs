mod normalizemcpinputschema {
    use pi_durable_rs_mcp::input_schema::normalize_mcp_input_schema;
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

mod ismcpinputschemadeclarable {
    use pi_durable_rs_mcp::input_schema::is_mcp_input_schema_declarable;
    use serde_json::json;

    #[test]
    fn accepts_property_names_every_provider_takes_at_any_depth() {
        assert!(is_mcp_input_schema_declarable(
            &json!({ "type": "object", "properties": { "a.b-c_1": { "type": "string" } } })
        ));
        // Names in data (enum values, defaults) are not property names.
        assert!(is_mcp_input_schema_declarable(
            &json!({ "properties": { "op": { "enum": ["$gt"], "default": { "$gt": 1 } } } })
        ));
    }

    #[test]
    fn rejects_other_property_names_also_nested_and_in_definitions() {
        assert!(!is_mcp_input_schema_declarable(
            &json!({ "properties": { "$vectorSearch": {} } })
        ));
        assert!(!is_mcp_input_schema_declarable(
            &json!({ "properties": { "filter": { "properties": { "StartTime<": {} } } } })
        ));
        assert!(!is_mcp_input_schema_declarable(
            &json!({ "properties": {}, "$defs": { "x": { "properties": { "a b": {} } } } })
        ));
        let long = "x".repeat(65);
        assert!(!is_mcp_input_schema_declarable(
            &json!({ "properties": { long: {} } })
        ));
    }
}
