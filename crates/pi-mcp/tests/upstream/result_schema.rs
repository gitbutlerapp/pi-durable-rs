//! Port of packages/mcp/test/result-schema.test.ts at upstream 0b251093e.

mod createmcpresultschema {
    use pi_mcp::result_schema::create_mcp_result_schema;
    use serde_json::json;

    #[test]
    fn declares_the_calltoolresult_with_any_structured_content_without_an_output_schema() {
        let schema = create_mcp_result_schema(None);
        let properties = schema["properties"].as_object().unwrap();
        assert_eq!(
            properties.keys().collect::<Vec<_>>(),
            ["content", "structuredContent", "isError"]
        );
        assert_eq!(properties["structuredContent"], json!({}));
        assert_eq!(schema["required"], json!(["content"]));
        assert_eq!(schema["additionalProperties"], json!(true));
    }

    #[test]
    fn moves_the_output_schema_s_local_references_below_structuredcontent_keeping_data_and_remote_references()
     {
        let hit = json!({ "type": "object", "properties": { "id": { "type": "string" } } });
        let mut hit_with_default = hit.clone();
        hit_with_default
            .as_object_mut()
            .unwrap()
            .insert("default".to_string(), json!({ "$ref": "#/stays" }));
        let output = json!({
            "type": "object",
            "properties": {
                "hits": { "type": "array", "items": { "$ref": "#/$defs/Hit" } },
                "children": { "type": "array", "items": { "$ref": "#" } },
                // A property named like a keyword: its value is a schema.
                "default": { "$ref": "#/definitions/Hit" },
                "remote": { "$ref": "https://example.com/schema.json" },
            },
            "$defs": { "Hit": hit_with_default },
            "definitions": { "Hit": hit },
        });
        let schema = create_mcp_result_schema(output.as_object());
        let moved = &schema["properties"]["structuredContent"];
        let at = "#/properties/structuredContent";
        assert_eq!(
            moved["properties"]["hits"],
            json!({ "type": "array", "items": { "$ref": format!("{at}/$defs/Hit") } })
        );
        assert_eq!(
            moved["properties"]["children"],
            json!({ "type": "array", "items": { "$ref": at } })
        );
        assert_eq!(
            moved["properties"]["default"],
            json!({ "$ref": format!("{at}/definitions/Hit") })
        );
        assert_eq!(
            moved["properties"]["remote"],
            json!({ "$ref": "https://example.com/schema.json" })
        );
        assert_eq!(
            moved["$defs"]["Hit"]["default"],
            json!({ "$ref": "#/stays" })
        );
    }
}
