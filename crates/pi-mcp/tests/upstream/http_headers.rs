//! Port of packages/mcp/test/http-headers.test.ts at upstream 0b251093e.

mod encodeheadervalue {
    use pi_mcp::protocol::http_headers::encode_header_value;

    // The examples of the 2026-07-28 Streamable HTTP spec (`it.each`: "encodes %j as %j").

    #[test]
    fn encodes_us_west1() {
        assert_eq!(encode_header_value("us-west1"), "us-west1");
    }

    #[test]
    fn encodes_us_west_1_with_spaces() {
        assert_eq!(encode_header_value("us west 1"), "us west 1");
    }

    #[test]
    fn encodes_the_empty_string() {
        assert_eq!(encode_header_value(""), "");
    }

    #[test]
    fn encodes_non_ascii() {
        assert_eq!(
            encode_header_value("Hello, 世界"),
            "=?base64?SGVsbG8sIOS4lueVjA==?="
        );
    }

    #[test]
    fn encodes_padding_spaces() {
        assert_eq!(encode_header_value(" padded "), "=?base64?IHBhZGRlZCA=?=");
    }

    #[test]
    fn encodes_a_newline() {
        assert_eq!(
            encode_header_value("line1\nline2"),
            "=?base64?bGluZTEKbGluZTI=?="
        );
    }

    #[test]
    fn encodes_a_leading_tab() {
        assert_eq!(encode_header_value("\tindented"), "=?base64?CWluZGVudGVk?=");
    }

    #[test]
    fn encodes_a_literal_sentinel() {
        assert_eq!(
            encode_header_value("=?base64?literal?="),
            "=?base64?PT9iYXNlNjQ/bGl0ZXJhbD89?="
        );
    }
}

mod standardrequestheaders {
    use indexmap::IndexMap;
    use pi_mcp::protocol::http_headers::standard_request_headers;
    use serde_json::json;

    fn headers(pairs: &[(&str, &str)]) -> IndexMap<String, String> {
        pairs
            .iter()
            .map(|(name, value)| (name.to_string(), value.to_string()))
            .collect()
    }

    #[test]
    fn names_the_method_and_the_tool_prompt_or_resource_where_the_method_has_one() {
        assert_eq!(
            standard_request_headers("tools/list", Some(&json!({}))),
            headers(&[("Mcp-Method", "tools/list")])
        );
        assert_eq!(
            standard_request_headers("tools/call", Some(&json!({ "name": "my-tool" }))),
            headers(&[("Mcp-Method", "tools/call"), ("Mcp-Name", "my-tool")])
        );
        assert_eq!(
            standard_request_headers("prompts/get", Some(&json!({ "name": "greet" }))),
            headers(&[("Mcp-Method", "prompts/get"), ("Mcp-Name", "greet")])
        );
        assert_eq!(
            standard_request_headers(
                "resources/read",
                Some(&json!({ "uri": "file:///a%20b.txt" }))
            ),
            headers(&[
                ("Mcp-Method", "resources/read"),
                ("Mcp-Name", "file:///a%20b.txt")
            ])
        );
        assert_eq!(
            standard_request_headers("tools/call", Some(&json!({ "name": "café" })))["Mcp-Name"],
            "=?base64?Y2Fmw6k=?="
        );
    }
}

mod toolheaderbindings {
    use pi_mcp::protocol::http_headers::{ToolHeaderBindings, tool_header_bindings};
    use pretty_assertions::assert_eq;
    use serde_json::{Value, json};

    fn bindings(schema: Value) -> ToolHeaderBindings {
        tool_header_bindings(schema.as_object().unwrap())
    }

    /// `toolHeaderBindings({ type: "object", properties }).kind`.
    fn kind_with_properties(properties: Value) -> &'static str {
        match bindings(json!({ "type": "object", "properties": properties })) {
            ToolHeaderBindings::Valid { .. } => "valid",
            ToolHeaderBindings::Invalid { .. } => "invalid",
        }
    }

    #[test]
    fn collects_annotations_reached_through_properties_including_nested_objects() {
        assert_eq!(
            serde_json::to_value(bindings(json!({
                "type": "object",
                "properties": {
                    "region": { "type": "string", "x-mcp-header": "Region" },
                    "options": {
                        "type": "object",
                        "properties": { "verbose": { "type": ["boolean", "null"], "x-mcp-header": "Verbose" } },
                    },
                    "count": { "type": "integer", "x-mcp-header": "Count" },
                    "query": { "type": "string" },
                },
            })))
            .unwrap(),
            json!({
                "kind": "valid",
                "bindings": [
                    { "path": ["region"], "header": "Region" },
                    { "path": ["options", "verbose"], "header": "Verbose" },
                    { "path": ["count"], "header": "Count" },
                ],
            })
        );
    }

    #[test]
    fn ignores_the_key_in_instance_data() {
        assert_eq!(
            bindings(json!({
                "type": "object",
                "properties": { "config": { "type": "object", "default": { "x-mcp-header": "nope" } } },
            })),
            ToolHeaderBindings::Valid {
                bindings: Vec::new()
            }
        );
    }

    // The invalid tools of the conformance scenario `http-invalid-tool-headers` (`it.each`: "rejects an
    // annotation that is %s").

    #[test]
    fn rejects_an_annotation_that_is_empty() {
        assert_eq!(
            kind_with_properties(json!({ "value": { "type": "string", "x-mcp-header": "" } })),
            "invalid"
        );
    }

    #[test]
    fn rejects_an_annotation_that_is_object() {
        assert_eq!(
            kind_with_properties(json!({ "data": { "type": "object", "x-mcp-header": "Data" } })),
            "invalid"
        );
    }

    #[test]
    fn rejects_an_annotation_that_is_array() {
        assert_eq!(
            kind_with_properties(
                json!({ "items": { "type": "array", "items": { "type": "string" }, "x-mcp-header": "Items" } })
            ),
            "invalid"
        );
    }

    #[test]
    fn rejects_an_annotation_that_is_null() {
        assert_eq!(
            kind_with_properties(json!({ "nil": { "type": "null", "x-mcp-header": "Nil" } })),
            "invalid"
        );
    }

    #[test]
    fn rejects_an_annotation_that_is_number() {
        assert_eq!(
            kind_with_properties(json!({ "ratio": { "type": "number", "x-mcp-header": "Ratio" } })),
            "invalid"
        );
    }

    #[test]
    fn rejects_an_annotation_that_is_untyped() {
        assert_eq!(
            kind_with_properties(json!({ "value": { "x-mcp-header": "Value" } })),
            "invalid"
        );
    }

    #[test]
    fn rejects_an_annotation_that_is_duplicate() {
        assert_eq!(
            kind_with_properties(json!({
                "field1": { "type": "string", "x-mcp-header": "Region" },
                "field2": { "type": "string", "x-mcp-header": "Region" },
            })),
            "invalid"
        );
    }

    #[test]
    fn rejects_an_annotation_that_is_duplicate_ignoring_case() {
        assert_eq!(
            kind_with_properties(json!({
                "field1": { "type": "string", "x-mcp-header": "MyField" },
                "field2": { "type": "string", "x-mcp-header": "myfield" },
            })),
            "invalid"
        );
    }

    #[test]
    fn rejects_an_annotation_that_is_space() {
        assert_eq!(
            kind_with_properties(
                json!({ "value": { "type": "string", "x-mcp-header": "My Region" } })
            ),
            "invalid"
        );
    }

    #[test]
    fn rejects_an_annotation_that_is_colon() {
        assert_eq!(
            kind_with_properties(
                json!({ "value": { "type": "string", "x-mcp-header": "Region:Primary" } })
            ),
            "invalid"
        );
    }

    #[test]
    fn rejects_an_annotation_that_is_non_ascii() {
        assert_eq!(
            kind_with_properties(
                json!({ "value": { "type": "string", "x-mcp-header": "Région" } })
            ),
            "invalid"
        );
    }

    #[test]
    fn rejects_an_annotation_that_is_control_character() {
        assert_eq!(
            kind_with_properties(
                json!({ "value": { "type": "string", "x-mcp-header": "Region\t1" } })
            ),
            "invalid"
        );
    }

    #[test]
    fn rejects_an_annotation_that_is_array_items() {
        assert_eq!(
            kind_with_properties(
                json!({ "list": { "type": "array", "items": { "type": "string", "x-mcp-header": "Item" } } })
            ),
            "invalid"
        );
    }

    #[test]
    fn rejects_an_annotation_that_is_composition() {
        assert_eq!(
            kind_with_properties(
                json!({ "value": { "anyOf": [{ "type": "string", "x-mcp-header": "Value" }] } })
            ),
            "invalid"
        );
    }

    #[test]
    fn rejects_annotations_in_definitions_and_on_the_root() {
        assert!(matches!(
            bindings(
                json!({ "type": "object", "$defs": { "id": { "type": "string", "x-mcp-header": "Id" } } })
            ),
            ToolHeaderBindings::Invalid { .. }
        ));
        assert!(matches!(
            bindings(json!({ "type": "object", "x-mcp-header": "Root" })),
            ToolHeaderBindings::Invalid { .. }
        ));
    }
}

mod toolparamheaders {
    use indexmap::IndexMap;
    use pi_mcp::protocol::http_headers::{ToolHeaderBinding, tool_param_headers};
    use serde_json::json;

    fn bindings() -> Vec<ToolHeaderBinding> {
        [
            (Vec::from(["region"]), "Region"),
            (Vec::from(["priority"]), "Priority"),
            (Vec::from(["verbose"]), "Verbose"),
            (Vec::from(["options", "mode"]), "Mode"),
        ]
        .into_iter()
        .map(|(path, header)| ToolHeaderBinding {
            path: path.into_iter().map(str::to_string).collect(),
            header: header.to_string(),
        })
        .collect()
    }

    #[test]
    fn mirrors_strings_integers_and_booleans_encoding_unsafe_strings() {
        let args = json!({ "region": " us-west1", "priority": 42, "verbose": false, "options": { "mode": "fast" } });
        let expected: IndexMap<String, String> = [
            ("Mcp-Param-Region", "=?base64?IHVzLXdlc3Qx?="),
            ("Mcp-Param-Priority", "42"),
            ("Mcp-Param-Verbose", "false"),
            ("Mcp-Param-Mode", "fast"),
        ]
        .into_iter()
        .map(|(name, value)| (name.to_string(), value.to_string()))
        .collect();
        assert_eq!(tool_param_headers(&bindings(), args.as_object()), expected);
    }

    #[test]
    fn omits_absent_null_and_non_primitive_values() {
        let args = json!({ "region": null, "priority": 1.5, "options": "flat" });
        assert_eq!(
            tool_param_headers(&bindings(), args.as_object()),
            IndexMap::<String, String>::new()
        );
        assert_eq!(
            tool_param_headers(&bindings(), None),
            IndexMap::<String, String>::new()
        );
    }
}
