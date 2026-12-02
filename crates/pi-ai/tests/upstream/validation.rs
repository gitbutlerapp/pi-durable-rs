//! Port of packages/ai/test/validation.test.ts at upstream 0b251093e.
//!
//! TypeBox schemas are written as the JSON Schema TypeBox builds: `Type.Object` lists every non-optional property
//! in `required`, `Type.Union` is `anyOf`.

use pi_ai::types::{JsonValue, Tool, ToolCall};
use pi_ai::utils::validation::validate_tool_arguments;
use serde_json::{Value, json};

fn object(value: Value) -> serde_json::Map<String, Value> {
    match value {
        Value::Object(object) => object,
        _ => panic!("not an object"),
    }
}

fn tool(parameters: Value) -> Tool {
    Tool {
        name: "echo".to_owned(),
        description: "Echo tool".to_owned(),
        parameters,
        ..Tool::default()
    }
}

fn tool_call(arguments: Value) -> ToolCall {
    ToolCall::new("tool-1", "echo", object(arguments))
}

fn create_tool_call_with_plain_schema(schema: Value, value: JsonValue) -> (Tool, ToolCall) {
    let tool = tool(json!({
        "type": "object",
        "properties": {
            "value": schema,
        },
        "required": ["value"],
    }));

    let tool_call = tool_call(json!({ "value": value }));

    (tool, tool_call)
}

mod validatetoolarguments {
    use super::*;

    // Upstream replaces `globalThis.Function` to check that validation compiles no code from strings. pi-schema
    // never does, in either language; the case keeps its check that the arguments are coerced and validated.
    #[test]
    fn still_validates_when_function_constructor_is_unavailable() {
        let tool = tool(json!({
            "type": "object",
            "properties": { "count": { "type": "number" } },
            "required": ["count"],
        }));
        let tool_call = tool_call(json!({ "count": "42" }));

        assert_eq!(
            validate_tool_arguments(&tool, &tool_call).unwrap(),
            json!({ "count": 42 })
        );
    }

    #[test]
    fn coerces_serialized_plain_json_schemas_like_typebox_schemas() {
        let passing_cases = [
            (json!({ "type": "number" }), json!("42"), json!(42)),
            (json!({ "type": "number" }), json!(true), json!(1)),
            (json!({ "type": "number" }), json!(null), json!(0)),
            (json!({ "type": "integer" }), json!("42"), json!(42)),
            (json!({ "type": "boolean" }), json!("true"), json!(true)),
            (json!({ "type": "boolean" }), json!("false"), json!(false)),
            (json!({ "type": "boolean" }), json!(1), json!(true)),
            (json!({ "type": "boolean" }), json!(0), json!(false)),
            // TypeBox's conversion rules come first: null is "null" for a required string.
            (json!({ "type": "string" }), json!(null), json!("null")),
            (json!({ "type": "string" }), json!(true), json!("true")),
            (json!({ "type": "null" }), json!(""), json!(null)),
            (json!({ "type": "null" }), json!(0), json!(null)),
            (json!({ "type": "null" }), json!(false), json!(null)),
            (
                json!({ "type": ["number", "string"] }),
                json!("1"),
                json!("1"),
            ),
            (
                json!({ "type": ["boolean", "number"] }),
                json!("1"),
                json!(1),
            ),
            (json!({ "type": "boolean" }), json!("1"), json!(true)),
            (json!({ "type": "boolean" }), json!("0"), json!(false)),
            (json!({ "type": "null" }), json!("null"), json!(null)),
            (json!({ "type": "integer" }), json!("42.1"), json!(42)),
            (
                json!({ "type": "array", "items": { "type": "number" } }),
                json!("7"),
                json!([7]),
            ),
        ];

        for (schema, input, expected) in passing_cases {
            let (tool, tool_call) =
                create_tool_call_with_plain_schema(schema.clone(), input.clone());
            assert_eq!(
                validate_tool_arguments(&tool, &tool_call).unwrap(),
                json!({ "value": expected }),
                "schema {schema}, input {input}"
            );
        }
    }

    #[test]
    fn treats_null_as_omission_for_optional_non_nullable_properties() {
        let tool = tool(json!({
            "type": "object",
            "properties": {
                "path": { "type": "string" },
                "offset": { "type": "number" },
                "nullable": { "anyOf": [{ "type": "string" }, { "type": "null" }] },
                "metadata": {
                    "type": "object",
                    "properties": { "enabled": { "type": "boolean" } },
                },
            },
            "required": ["path", "metadata"],
        }));
        let tool_call = tool_call(json!({
            "path": "file.txt",
            "offset": null,
            "nullable": null,
            "metadata": { "enabled": null },
        }));

        assert_eq!(
            validate_tool_arguments(&tool, &tool_call).unwrap(),
            json!({
                "path": "file.txt",
                "nullable": null,
                "metadata": {},
            })
        );
    }

    #[test]
    fn preserves_optional_nulls_whose_referenced_schema_is_nullable() {
        let tool = tool(json!({
            "type": "object",
            "properties": { "value": { "$ref": "#/$defs/value" } },
            "$defs": { "value": { "anyOf": [{ "type": "number" }, { "type": "null" }] } },
        }));
        let tool_call = tool_call(json!({ "value": null }));

        assert_eq!(
            validate_tool_arguments(&tool, &tool_call).unwrap(),
            json!({ "value": null })
        );
    }

    #[test]
    fn preserves_a_value_that_already_matches_a_nullable_union_arm() {
        let tool = tool(json!({
            "type": "object",
            "properties": {
                "value": { "anyOf": [{ "type": "number" }, { "type": "null" }] },
            },
            "required": ["value"],
        }));
        let tool_call = tool_call(json!({ "value": null }));

        assert_eq!(
            validate_tool_arguments(&tool, &tool_call).unwrap(),
            json!({ "value": null })
        );
    }

    #[test]
    fn preserves_a_value_that_already_matches_a_oneof_nullable_union_arm() {
        let (tool, tool_call) = create_tool_call_with_plain_schema(
            json!({ "oneOf": [{ "type": "number" }, { "type": "null" }] }),
            json!(null),
        );

        assert_eq!(
            validate_tool_arguments(&tool, &tool_call).unwrap(),
            json!({ "value": null })
        );
    }

    #[test]
    fn still_coerces_nullable_unions_when_the_original_value_does_not_match_any_arm() {
        let (tool, tool_call) = create_tool_call_with_plain_schema(
            json!({ "anyOf": [{ "type": "number" }, { "type": "null" }] }),
            json!("42"),
        );

        assert_eq!(
            validate_tool_arguments(&tool, &tool_call).unwrap(),
            json!({ "value": 42 })
        );
    }

    #[test]
    fn accepts_null_for_nullable_array_schemas_with_items() {
        let (tool, tool_call) = create_tool_call_with_plain_schema(
            json!({ "type": ["array", "null"], "items": { "type": "string" } }),
            json!(null),
        );
        assert_eq!(
            validate_tool_arguments(&tool, &tool_call).unwrap(),
            json!({ "value": null })
        );
    }

    #[test]
    fn rejects_invalid_coercions_for_serialized_plain_json_schemas() {
        let failing_cases = [
            (json!({ "type": "boolean" }), json!("yes")),
            (json!({ "type": "number" }), json!("abc")),
            (json!({ "type": "null" }), json!("nil")),
            (json!({ "type": "integer" }), json!("4x")),
        ];

        for (schema, input) in failing_cases {
            let (tool, tool_call) =
                create_tool_call_with_plain_schema(schema.clone(), input.clone());
            let error = validate_tool_arguments(&tool, &tool_call).expect_err("validation fails");
            assert!(
                error.to_string().contains("Validation failed"),
                "schema {schema}, input {input}: {error}"
            );
        }
    }

    #[test]
    fn lists_pi_schema_s_errors_then_the_arguments_it_received() {
        let (tool, tool_call) =
            create_tool_call_with_plain_schema(json!({ "type": "number" }), json!("many"));
        let error = validate_tool_arguments(&tool, &tool_call).expect_err("validation fails");
        assert!(error.to_string().contains(
            "Validation failed for tool \"echo\":\n  - value: expected number, got string\n\nReceived arguments:\n{\n  \"value\": \"many\"\n}"
        ));
    }

    #[test]
    fn reports_a_missing_required_property_at_the_property() {
        let (tool, mut tool_call) =
            create_tool_call_with_plain_schema(json!({ "type": "string" }), json!("x"));
        tool_call.arguments = serde_json::Map::new().into();
        let error = validate_tool_arguments(&tool, &tool_call).expect_err("validation fails");
        assert!(error.to_string().contains("  - value: missing"), "{error}");
    }

    // Upstream checks that the result is another object than `toolCall.arguments`. A Rust result is always its own
    // value; the check is that changing it leaves the tool call as it was.
    #[test]
    fn returns_a_copy_of_the_arguments_also_when_nothing_is_coerced() {
        let (tool, tool_call) =
            create_tool_call_with_plain_schema(json!({ "type": "string" }), json!("x"));
        let mut args = validate_tool_arguments(&tool, &tool_call).unwrap();
        assert_eq!(args, json!({ "value": "x" }));
        args["value"] = json!("changed");
        assert_eq!(tool_call.arguments["value"].to_value(), json!("x"));
    }

    // #10897
    #[test]
    fn reports_malformed_arguments_json_instead_of_validating_empty_arguments() {
        let tool = tool(json!({
            "type": "object",
            "properties": { "value": { "type": "string" } },
        }));
        let mut tool_call = tool_call(json!({}));
        tool_call.arguments_error = Some("Unexpected token".to_owned());

        let error = validate_tool_arguments(&tool, &tool_call).expect_err("validation fails");
        assert!(
            error
                .to_string()
                .contains("Invalid arguments for tool \"echo\": Unexpected token"),
            "{error}"
        );
    }
}
