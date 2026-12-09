use std::sync::Arc;

use pi_durable_rs_codemode::types::CodemodeToolExecute;
use pi_durable_rs_codemode::{
    CodemodeTool, CodemodeToolDeclaration, RenderDeclarationsOptions, RenderToolSignatureOptions,
    SchemaToTypeOptions, describe_tool_output, render_declarations, render_tool_sample,
    render_tool_signature, resolve_schema_ref, schema_to_type,
};
use serde_json::Value;

fn execute() -> CodemodeToolExecute {
    Arc::new(|_args, _context| Box::pin(async { Ok(None) }))
}

fn schema_to_type_default(schema: Value) -> String {
    schema_to_type(&schema, SchemaToTypeOptions::default())
}

fn schema_to_type_max(schema: &Value, max_chars: usize) -> String {
    schema_to_type(
        schema,
        SchemaToTypeOptions {
            max_chars: Some(max_chars),
        },
    )
}

mod schematotype {
    use pretty_assertions::assert_eq;
    use serde_json::{Map, Value, json};

    use super::{schema_to_type_default, schema_to_type_max};

    #[test]
    fn renders_primitives_literals_and_unions() {
        assert_eq!(
            schema_to_type_default(json!({ "type": "string" })),
            "string"
        );
        assert_eq!(
            schema_to_type_default(json!({ "type": "integer" })),
            "number"
        );
        assert_eq!(
            schema_to_type_default(json!({ "type": ["string", "null"] })),
            "string | null"
        );
        assert_eq!(schema_to_type_default(json!({ "const": "a" })), "\"a\"");
        assert_eq!(
            schema_to_type_default(json!({ "enum": ["a", 1, null] })),
            "\"a\" | 1 | null"
        );
        assert_eq!(
            schema_to_type_default(
                json!({ "anyOf": [{ "type": "string" }, { "type": "number" }] })
            ),
            "string | number"
        );
        assert_eq!(
            schema_to_type_default(json!({ "anyOf": [{ "type": "string" }, {}] })),
            "unknown"
        );
        assert_eq!(
            schema_to_type_default(
                json!({ "allOf": [{ "anyOf": [{ "type": "string" }, { "type": "number" }] }, { "const": 1 }] })
            ),
            "(string | number) & 1"
        );
        assert_eq!(
            schema_to_type_default(json!({ "$ref": "#/defs/x" })),
            "unknown"
        );
        assert_eq!(schema_to_type_default(json!(true)), "unknown");
        assert_eq!(schema_to_type_default(json!(false)), "never");
    }

    #[test]
    fn renders_objects_on_one_line_with_sorted_properties() {
        assert_eq!(
            schema_to_type_default(json!({
                "type": "object",
                "properties": { "city": { "type": "string" }, "max-lines": { "type": "number" } },
                "required": ["city"],
                "additionalProperties": false,
            })),
            "{ city: string; \"max-lines\"?: number; }"
        );
        assert_eq!(
            schema_to_type_default(
                json!({ "type": "object", "additionalProperties": { "type": "number" } })
            ),
            "{ [key: string]: number; }"
        );
        assert_eq!(
            schema_to_type_default(json!({ "type": "object" })),
            "{ [key: string]: unknown; }"
        );
        assert_eq!(
            schema_to_type_default(
                json!({ "type": "object", "properties": {}, "additionalProperties": false })
            ),
            "{}"
        );
    }

    #[test]
    fn puts_property_descriptions_on_comment_lines() {
        assert_eq!(
            schema_to_type_default(json!({
                "type": "object",
                "properties": {
                    "weather": {
                        "type": "array",
                        "description": "look up weather for a given list of locations",
                        "items": { "type": "object", "properties": { "location": { "type": "string" } }, "required": ["location"] },
                    },
                },
                "required": ["weather"],
            })),
            "{\n  // look up weather for a given list of locations\n  weather: Array<{ location: string; }>;\n}"
        );
        assert_eq!(
            schema_to_type_default(json!({
                "type": "object",
                "properties": {
                    "outer": {
                        "type": "object",
                        "description": "Outer",
                        "properties": { "inner": { "type": "string", "description": "Inner" } },
                    },
                },
            })),
            "{\n  // Outer\n  outer?: {\n    // Inner\n    inner?: string;\n  };\n}"
        );
    }

    // https://github.com/earendil-works/pi/issues/10707
    #[test]
    fn puts_constraints_the_type_cannot_express_on_property_comment_lines() {
        assert_eq!(
            schema_to_type_default(json!({
                "type": "object",
                "properties": {
                    "timeoutMs": {
                        "type": "integer",
                        "minimum": 0,
                        "maximum": 30000,
                        "default": 0,
                        "description": "Wait in milliseconds.",
                    },
                    "id": { "type": "string", "pattern": "^[a-z]+$", "maxLength": 8 },
                    "tags": { "type": "array", "items": { "type": "string" }, "maxItems": 5, "uniqueItems": true, "deprecated": true },
                    "name": { "type": "string" },
                },
                "required": ["id"],
            })),
            [
                "{",
                "  // @maxLength 8 @pattern ^[a-z]+$",
                "  id: string;",
                "  name?: string;",
                "  // @maxItems 5 @uniqueItems @deprecated",
                "  tags?: Array<string>;",
                "  // Wait in milliseconds.",
                "  // @integer @minimum 0 @maximum 30000 @default 0",
                "  timeoutMs?: number;",
                "}",
            ]
            .join("\n")
        );
    }

    #[test]
    fn reads_constraints_of_optional_fields_from_the_non_null_branch() {
        // Pydantic's `limit: int | None = Field(None, ge=1, le=100)`.
        assert_eq!(
            schema_to_type_default(json!({
                "type": "object",
                "properties": {
                    "limit": {
                        "anyOf": [{ "type": "integer", "minimum": 1, "maximum": 100 }, { "type": "null" }],
                        "default": null,
                        "title": "Limit",
                    },
                },
            })),
            "{\n  // @integer @minimum 1 @maximum 100\n  limit?: number | null;\n}"
        );
        // Constraints of the property and the branch both apply.
        assert_eq!(
            schema_to_type_default(json!({
                "type": "object",
                "properties": {
                    "n": {
                        "anyOf": [{ "type": "integer", "minimum": 10, "maximum": 50, "format": "int32" }, { "type": "null" }],
                        "minimum": 0,
                        "maximum": 20,
                        "format": "port",
                    },
                },
            })),
            "{\n  // @integer @minimum 10 @maximum 20 @format port @format int32\n  n?: number | null;\n}"
        );
    }

    #[test]
    fn reads_draft_04_boolean_exclusive_bounds() {
        assert_eq!(
            schema_to_type_default(json!({
                "type": "object",
                "properties": {
                    "n": { "type": "integer", "minimum": 0, "exclusiveMinimum": true, "maximum": 10, "exclusiveMaximum": false },
                    "m": { "anyOf": [{ "type": "number", "maximum": 5, "exclusiveMaximum": true }, { "type": "null" }], "maximum": 8 },
                },
            })),
            [
                "{",
                "  // @maximum 8 @exclusiveMaximum 5",
                "  m?: number | null;",
                "  // @integer @exclusiveMinimum 0 @maximum 10",
                "  n?: number;",
                "}",
            ]
            .join("\n")
        );
    }

    #[test]
    fn leaves_out_long_tags_and_escapes_line_terminators() {
        assert_eq!(
            schema_to_type_default(json!({
                "type": "object",
                "properties": { "config": { "type": "object", "default": { "text": "x".repeat(100) } } },
            })),
            "{ config?: { [key: string]: unknown; }; }"
        );
        assert_eq!(
            schema_to_type_default(json!({
                "type": "object",
                "properties": {
                    "sep": { "type": "string", "pattern": "^[\r\n\u{2028}\u{2029}]$", "default": "\u{2028}", "description": "a\u{2028}b" },
                },
            })),
            [
                "{",
                "  // a",
                "  // b",
                "  // @pattern ^[\\u000d\\u000a\\u2028\\u2029]$ @default \"\\u2028\"",
                "  sep?: string;",
                "}",
            ]
            .join("\n")
        );
    }

    #[test]
    fn drops_constraint_tags_before_rendering_a_type_over_the_budget_as_unknown() {
        let schema =
            json!({ "type": "object", "properties": { "n": { "type": "integer", "minimum": 1 } } });
        assert_eq!(
            schema_to_type_default(schema.clone()),
            "{\n  // @integer @minimum 1\n  n?: number;\n}"
        );
        assert_eq!(schema_to_type_max(&schema, 20), "{ n?: number; }");
        assert_eq!(schema_to_type_max(&schema, 10), "unknown");
    }

    #[test]
    fn resolves_local_references_and_stops_at_recursive_ones() {
        let schema = json!({
            "type": "object",
            "properties": {
                "item": { "$ref": "#/$defs/Item" },
                "legacy": { "$ref": "#/definitions/Legacy" },
                "remote": { "$ref": "https://example.com/schema.json" },
            },
            "required": ["item"],
            "$defs": {
                "Item": {
                    "type": "object",
                    "properties": { "id": { "type": "string" }, "parent": { "$ref": "#/$defs/Item" } },
                    "required": ["id"],
                },
            },
            "definitions": { "Legacy": { "enum": ["a", "b"] } },
        });
        assert_eq!(
            schema_to_type_default(schema),
            "{ item: { id: string; parent?: unknown; }; legacy?: \"a\" | \"b\"; remote?: unknown; }"
        );
    }

    #[test]
    fn renders_arrays_and_tuples() {
        assert_eq!(
            schema_to_type_default(json!({ "type": "array", "items": { "type": "string" } })),
            "Array<string>"
        );
        assert_eq!(
            schema_to_type_default(
                json!({ "type": "array", "prefixItems": [{ "type": "string" }, { "type": "number" }] })
            ),
            "[string, number]"
        );
        assert_eq!(
            schema_to_type_default(json!({ "type": "array" })),
            "unknown[]"
        );
    }

    #[test]
    fn renders_types_over_the_budget_as_unknown() {
        let mut properties = Map::new();
        for i in 0..50 {
            properties.insert(format!("field{i}"), json!({ "type": "string" }));
        }
        let schema = json!({ "type": "object", "properties": Value::Object(properties) });
        assert_eq!(schema_to_type_max(&schema, 100), "unknown");
        assert!(schema_to_type_default(schema).contains("field49?: string;"));
    }
}

mod resolveschemaref {
    use serde_json::{Value, json};

    use super::resolve_schema_ref;

    fn root() -> Value {
        let item = json!({ "type": "string" });
        json!({ "$defs": { "item": item, "a/b": item, "c~d": item, "e f": item } })
    }

    #[test]
    fn resolves_local_references_with_escaped_segments() {
        let root = root();
        let defs = &root["$defs"];
        assert!(std::ptr::eq(resolve_schema_ref("#", &root).unwrap(), &root));
        assert!(std::ptr::eq(
            resolve_schema_ref("#/$defs/item", &root).unwrap(),
            &defs["item"]
        ));
        assert!(std::ptr::eq(
            resolve_schema_ref("#/$defs/a~1b", &root).unwrap(),
            &defs["a/b"]
        ));
        assert!(std::ptr::eq(
            resolve_schema_ref("#/$defs/c~0d", &root).unwrap(),
            &defs["c~d"]
        ));
        assert!(std::ptr::eq(
            resolve_schema_ref("#/$defs/e%20f", &root).unwrap(),
            &defs["e f"]
        ));
    }

    #[test]
    fn returns_undefined_for_remote_missing_and_malformed_references() {
        let root = root();
        assert_eq!(resolve_schema_ref("other.json#/$defs/item", &root), None);
        assert_eq!(resolve_schema_ref("#/$defs/missing", &root), None);
        assert_eq!(resolve_schema_ref("#/$defs/%E0%A4%A", &root), None);
    }
}

mod describetooloutput {
    use pretty_assertions::assert_eq;
    use serde_json::json;

    use super::describe_tool_output;

    #[test]
    fn names_nothing_for_a_string_an_objects_fields_one_level_deep_with_const_values_and_union_variants_fields()
     {
        assert_eq!(
            describe_tool_output("t", Some(&json!({ "type": "string" }))),
            None
        );
        let result = json!({
            "type": "object",
            "properties": {
                "kind": { "const": "page" },
                "items": { "type": "array" },
                "meta": { "type": "object", "properties": { "next": { "type": "string" } }, "required": ["next"] },
            },
            "required": ["kind", "items"],
        });
        assert_eq!(
            describe_tool_output("t", Some(&result)).as_deref(),
            Some("`{ kind: \"page\", items, meta?: { next } }`")
        );
        let with_defs = json!({
            "anyOf": [{ "$ref": "#/$defs/Ok" }, { "type": "object", "properties": { "error": { "type": "string" } } }],
            "$defs": { "Ok": { "type": "object", "properties": { "value": {} }, "required": ["value"] } },
        });
        assert_eq!(
            describe_tool_output("t", Some(&with_defs)).as_deref(),
            Some("`{ value } | { error? }`")
        );
    }

    #[test]
    fn renders_a_short_type_whole_and_points_to_api_for_a_long_one() {
        // #11501
        assert_eq!(
            describe_tool_output("count", Some(&json!({ "type": "number" }))).as_deref(),
            Some("`number`")
        );
        let entries = json!({
            "type": "array",
            "items": { "type": "object", "properties": { "id": { "type": "string", "description": "Id" } } },
        });
        assert_eq!(
            describe_tool_output("entries", Some(&entries)).as_deref(),
            Some("a value; `await api(\"entries\")` shows its type")
        );
    }
}

mod tool_declarations {
    use pretty_assertions::assert_eq;
    use serde_json::json;

    use super::{
        CodemodeToolDeclaration, RenderToolSignatureOptions, render_tool_sample,
        render_tool_signature,
    };

    #[test]
    fn renders_signatures_with_normalized_identifiers() {
        let input_schema = json!({
            "type": "object",
            "properties": { "city": { "type": "string" } },
            "required": ["city"],
            "additionalProperties": false,
        });
        let output_schema = json!({ "type": "object", "properties": { "ok": { "type": "boolean" } }, "required": ["ok"] });
        assert_eq!(
            render_tool_signature(
                &CodemodeToolDeclaration {
                    name: "hidden-dynamic-tool",
                    input_schema: Some(&input_schema),
                    output_schema: Some(&output_schema),
                    ..CodemodeToolDeclaration::default()
                },
                RenderToolSignatureOptions::default()
            ),
            "hidden_dynamic_tool(args: { city: string; }): Promise<{ ok: boolean; }>;"
        );
        assert_eq!(
            render_tool_signature(
                &CodemodeToolDeclaration {
                    name: "free",
                    ..CodemodeToolDeclaration::default()
                },
                RenderToolSignatureOptions::default()
            ),
            "free(args: unknown): Promise<unknown>;"
        );
    }

    #[test]
    fn renders_output_schemas_shaped_like_an_mcp_calltoolresult_as_plain_types() {
        let output_schema = json!({
            "type": "object",
            "properties": {
                "content": { "type": "array", "items": { "type": "object" } },
                "isError": { "type": "boolean" },
                "_meta": { "type": "object" },
            },
            "required": ["content"],
        });
        let input_schema = json!({ "type": "object", "properties": {} });
        assert_eq!(
            render_tool_signature(
                &CodemodeToolDeclaration {
                    name: "plain",
                    input_schema: Some(&input_schema),
                    output_schema: Some(&output_schema),
                    ..CodemodeToolDeclaration::default()
                },
                RenderToolSignatureOptions::default()
            ),
            "plain(args: { [key: string]: unknown; }): Promise<{ _meta?: { [key: string]: unknown; }; content: Array<{ [key: string]: unknown; }>; isError?: boolean; }>;"
        );
    }

    #[test]
    fn renders_the_per_tool_sample() {
        let input_schema = json!({ "type": "string" });
        assert_eq!(
            render_tool_sample(
                &CodemodeToolDeclaration {
                    name: "foo",
                    description: Some("bar"),
                    input_schema: Some(&input_schema),
                    output_schema: None,
                },
                RenderToolSignatureOptions::default()
            ),
            "bar\n\ncodemode tool declaration:\n```ts\ndeclare const tools: { foo(args: string): Promise<unknown>; };\n```"
        );
    }
}

mod renderdeclarations {
    use pretty_assertions::assert_eq;
    use serde_json::json;

    use super::{CodemodeTool, RenderDeclarationsOptions, execute, render_declarations};

    #[test]
    fn renders_tools_and_globals() {
        let text = render_declarations(RenderDeclarationsOptions {
            tools: &[
                CodemodeTool {
                    description: Some("Read a file.\nSecond line.".to_owned()),
                    input_schema: Some(
                        json!({ "type": "object", "properties": { "path": { "type": "string" } }, "required": ["path"] }),
                    ),
                    output_schema: Some(json!({ "type": "string" })),
                    ..CodemodeTool::new("read", execute())
                },
                CodemodeTool::new("remote-api", execute()),
            ],
            globals: &[CodemodeTool {
                description: Some("Attach it.".to_owned()),
                input_schema: Some(json!({ "type": "string" })),
                ..CodemodeTool::new("attach", execute())
            }],
        });
        assert_eq!(
            text,
            [
                "declare const tools: {",
                "  /**",
                "   * Read a file.",
                "   * Second line.",
                "   */",
                "  read(args: { path: string; }): Promise<string>;",
                "  remote_api(args: unknown): Promise<unknown>;",
                "};",
                "",
                "/** Attach it. */",
                "declare function attach(args: string): Promise<unknown>;",
            ]
            .join("\n")
        );
    }

    #[test]
    fn renders_namespaced_globals_and_explicit_signatures() {
        let text = render_declarations(RenderDeclarationsOptions {
            tools: &[],
            globals: &[
                CodemodeTool {
                    description: Some("List models.".to_owned()),
                    signature: Some("(type: string): Promise<string[]>".to_owned()),
                    ..CodemodeTool::new("models.list", execute())
                },
                CodemodeTool {
                    input_schema: Some(json!({ "type": "string" })),
                    ..CodemodeTool::new("models.get", execute())
                },
                CodemodeTool {
                    signature: Some("(): void".to_owned()),
                    ..CodemodeTool::new("plain", execute())
                },
            ],
        });
        assert_eq!(
            text,
            [
                "declare function plain(): void;",
                "",
                "declare const models: {",
                "  /** List models. */",
                "  list(type: string): Promise<string[]>;",
                "  get(args: string): Promise<unknown>;",
                "};",
            ]
            .join("\n")
        );
    }

    #[test]
    fn escapes_comment_terminators_in_descriptions() {
        let text = render_declarations(RenderDeclarationsOptions {
            tools: &[CodemodeTool {
                description: Some("a */ b".to_owned()),
                ..CodemodeTool::new("x", execute())
            }],
            globals: &[],
        });
        assert!(text.contains("/** a *\\/ b */"));
    }
}
