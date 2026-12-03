//! Port of packages/schema/test/validator.test.ts at upstream 0b251093e.
//!
//! compile() and Validator: checks, errors, values, options and schemas from other sources.
//!
//! Values are `serde_json::Value`, which has no `undefined`, bigint, Uint8Array, NaN, Infinity or lone surrogate.
//! A property set to `undefined` is an absent property in Rust; the assertions on values Rust cannot hold are left
//! out with a comment, and cases made only of them are skipped as js-only. TypeBox schemas are the JSON TypeBox
//! 1.3.27 emits (`JSON.stringify` of the builder's result); a bigint bound is a plain number in Rust.

use pi_schema::formats::FORMATS;
use pi_schema::types::UnresolvedRefs;
use pi_schema::{CompileOptions, Draft, ParseResult, ValidationError, Validator, compile};
use serde_json::{Value, json};

fn compiled(schema: &Value) -> Validator {
    compile(schema, &CompileOptions::default()).unwrap()
}

fn with_formats() -> CompileOptions {
    CompileOptions {
        formats: Some(FORMATS.clone()),
        ..CompileOptions::default()
    }
}

fn rejecting() -> CompileOptions {
    CompileOptions {
        unresolved_refs: Some(UnresolvedRefs::Reject),
        ..CompileOptions::default()
    }
}

fn compile_error(schema: &Value) -> String {
    match compile(schema, &CompileOptions::default()) {
        Ok(_) => panic!("{schema} compiled"),
        Err(error) => error.to_string(),
    }
}

fn error(path: &str, keyword: &str, message: &str) -> ValidationError {
    ValidationError {
        path: path.into(),
        keyword: keyword.into(),
        message: message.into(),
    }
}

fn read() -> Value {
    json!({
        "type": "object",
        "properties": { "path": { "type": "string" }, "offset": { "type": "integer", "minimum": 1 } },
        "required": ["path"],
        "additionalProperties": false,
    })
}

fn block() -> Value {
    json!({
        "anyOf": [
            {
                "type": "object",
                "properties": { "kind": { "const": "text" }, "text": { "type": "string" } },
                "required": ["kind", "text"],
                "additionalProperties": false,
            },
            {
                "type": "object",
                "properties": { "kind": { "const": "image" }, "width": { "type": "integer", "minimum": 0 } },
                "required": ["kind", "width"],
                "additionalProperties": false,
            },
        ],
    })
}

mod errors {
    use super::*;

    #[test]
    fn reports_a_missing_field_and_an_unknown_field_at_the_field() {
        assert_eq!(
            compiled(&read())
                .errors(&json!({ "offset": 0, "extra": true }))
                .unwrap(),
            vec![
                error("/path", "required", "missing"),
                error("/offset", "minimum", "expected >= 1"),
                error("/extra", "additionalProperties", "unknown field"),
            ]
        );
    }

    #[test]
    fn is_empty_for_a_valid_value() {
        assert_eq!(
            compiled(&read())
                .errors(&json!({ "path": "a.ts" }))
                .unwrap(),
            vec![]
        );
    }

    #[test]
    fn reports_the_branch_a_tagged_union_s_tag_selects() {
        let validator = compiled(&json!({ "type": "array", "items": block() }));
        assert_eq!(
            validator
                .errors(&json!([{ "kind": "text", "text": "a" }, { "kind": "image", "width": -1 }]))
                .unwrap(),
            vec![error("/1/width", "minimum", "expected >= 0")]
        );
        assert_eq!(
            validator.errors(&json!([{ "kind": "video" }])).unwrap(),
            vec![error(
                "/0/kind",
                "anyOf",
                r#"expected one of ["text","image"]"#
            )]
        );
    }

    #[test]
    fn escapes_and_in_paths_as_json_pointer_does() {
        let validator =
            compiled(&json!({ "type": "object", "properties": { "a/b~c": { "type": "string" } } }));
        assert_eq!(
            validator.errors(&json!({ "a/b~c": 1 })).unwrap(),
            vec![error("/a~1b~0c", "type", "expected string, got integer")]
        );
    }

    #[test]
    fn follows_ref_into_the_referenced_schema() {
        let validator = compiled(&json!({
            "$defs": { "point": { "type": "object", "properties": { "x": { "type": "number" } }, "required": ["x"] } },
            "type": "array",
            "items": { "$ref": "#/$defs/point" },
        }));
        assert_eq!(
            validator.errors(&json!([{ "x": 1 }, {}])).unwrap(),
            vec![error("/1/x", "required", "missing")]
        );
    }
}

mod values {
    use super::*;

    #[test]
    fn treats_a_property_set_to_undefined_as_absent() {
        // A property set to undefined is an absent property in Rust.
        let validator = compiled(&read());
        assert!(validator.check(&json!({ "path": "a.ts" })).unwrap());
        assert!(!validator.check(&json!({})).unwrap());
    }

    #[test]
    fn checks_bytes_as_uint8array_with_length_bounds() {
        // No serde_json::Value is a Uint8Array, so only the assertion on an array remains.
        let validator = compiled(
            &json!({ "type": "object", "properties": { "data": { "type": "bytes", "maxLength": 4 } } }),
        );
        assert!(!validator.check(&json!({ "data": [1, 2] })).unwrap());
    }

    // skip: does not treat bytes as an object: js-only: a Uint8Array has no serde_json::Value, so no value can be both bytes and an object

    #[test]
    fn checks_properties_named_like_object_prototype_members_as_own_properties() {
        let validator = compiled(&json!({
            "type": "object",
            "properties": { "constructor": { "type": "string" }, "toString": { "type": "number" } },
            "required": ["constructor"],
            "additionalProperties": false,
        }));
        assert!(!validator.check(&json!({})).unwrap());
        assert!(validator.check(&json!({ "constructor": "a" })).unwrap());
        assert!(
            !validator
                .check(&json!({ "constructor": "a", "toString": "b" }))
                .unwrap()
        );
    }

    #[test]
    fn does_not_accept_every_value_for_a_type_named_like_an_object_prototype_member() {
        assert!(
            !compiled(&json!({ "type": "constructor" }))
                .check(&json!(1))
                .unwrap()
        );
    }

    // skip: rejects NaN and Infinity as a number or an integer, with or without bounds, as TypeBox does: js-only: a serde_json::Value number is always finite, so NaN and Infinity cannot reach a check. The one wire source is a tool argument such as 1e400, which JSON.parse reads as Infinity and the validator rejects; Rust's json_parse rejects the number itself (pi-js json_parse.rs, accepted by David on 2026-12-03)

    #[test]
    fn checks_a_detached_check_function() {
        let check = compiled(&read()).check_fn();
        let values = [json!({ "path": "a" }), json!({ "path": 1 })];
        let valid: Vec<&Value> = values.iter().filter(|v| check(v).unwrap()).collect();
        assert_eq!(valid, vec![&json!({ "path": "a" })]);
    }
}

mod options {
    use super::*;

    #[test]
    fn treats_format_as_an_annotation_unless_formats_are_given() {
        let schema = json!({ "type": "string", "format": "email" });
        assert!(compiled(&schema).check(&json!("not an email")).unwrap());
        assert!(
            !compile(&schema, &with_formats())
                .unwrap()
                .check(&json!("not an email"))
                .unwrap()
        );
        assert!(
            compile(&schema, &with_formats())
                .unwrap()
                .check(&json!("a@example.com"))
                .unwrap()
        );
    }

    #[test]
    fn resolves_ref_to_registered_documents() {
        let point = json!({ "type": "object", "properties": { "x": { "type": "number" } }, "required": ["x"] });
        let options = CompileOptions {
            schemas: Some(
                [("https://example.com/point.json".to_string(), point)]
                    .into_iter()
                    .collect(),
            ),
            ..CompileOptions::default()
        };
        let validator = compile(
            &json!({ "$ref": "https://example.com/point.json" }),
            &options,
        )
        .unwrap();
        assert!(validator.check(&json!({ "x": 1 })).unwrap());
        assert!(!validator.check(&json!({})).unwrap());
    }

    #[test]
    fn throws_for_a_ref_that_names_nothing() {
        assert!(
            compile_error(&json!({ "$ref": "https://example.com/missing.json" }))
                .contains("Unresolved $ref")
        );
        assert!(compile_error(&json!({ "$ref": "#/$defs/missing" })).contains("Unresolved $ref"));
    }

    #[test]
    fn applies_draft_7_semantics_ref_overrides_its_siblings() {
        let schema = json!({ "definitions": { "s": { "type": "string" } }, "$ref": "#/definitions/s", "maxLength": 1 });
        let draft7 = CompileOptions {
            draft: Some(Draft::Draft7),
            ..CompileOptions::default()
        };
        assert!(
            compile(&schema, &draft7)
                .unwrap()
                .check(&json!("ab"))
                .unwrap()
        );
        assert!(!compiled(&schema).check(&json!("ab")).unwrap());
    }
}

mod schemas {
    use super::*;

    #[test]
    fn compiles_typebox_schemas_as_they_are() {
        // Type.Object({ name: Type.String(), tags: Type.Array(Type.String()) })
        let validator = compiled(&json!({
            "type": "object",
            "required": ["name", "tags"],
            "properties": { "name": { "type": "string" }, "tags": { "type": "array", "items": { "type": "string" } } },
        }));
        assert!(
            validator
                .check(&json!({ "name": "a", "tags": [] }))
                .unwrap()
        );
        assert_eq!(
            validator
                .errors(&json!({ "name": "a", "tags": [1] }))
                .unwrap(),
            vec![error("/tags/0", "type", "expected string, got integer")]
        );
    }

    #[test]
    fn compiles_deep_frozen_schemas_and_never_modifies_a_schema() {
        // A Rust schema is borrowed immutably; the check that it stays the same is kept.
        let mut schema = block();
        schema["$defs"] = json!({ "s": { "type": "string", "pattern": "^a" } });
        let before = pi_js::stringify(&schema);
        let validator = compiled(&schema);
        assert!(
            validator
                .check(&json!({ "kind": "text", "text": "x" }))
                .unwrap()
        );
        assert_eq!(
            validator
                .errors(&json!({ "kind": "image", "width": -1 }))
                .unwrap()
                .len(),
            1
        );
        assert_eq!(pi_js::stringify(&schema), before);
    }

    #[test]
    fn compiles_a_recursive_schema() {
        let tree = json!({
            "type": "object",
            "properties": { "value": { "type": "number" }, "children": { "type": "array", "items": { "$ref": "#" } } },
            "required": ["value"],
        });
        let validator = compiled(&tree);
        assert!(validator.check(
            &json!({ "value": 1, "children": [{ "value": 2, "children": [{ "value": 3 }] }] })
        ).unwrap());
        assert_eq!(
            validator
                .errors(&json!({ "value": 1, "children": [{ "value": 2, "children": [{}] }] }))
                .unwrap(),
            vec![error("/children/0/children/0/value", "required", "missing")]
        );
    }

    // #11697
    #[test]
    fn applies_a_relative_root_id_once_when_resolving_local_references() {
        let schema = json!({
            "$id": "schemas/tool.json",
            "type": "object",
            "properties": { "count": { "$ref": "#/$defs/count" } },
            "required": ["count"],
            "$defs": { "count": { "type": "integer" } },
        });
        assert!(compiled(&schema).check(&json!({ "count": 2 })).unwrap());
        let validator = compile(&schema, &rejecting()).unwrap();
        assert!(validator.check(&json!({ "count": 2 })).unwrap());
        assert_eq!(
            validator.errors(&json!({ "count": "a" })).unwrap(),
            vec![error("/count", "type", "expected integer, got string")]
        );
        let coercing = CompileOptions {
            coerce: true,
            ..CompileOptions::default()
        };
        assert_eq!(
            compile(&schema, &coercing)
                .unwrap()
                .into_coercing()
                .unwrap()
                .parse(&json!({ "count": "2" }))
                .unwrap(),
            ParseResult::Ok {
                value: json!({ "count": 2 })
            }
        );
    }

    #[test]
    fn applies_a_relative_root_id_once_in_schemas_with_unevaluated_keywords() {
        let props = json!({
            "$id": "schemas/tool.json",
            "type": "object",
            "properties": { "count": { "$ref": "#/$defs/count" } },
            "$defs": { "count": { "type": "integer" } },
            "unevaluatedProperties": false,
        });
        let validator = compile(&props, &rejecting()).unwrap();
        assert!(validator.check(&json!({ "count": 2 })).unwrap());
        assert_eq!(
            validator
                .errors(&json!({ "count": 2, "extra": 1 }))
                .unwrap(),
            vec![error("/extra", "unevaluatedProperties", "unknown field")]
        );
        let items = json!({
            "$id": "schemas/list.json",
            "type": "array",
            "prefixItems": [{ "$ref": "#/$defs/count" }],
            "$defs": { "count": { "type": "integer" } },
            "unevaluatedItems": false,
        });
        assert!(
            compile(&items, &rejecting())
                .unwrap()
                .check(&json!([2]))
                .unwrap()
        );
        assert!(!compiled(&items).check(&json!([2, 3])).unwrap());
    }

    #[test]
    fn explains_errors_under_nested_resources_with_a_relative_id() {
        let cloned = json!({
            "$id": "https://example.com/root.json",
            "allOf": [{ "$ref": "#/$defs/child" }],
            "$defs": {
                "child": {
                    "$id": "schemas/tool.json",
                    "$ref": "#/$defs/props",
                    "unevaluatedProperties": false,
                    "$defs": { "props": { "properties": { "count": { "type": "integer" } } } },
                },
            },
        });
        assert_eq!(
            compiled(&cloned)
                .errors(&json!({ "count": 2, "extra": 1 }))
                .unwrap(),
            vec![error("/extra", "unevaluatedProperties", "unknown field")]
        );
        let branch = json!({
            "$id": "https://example.com/root.json",
            "anyOf": [
                { "$id": "a/b.json", "$ref": "#/$defs/n", "$defs": { "n": { "type": "integer" } } },
                { "type": "boolean" },
            ],
        });
        assert_eq!(
            compiled(&branch).errors(&json!({})).unwrap(),
            vec![error("", "type", "expected integer, got object")]
        );
    }

    #[test]
    fn throws_for_a_malformed_schema() {
        assert!(
            compile_error(&json!({ "properties": { "a": 1 } }))
                .contains("must be an object or a boolean")
        );
    }
}

mod unresolved_references {
    use super::*;

    fn dangling() -> Value {
        json!({ "type": "object", "properties": { "t": { "$ref": "#/definitions/Missing" } } })
    }

    fn external() -> Value {
        json!({ "type": "object", "properties": { "t": { "$ref": "https://example.com/schemas/t.json" } } })
    }

    #[test]
    fn throw_when_the_schema_compiles_by_default() {
        assert!(compile_error(&dangling()).contains("Unresolved $ref #/definitions/Missing"));
        assert!(
            compile_error(&external())
                .contains("Unresolved $ref https://example.com/schemas/t.json")
        );
    }

    #[test]
    fn reject_only_values_at_their_place_with_unresolvedrefs_reject() {
        for schema in [dangling(), external()] {
            let validator = compile(&schema, &rejecting()).unwrap();
            assert!(validator.check(&json!({})).unwrap());
            assert!(!validator.check(&json!({ "t": 1 })).unwrap());
        }
        assert_eq!(
            compile(&dangling(), &rejecting())
                .unwrap()
                .errors(&json!({ "t": 1 }))
                .unwrap(),
            vec![error(
                "/t",
                "$ref",
                "unresolved reference #/definitions/Missing"
            )]
        );
    }

    #[test]
    fn leave_values_at_their_place_uncoerced() {
        let options = CompileOptions {
            coerce: true,
            ..rejecting()
        };
        let validator = compile(&dangling(), &options)
            .unwrap()
            .into_coercing()
            .unwrap();
        assert_eq!(
            validator.parse(&json!({ "t": "1" })).unwrap(),
            ParseResult::Err {
                errors: vec![error(
                    "/t",
                    "$ref",
                    "unresolved reference #/definitions/Missing"
                )]
            }
        );
    }

    #[test]
    fn reject_a_typebox_ref_without_its_definition() {
        // Type.Object({ a: Type.Ref("A") })
        let schema =
            json!({ "type": "object", "required": ["a"], "properties": { "a": { "$ref": "A" } } });
        let validator = compile(&schema, &rejecting()).unwrap();
        assert_eq!(
            validator.errors(&json!({ "a": { "x": "1" } })).unwrap(),
            vec![error("/a", "$ref", "unresolved reference A")]
        );
    }
}

mod leaf_checks_inlined_by_object_and_array_loops {
    use super::*;

    // `new Uint8Array(1)` has no serde_json::Value and is left out of the values.
    fn leaves() -> Vec<(Value, Vec<Value>)> {
        vec![
            (
                json!({ "const": "a" }),
                vec![json!("a"), json!("b"), json!(1), json!(null)],
            ),
            (
                json!({ "const": null }),
                vec![json!(null), json!(0), json!(false), json!("null")],
            ),
            (
                json!({ "enum": ["a", 1, null] }),
                vec![
                    json!("a"),
                    json!(1),
                    json!(null),
                    json!("b"),
                    json!(2),
                    json!(true),
                ],
            ),
            (
                json!({ "type": ["string", "null"] }),
                vec![json!("a"), json!(null), json!(1), json!({}), json!([])],
            ),
            (
                json!({ "type": ["integer", "boolean"] }),
                vec![json!(1), json!(1.5), json!(true), json!("1")],
            ),
            (
                json!({ "type": ["number", "array"] }),
                vec![json!(1.5), json!(2), json!([]), json!({})],
            ),
            (
                json!({ "type": ["object", "bytes"] }),
                vec![json!({}), json!([]), json!(null)],
            ),
            (
                json!({ "anyOf": [{ "type": "string" }, { "type": "null" }] }),
                vec![json!("a"), json!(null), json!(1)],
            ),
            (
                json!({ "anyOf": [{ "type": "integer" }, { "type": "string", "minLength": 2 }] }),
                vec![json!(1), json!(1.5), json!("ab"), json!("a")],
            ),
            (
                json!({ "type": "integer", "minimum": 1, "exclusiveMaximum": 5 }),
                vec![
                    json!(1),
                    json!(4),
                    json!(5),
                    json!(0),
                    json!(2.5),
                    json!("2"),
                ],
            ),
            (
                json!({ "type": "number", "exclusiveMinimum": 0, "maximum": 1 }),
                vec![json!(0.5), json!(1), json!(0), json!(1.5), json!("0.5")],
            ),
            (
                json!({ "type": "integer", "multipleOf": 2 }),
                vec![json!(2), json!(3), json!(2.5)],
            ),
            (
                json!({ "type": "string", "minLength": 2, "maxLength": 3 }),
                vec![
                    json!("ab"),
                    json!("abc"),
                    json!("a"),
                    json!("abcd"),
                    json!("😀😀"),
                    json!(12),
                ],
            ),
            (
                json!({ "type": "string", "pattern": "^a+$" }),
                vec![json!("aa"), json!("ab"), json!(1)],
            ),
            (
                json!({ "minimum": 1 }),
                vec![json!(1), json!(0), json!("x"), json!(null)],
            ),
        ]
    }

    #[test]
    fn agree_with_the_standalone_check_as_a_property_a_pattern_property_and_an_item() {
        for (schema, values) in leaves() {
            let alone = compiled(&schema).check_fn();
            let closed = compiled(&json!({
                "type": "object",
                "properties": { "p": schema },
                "additionalProperties": false,
            }))
            .check_fn();
            let open = compiled(
                &json!({ "type": "object", "properties": { "p": schema }, "required": ["q"] }),
            )
            .check_fn();
            let items = compiled(&json!({ "type": "array", "items": schema })).check_fn();
            for v in values {
                let expected = alone(&v);
                assert_eq!(
                    [
                        closed(&json!({ "p": v })),
                        open(&json!({ "p": v, "q": 1 })),
                        items(&json!([v]))
                    ],
                    [expected, expected, expected],
                    "{}",
                    json!({ "schema": schema, "v": v })
                );
            }
        }
    }

    #[test]
    fn find_properties_in_any_order() {
        let check = compiled(&json!({
            "type": "object",
            "properties": {
                "a": { "const": 1 },
                "b": { "type": "string" },
                "c": { "type": "integer", "minimum": 0 },
            },
            "required": ["a", "c"],
            "additionalProperties": false,
        }))
        .check_fn();
        assert!(check(&json!({ "a": 1, "b": "x", "c": 0 })).unwrap());
        assert!(check(&json!({ "c": 0, "b": "x", "a": 1 })).unwrap());
        assert!(check(&json!({ "b": "x", "c": 0, "a": 1 })).unwrap());
        assert!(!check(&json!({ "a": 1, "c": 0, "a2": 1 })).unwrap());
        assert!(!check(&json!({ "c": -1, "a": 1 })).unwrap());
        assert!(!check(&json!({ "c": 0, "b": 1, "a": 1 })).unwrap());
        // `{ c: 0, b: undefined, a: 1 }`: `b` is absent in Rust.
        assert!(check(&json!({ "c": 0, "a": 1 })).unwrap());
        assert!(!check(&json!({ "c": 0, "b": "x" })).unwrap());
    }
}

mod string_lengths {
    use super::*;

    #[test]
    fn count_an_unpaired_high_surrogate_as_one_code_point_and_a_pair_as_one() {
        // "\ud800A", "\ud800" and "\udc00\ud800" hold lone surrogates, which a Rust string cannot; the pair stays.
        assert!(
            compiled(&json!({ "type": "string", "maxLength": 1 }))
                .check(&json!("😀"))
                .unwrap()
        );
        assert!(
            !compiled(&json!({ "type": "string", "minLength": 2 }))
                .check(&json!("😀"))
                .unwrap()
        );
    }
}

mod error_messages {
    use super::*;

    #[test]
    fn list_at_most_20_enum_values() {
        let values: Vec<Value> = (0..5000).map(|i| json!(format!("v{i}"))).collect();
        let validator = compiled(
            &json!({ "type": "object", "properties": { "e": { "type": "string", "enum": values } } }),
        );
        assert!(validator.check(&json!({ "e": "v4999" })).unwrap());
        let errors = validator.errors(&json!({ "e": "v5000" })).unwrap();
        let first: String = pi_js::stringify(&Value::Array(values[..20].to_vec()));
        assert_eq!(
            errors[0].message,
            format!(
                "expected one of {}, ... and 4980 more]",
                &first[..first.len() - 1]
            )
        );
        assert_eq!(
            compiled(&json!({ "enum": ["a", "b"] }))
                .errors(&json!("c"))
                .unwrap(),
            vec![error("", "enum", r#"expected one of ["a","b"]"#)]
        );
    }

    #[test]
    fn accept_a_10_000_value_enum() {
        let values: Vec<Value> = (0..10_000).map(|i| json!(format!("member{i}"))).collect();
        assert!(
            compiled(&json!({ "enum": values }))
                .check(&json!("member9999"))
                .unwrap()
        );
    }

    #[test]
    fn describe_contains_bounds_in_words() {
        let at = |schema: Value| {
            let mut full = json!({ "type": "array" });
            for (key, value) in schema.as_object().unwrap() {
                full[key] = value.clone();
            }
            compiled(&full)
                .errors(&json!(["a"]))
                .unwrap()
                .first()
                .map(|e| e.message.clone())
        };
        assert_eq!(
            at(json!({ "contains": { "type": "number" } })).as_deref(),
            Some("expected at least 1 matching item")
        );
        assert_eq!(
            at(json!({ "contains": { "type": "number" }, "minContains": 2 })).as_deref(),
            Some("expected at least 2 matching items")
        );
        assert_eq!(
            at(json!({ "contains": { "type": "string" }, "maxContains": 0, "minContains": 0 }))
                .as_deref(),
            Some("expected at most 0 matching items")
        );
        assert_eq!(
            at(json!({ "contains": { "type": "number" }, "minContains": 1, "maxContains": 3 }))
                .as_deref(),
            Some("expected between 1 and 3 matching items")
        );
    }

    #[test]
    fn blame_a_oneof_failure_on_the_branch_that_declares_most_of_the_object_s_properties() {
        let filter = json!({
            "type": "object",
            "properties": { "where": { "$ref": "#/$defs/F" } },
            "$defs": {
                "F": {
                    "oneOf": [
                        {
                            "type": "object",
                            "properties": { "field": { "type": "string" }, "eq": { "type": "string" } },
                            "required": ["field", "eq"],
                            "additionalProperties": false,
                        },
                        {
                            "type": "object",
                            "properties": { "and": { "type": "array", "items": { "$ref": "#/$defs/F" } } },
                            "required": ["and"],
                            "additionalProperties": false,
                        },
                    ],
                },
            },
        });
        assert_eq!(
            compiled(&filter)
                .errors(&json!({ "where": { "and": [{ "field": "a", "eq": 1, "x": 2 }] } }))
                .unwrap(),
            vec![
                error("/where/and/0/eq", "type", "expected string, got integer"),
                error("/where/and/0/x", "additionalProperties", "unknown field"),
            ]
        );
    }

    #[test]
    fn explain_one_object_reached_through_the_same_reference_at_two_paths_at_each_path() {
        let schema = json!({
            "type": "object",
            "properties": { "a": { "$ref": "#/$defs/P" }, "b": { "$ref": "#/$defs/P" } },
            "$defs": { "P": { "type": "object", "properties": { "n": { "type": "integer" } } } },
        });
        let shared = json!({ "n": "x" });
        assert_eq!(
            compiled(&schema)
                .errors(&json!({ "a": shared, "b": shared }))
                .unwrap(),
            vec![
                error("/a/n", "type", "expected integer, got string"),
                error("/b/n", "type", "expected integer, got string"),
            ]
        );
    }
}

mod typebox_s_extra_formats {
    use super::*;

    #[test]
    fn check_url_and_json_pointer_uri_fragment() {
        let url = compile(
            &json!({ "type": "string", "format": "url" }),
            &with_formats(),
        )
        .unwrap();
        assert!(url.check(&json!("https://example.com/a?b=1")).unwrap());
        assert!(!url.check(&json!("not a url")).unwrap());
        let fragment = compile(
            &json!({ "type": "string", "format": "json-pointer-uri-fragment" }),
            &with_formats(),
        )
        .unwrap();
        assert!(fragment.check(&json!("#/a/b~1c")).unwrap());
        assert!(!fragment.check(&json!("#/a b")).unwrap());
        assert!(!fragment.check(&json!("/a")).unwrap());
    }
}

mod typebox_s_javascript_types {
    use super::*;

    #[test]
    fn check_type_bigint_with_its_bounds_as_typebox_does() {
        // Type.Union([Type.BigInt({ minimum: 0n }), Type.Null()]). No serde_json::Value is a bigint, so only the
        // assertions on other values remain.
        let validator =
            compiled(&json!({ "anyOf": [{ "type": "bigint", "minimum": 0 }, { "type": "null" }] }));
        assert!(validator.check(&json!(null)).unwrap());
        for value in [json!(5), json!("5")] {
            assert!(!validator.check(&value).unwrap());
        }
        // Type.BigInt()
        assert_eq!(
            compiled(&json!({ "type": "bigint" }))
                .errors(&json!(2))
                .unwrap(),
            vec![error("", "type", "expected bigint, got integer")]
        );
    }

    #[test]
    fn check_type_undefined_only_undefined_and_a_required_property_with_it_must_be_present() {
        // Type.Undefined(). No serde_json::Value is undefined, so the assertions that one is valid are left out.
        assert!(
            !compiled(&json!({ "type": "undefined" }))
                .check(&json!(null))
                .unwrap()
        );
        // Type.Object({ selection: Type.Literal("average"), principalId: Type.Undefined() })
        let validator = compiled(&json!({
            "type": "object",
            "required": ["selection", "principalId"],
            "properties": { "selection": { "type": "string", "const": "average" }, "principalId": { "type": "undefined" } },
        }));
        assert!(!validator.check(&json!({ "selection": "average" })).unwrap());
        assert!(
            !validator
                .check(&json!({ "selection": "average", "principalId": "x" }))
                .unwrap()
        );
        assert!(
            !validator
                .check(&json!({ "selection": "average", "principalId": null }))
                .unwrap()
        );
        assert_eq!(
            validator
                .errors(&json!({ "selection": "average" }))
                .unwrap(),
            vec![error("/principalId", "required", "missing")]
        );
        assert_eq!(
            validator
                .errors(&json!({ "selection": "average", "principalId": "x" }))
                .unwrap(),
            vec![error(
                "/principalId",
                "type",
                "expected undefined, got string"
            )]
        );
    }

    #[test]
    fn check_a_required_property_set_to_undefined_by_its_schema_as_typebox_does() {
        // A property set to undefined is an absent property in Rust, so the assertions that one is valid are left
        // out; an absent required property stays missing.
        for property in [
            json!({ "anyOf": [{ "type": "string" }, { "type": "undefined" }] }),
            json!({}),
            json!({}),
        ] {
            for closed in [false, true] {
                let mut schema =
                    json!({ "type": "object", "required": ["a"], "properties": { "a": property } });
                if closed {
                    schema["additionalProperties"] = json!(false);
                }
                assert!(!compiled(&schema).check(&json!({})).unwrap());
            }
        }
        // A required property whose schema does not take undefined stays missing when set to undefined.
        let name = compiled(
            &json!({ "type": "object", "required": ["name"], "properties": { "name": { "type": "string" } } }),
        );
        assert!(!name.check(&json!({})).unwrap());
        assert_eq!(
            name.errors(&json!({})).unwrap(),
            vec![error("/name", "required", "missing")]
        );
        // An optional property set to undefined still counts as absent.
        assert!(
            compiled(&json!({ "type": "object", "properties": { "name": { "type": "string" } } }))
                .check(&json!({}))
                .unwrap()
        );
    }

    // skip: check multipleOf of bigints exactly, however large: js-only: no serde_json::Value is a bigint, so a bigint multipleOf has no value to check
}
