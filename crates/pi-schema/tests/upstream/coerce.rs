//! Port of packages/schema/test/coerce.test.ts at upstream 0b251093e.
//!
//! compile(schema, { coerce: true }): coerce() and parse(), the three coercion passes (optional nulls, TypeBox's
//! conversion rules, primitive coercion by type), their order where they conflict, and the guarantees around them.
//! Ports pi-ai's tool argument coercion tests.
//!
//! Values are `serde_json::Value`, which has no `undefined` or bigint and cannot cycle; the cases made only of those
//! are skipped as js-only. Where upstream checks identity (`toBe` on an object), Rust checks that the result equals
//! the input: coerce() returns an owned value and takes its input by shared reference, so it cannot modify it.
//! TypeBox schemas are the JSON TypeBox 1.3.27 emits (`JSON.stringify` of the builder's result).

use pi_schema::formats::FORMATS;
use pi_schema::{
    CoercingValidator, CompileOptions, ParseResult, ValidationError, arr, bool, compile, int, map,
    nullable, num, obj, opt, str, tuple,
};
use serde_json::{Value, json};

fn coercing(schema: &Value) -> CoercingValidator {
    let options = CompileOptions {
        coerce: true,
        ..CompileOptions::default()
    };
    compile(schema, &options).unwrap().into_coercing().unwrap()
}

fn coerce(schema: &Value, value: &Value) -> Value {
    let options = CompileOptions {
        formats: Some(FORMATS.clone()),
        coerce: true,
        ..CompileOptions::default()
    };
    compile(schema, &options)
        .unwrap()
        .into_coercing()
        .unwrap()
        .coerce(value)
        .unwrap()
}

/// The coerced `value` property of `{ value }` under an object schema with one required property `value`.
fn coerce_value(schema: Value, value: Value) -> Value {
    let root =
        json!({ "type": "object", "properties": { "value": schema }, "required": ["value"] });
    coerce(&root, &json!({ "value": value }))["value"].clone()
}

fn ok(value: Value) -> ParseResult<Value> {
    ParseResult::Ok { value }
}

fn is_ok(result: &ParseResult<Value>) -> bool {
    matches!(result, ParseResult::Ok { .. })
}

fn error(path: &str, keyword: &str, message: &str) -> ValidationError {
    ValidationError {
        path: path.into(),
        keyword: keyword.into(),
        message: message.into(),
    }
}

mod compile_options {
    use super::*;

    #[test]
    fn adds_coerce_and_parse_only_with_coerce_true() {
        // The TypeScript types of the validators have no Rust counterpart; the observable part is that only a
        // validator compiled with coerce: true has coerce() and parse().
        let schema = obj([("n", num().into())]).into_value();
        let plain = compile(&schema, &CompileOptions::default()).unwrap();
        assert!(plain.into_coercing().is_none());
        let coercing = coercing(&schema);
        assert!(coercing.check(&json!({ "n": 1 })).unwrap());
    }
}

mod coerce {
    use super::*;

    #[test]
    fn never_modifies_the_value() {
        let value = json!({ "count": "42", "tags": "a" });
        let schema = obj([("count", num().into()), ("tags", arr(str()).into())]).into_value();
        assert_eq!(
            coerce(&schema, &value),
            json!({ "count": 42, "tags": ["a"] })
        );
        assert_eq!(value, json!({ "count": "42", "tags": "a" }));
    }

    #[test]
    fn returns_the_value_itself_when_nothing_changes() {
        let value = json!({ "a": { "b": [1, 2] }, "c": "x" });
        let schema = obj([
            ("a", obj([("b", arr(num()).into())]).into()),
            ("c", str().into()),
        ])
        .into_value();
        assert_eq!(coerce(&schema, &value), value);
    }

    #[test]
    fn copies_only_the_changed_paths() {
        let unchanged = json!({ "b": [1, 2] });
        let value = json!({ "a": unchanged, "c": { "d": "1" } });
        let schema = obj([
            ("a", obj([("b", arr(num()).into())]).into()),
            ("c", obj([("d", num().into())]).into()),
        ])
        .into_value();
        let coerced = coerce(&schema, &value);
        assert_eq!(coerced, json!({ "a": { "b": [1, 2] }, "c": { "d": 1 } }));
        assert_ne!(coerced, value);
        assert_eq!(coerced["a"], unchanged);
        assert_eq!(value["c"], json!({ "d": "1" }));
    }

    #[test]
    fn works_on_frozen_schemas() {
        // A Rust schema is never modified by compile() or coerce(); the frozen schema is a plain one.
        let schema = json!({ "type": "object", "properties": { "n": { "type": "integer" } } });
        assert_eq!(coerce(&schema, &json!({ "n": "7" })), json!({ "n": 7 }));
    }

    // skip: still coerces when the Function constructor is unavailable: js-only: it replaces globalThis.Function, which has no Rust counterpart (the Rust port never generates code)

    #[test]
    fn leaves_values_it_cannot_coerce_for_the_check_to_report() {
        let validator = coercing(&obj([("count", num().into())]).into_value());
        let coerced = validator.coerce(&json!({ "count": "many" })).unwrap();
        assert_eq!(coerced, json!({ "count": "many" }));
        assert!(!validator.check(&coerced).unwrap());
    }
}

mod parse {
    use super::*;

    #[test]
    fn returns_the_coerced_value_when_it_is_valid() {
        let validator =
            coercing(&obj([("count", num().into()), ("tags", arr(str()).into())]).into_value());
        let result = validator
            .parse(&json!({ "count": "42", "tags": "a" }))
            .unwrap();
        assert_eq!(result, ok(json!({ "count": 42, "tags": ["a"] })));
    }

    #[test]
    fn returns_the_errors_of_the_coerced_value_when_it_is_invalid() {
        let validator =
            coercing(&obj([("count", num().into()), ("name", str().into())]).into_value());
        assert_eq!(
            validator
                .parse(&json!({ "count": "many", "name": 7 }))
                .unwrap(),
            ParseResult::Err {
                errors: vec![error("/count", "type", "expected number, got string")]
            }
        );
    }
}

mod validate {
    use super::*;

    #[test]
    fn checks_without_coercing_with_or_without_the_coerce_option() {
        let schema = obj([("count", num().into()), ("tags", arr(str()).into())]).into_value();
        let value = json!({ "count": 42, "tags": ["a"] });
        let validators = [
            compile(&schema, &CompileOptions::default()).unwrap(),
            compile(
                &schema,
                &CompileOptions {
                    coerce: true,
                    ..CompileOptions::default()
                },
            )
            .unwrap(),
        ];
        for validator in validators {
            let result = validator.validate(&value).unwrap();
            assert_eq!(result, ok(value.clone()));
            // parse() would turn "42" into 42 and "a" into ["a"]; validate() reports both.
            assert_eq!(
                validator
                    .validate(&json!({ "count": "42", "tags": "a" }))
                    .unwrap(),
                ParseResult::Err {
                    errors: vec![
                        error("/count", "type", "expected number, got string"),
                        error("/tags", "type", "expected array, got string"),
                    ]
                }
            );
        }
    }
}

mod bigint_and_undefined_as_typebox_s_value_convert {
    // skip: converts to a bigint like TypeBox's TryBigInt: js-only: no serde_json::Value is a bigint, so a bigint schema has no value to convert to
    // skip: converts to undefined like TypeBox's TryUndefined: js-only: no serde_json::Value is undefined, so an undefined schema has no value to convert to
}

mod pass_1_optional_nulls {
    use super::*;

    #[test]
    fn drops_null_in_optional_non_nullable_properties_also_nested() {
        let schema = obj([
            ("path", str().into()),
            ("offset", opt(num()).into()),
            ("nullable", opt(nullable(str())).into()),
            ("metadata", obj([("enabled", opt(bool()).into())]).into()),
        ])
        .open()
        .into_value();
        assert_eq!(
            coerce(
                &schema,
                &json!({ "path": "file.txt", "offset": null, "nullable": null, "metadata": { "enabled": null } })
            ),
            json!({ "path": "file.txt", "nullable": null, "metadata": {} })
        );
    }

    #[test]
    fn keeps_a_null_whose_property_is_a_ref_the_reference_may_allow_it() {
        let schema = json!({
            "type": "object",
            "properties": { "value": { "$ref": "#/$defs/value" } },
            "$defs": { "value": { "anyOf": [{ "type": "number" }, { "type": "null" }] } },
        });
        assert_eq!(
            coerce(&schema, &json!({ "value": null })),
            json!({ "value": null })
        );
    }

    #[test]
    fn walks_array_items() {
        let schema = json!({ "type": "array", "items": obj([("a", str().into()), ("b", opt(int()).into())]) });
        assert_eq!(
            coerce(&schema, &json!([{ "a": "x", "b": null }])),
            json!([{ "a": "x" }])
        );
    }
}

mod pass_2_typebox_s_conversion_rules_on_json_schema {
    use super::*;

    #[test]
    fn converts_primitives_by_type() {
        assert_eq!(
            coerce_value(json!({ "type": "number" }), json!("42")),
            json!(42)
        );
        assert_eq!(
            coerce_value(json!({ "type": "number" }), json!("")),
            json!(0)
        );
        assert_eq!(
            coerce_value(json!({ "type": "number" }), json!("true")),
            json!(1)
        );
        assert_eq!(
            coerce_value(json!({ "type": "integer" }), json!("3.5")),
            json!(3)
        );
        assert_eq!(
            coerce_value(json!({ "type": "integer" }), json!(1.5)),
            json!(1)
        );
        assert_eq!(
            coerce_value(json!({ "type": "boolean" }), json!("1")),
            json!(true)
        );
        assert_eq!(
            coerce_value(json!({ "type": "boolean" }), json!("FALSE")),
            json!(false)
        );
        assert_eq!(
            coerce_value(json!({ "type": "null" }), json!("null")),
            json!(null)
        );
        assert_eq!(
            coerce_value(json!({ "type": "string" }), json!(42)),
            json!("42")
        );
    }

    #[test]
    fn wraps_a_single_value_into_an_array_and_converts_the_items() {
        assert_eq!(
            coerce_value(
                json!({ "type": "array", "items": { "type": "number" } }),
                json!("1")
            ),
            json!([1])
        );
        assert_eq!(
            coerce_value(
                json!({ "type": "array", "items": { "type": "string" } }),
                json!(null)
            ),
            json!(["null"])
        );
    }

    #[test]
    fn converts_tuple_items_in_place_and_never_wraps_for_a_tuple() {
        let tuple = json!({ "type": "array", "prefixItems": [{ "type": "number" }, { "type": "boolean" }], "items": false });
        assert_eq!(
            coerce_value(tuple.clone(), json!(["1", "true"])),
            json!([1, true])
        );
        assert_eq!(coerce_value(tuple, json!("1")), json!("1"));
    }

    #[test]
    fn converts_const_and_enum_values_only_when_the_result_is_a_member() {
        assert_eq!(coerce_value(json!({ "const": 1 }), json!("1")), json!(1));
        assert_eq!(coerce_value(json!({ "const": 1 }), json!("2")), json!("2"));
        assert_eq!(
            coerce_value(json!({ "enum": [1, 2, "hello"] }), json!("2")),
            json!(2)
        );
        assert_eq!(
            coerce_value(json!({ "enum": [1, 2, "hello"] }), json!("world")),
            json!("world")
        );
    }

    #[test]
    fn keeps_a_value_one_union_branch_accepts_else_takes_the_first_branch_whose_conversion_the_union_accepts()
     {
        let union = json!({ "anyOf": [{ "type": "number" }, { "type": "null" }] });
        assert_eq!(coerce_value(union.clone(), json!(null)), json!(null));
        assert_eq!(coerce_value(union.clone(), json!("42")), json!(42));
        assert_eq!(coerce_value(union, json!("null")), json!(null));
        assert_eq!(
            coerce_value(
                json!({ "oneOf": [{ "type": "boolean" }, { "type": "number" }] }),
                json!("1")
            ),
            json!(true)
        );
    }

    #[test]
    fn converts_allof_with_each_member_in_turn() {
        let schema = json!({
            "allOf": [obj([("a", num().into())]).open(), obj([("b", bool().into())]).open()],
        });
        assert_eq!(
            coerce(&schema, &json!({ "a": "1", "b": "true" })),
            json!({ "a": 1, "b": true })
        );
    }

    #[test]
    fn follows_ref() {
        let schema = json!({
            "type": "object",
            "properties": { "item": { "$ref": "#/$defs/item" } },
            "$defs": { "item": { "type": "object", "properties": { "id": { "type": "integer" } } } },
        });
        assert_eq!(
            coerce(&schema, &json!({ "item": { "id": "7" } })),
            json!({ "item": { "id": 7 } })
        );
    }

    #[test]
    fn follows_a_relative_ref_from_the_root_id_on_the_first_call_of_a_schema_with_dynamicref() {
        let schema = json!({
            "$id": "https://example.com/root.json",
            "$dynamicAnchor": "node",
            "type": "object",
            "properties": {
                "count": { "$ref": "defs/n.json" },
                "children": { "type": "array", "items": { "$dynamicRef": "#node" } },
            },
        });
        let options = CompileOptions {
            coerce: true,
            schemas: Some(
                [(
                    "https://example.com/defs/n.json".to_string(),
                    json!({ "type": "integer" }),
                )]
                .into(),
            ),
            ..CompileOptions::default()
        };
        let validator = || compile(&schema, &options).unwrap().into_coercing().unwrap();
        assert_eq!(
            validator().coerce(&json!({ "count": "2" })).unwrap(),
            json!({ "count": 2 })
        );
        let validator = validator();
        assert_eq!(
            validator.parse(&json!({ "count": "2" })).unwrap(),
            ok(json!({ "count": 2 }))
        );
        assert_eq!(
            validator.parse(&json!({ "count": "2" })).unwrap(),
            ok(json!({ "count": 2 }))
        );
    }

    #[test]
    fn converts_patternproperties_and_additionalproperties() {
        let schema = json!({
            "type": "object",
            "properties": { "a": { "type": "number" } },
            "patternProperties": { "^n_": { "type": "number" } },
            "additionalProperties": { "type": "boolean" },
        });
        assert_eq!(
            coerce(&schema, &json!({ "a": "1", "n_x": "2", "other": "true" })),
            json!({ "a": 1, "n_x": 2, "other": true })
        );
    }
}

mod pass_3_primitive_coercion_by_type {
    use super::*;

    #[test]
    fn coerces_like_ajv_s_coercetypes() {
        let cases = [
            (json!({ "type": "number" }), json!(true), json!(1)),
            (json!({ "type": "number" }), json!(null), json!(0)),
            (json!({ "type": "integer" }), json!("42"), json!(42)),
            (json!({ "type": "boolean" }), json!("true"), json!(true)),
            (json!({ "type": "boolean" }), json!(0), json!(false)),
            (json!({ "type": "string" }), json!(true), json!("true")),
            (json!({ "type": "null" }), json!(""), json!(null)),
            (json!({ "type": "null" }), json!(0), json!(null)),
            (json!({ "type": "null" }), json!(false), json!(null)),
        ];
        for (schema, input, expected) in cases {
            assert_eq!(coerce_value(schema, input), expected);
        }
    }

    #[test]
    fn leaves_a_value_that_matches_one_of_a_type_array_s_types_else_takes_the_first_coercible_type()
    {
        assert_eq!(
            coerce_value(json!({ "type": ["number", "string"] }), json!("1")),
            json!("1")
        );
        assert_eq!(
            coerce_value(json!({ "type": ["boolean", "number"] }), json!("1")),
            json!(1)
        );
        assert_eq!(
            coerce_value(json!({ "type": ["integer", "null"] }), json!("5")),
            json!(5)
        );
    }

    #[test]
    fn accepts_null_for_nullable_array_schemas_with_items() {
        assert_eq!(
            coerce_value(
                json!({ "type": ["array", "null"], "items": { "type": "string" } }),
                json!(null)
            ),
            json!(null)
        );
    }

    #[test]
    fn coerces_nullable_unions_when_the_value_matches_no_branch() {
        assert_eq!(
            coerce_value(
                json!({ "anyOf": [{ "type": "number" }, { "type": "null" }] }),
                json!("42")
            ),
            json!(42)
        );
        assert_eq!(
            coerce_value(
                json!({ "oneOf": [{ "type": "number" }, { "type": "null" }] }),
                json!(null)
            ),
            json!(null)
        );
    }

    #[test]
    fn leaves_values_no_rule_coerces() {
        let validator = coercing(
            &json!({ "type": "object", "properties": { "value": { "type": "integer" } }, "required": ["value"] }),
        );
        for input in [json!("abc"), json!("4x"), json!({}), json!(["1", "2"])] {
            let coerced = validator.coerce(&json!({ "value": input })).unwrap();
            assert!(!validator.check(&coerced).unwrap(), "{coerced}");
        }
    }
}

mod where_the_passes_conflict_the_conversion_rules_win {
    use super::*;

    #[test]
    fn turns_null_into_null_for_a_required_string_pass_3_alone_would_give() {
        assert_eq!(
            coerce_value(json!({ "type": "string" }), json!(null)),
            json!("null")
        );
    }

    #[test]
    fn turns_into_0_for_a_number_pass_3_leaves_an_empty_string() {
        assert_eq!(
            coerce_value(json!({ "type": "number" }), json!("")),
            json!(0)
        );
    }

    #[test]
    fn turns_1_and_0_into_booleans_pass_3_takes_only_true_false_1_and_0() {
        assert_eq!(
            coerce_value(json!({ "type": "boolean" }), json!("0")),
            json!(false)
        );
    }

    #[test]
    fn truncates_42_1_for_an_integer_pass_3_rejects_it() {
        assert_eq!(
            coerce_value(json!({ "type": "integer" }), json!("42.1")),
            json!(42)
        );
    }

    #[test]
    fn drops_an_optional_null_before_converting_it_pass_2_alone_would_give_null() {
        assert_eq!(
            coerce(
                &obj([("name", opt(str()).into())]).into_value(),
                &json!({ "name": null })
            ),
            json!({})
        );
    }
}

mod recursive_schemas {
    use super::*;

    fn tree() -> Value {
        json!({
            "type": "object",
            "properties": { "t": { "$ref": "#/$defs/Tree" } },
            "$defs": { "Tree": { "anyOf": [{ "type": "string" }, { "type": "array", "items": { "$ref": "#/$defs/Tree" } }] } },
        })
    }

    fn json_schema() -> Value {
        json!({
            "type": "object",
            "properties": { "data": { "$ref": "#/$defs/Json" } },
            "required": ["data"],
            "$defs": {
                "Json": {
                    "anyOf": [
                        { "type": "string" },
                        { "type": "number" },
                        { "type": "boolean" },
                        { "type": "array", "items": { "$ref": "#/$defs/Json" } },
                        { "type": "object", "additionalProperties": { "$ref": "#/$defs/Json" } },
                    ],
                },
            },
        })
    }

    #[test]
    fn convert_through_a_recursive_union_by_its_first_accepting_branch() {
        let validator = coercing(&tree());
        assert_eq!(
            validator.parse(&json!({ "t": ["a", ["b"]] })).unwrap(),
            ok(json!({ "t": ["a", ["b"]] }))
        );
        assert_eq!(
            validator.parse(&json!({ "t": 5 })).unwrap(),
            ok(json!({ "t": "5" }))
        );
        assert_eq!(
            validator.parse(&json!({ "t": [5] })).unwrap(),
            ok(json!({ "t": ["5"] }))
        );
        assert_eq!(
            coercing(&json_schema())
                .parse(&json!({ "data": { "a": [1, null] } }))
                .unwrap(),
            ok(json!({ "data": { "a": [1, "null"] } }))
        );
    }

    #[test]
    fn leave_a_value_a_recursive_schema_cannot_convert_as_it_is_for_the_check_to_report() {
        let validator = coercing(&tree());
        let result = validator.parse(&json!({ "t": {} })).unwrap();
        assert!(!is_ok(&result));
        assert_eq!(
            validator.coerce(&json!({ "t": { "a": 1 } })).unwrap(),
            json!({ "t": { "a": 1 } })
        );
    }

    #[test]
    fn convert_a_scalar_or_array_schema_that_refers_to_itself() {
        let schema = json!({
            "type": "object",
            "properties": {
                "value": { "anyOf": [{ "type": "number" }, { "type": "array", "items": { "$ref": "#/properties/value" } }] },
            },
            "required": ["value"],
        });
        let validator = coercing(&schema);
        assert_eq!(
            validator.parse(&json!({ "value": "42" })).unwrap(),
            ok(json!({ "value": 42 }))
        );
        assert_eq!(
            validator.parse(&json!({ "value": ["1", ["2"]] })).unwrap(),
            ok(json!({ "value": [1, [2]] }))
        );
        assert!(!is_ok(&validator.parse(&json!({ "value": {} })).unwrap()));
    }

    // skip: stop at a schema that cycles through shared JS objects instead of $ref: js-only: a serde_json::Value schema cannot contain itself, so only a $ref can make it recursive (the next case covers that)

    #[test]
    fn reset_the_re_entry_state_between_calls_and_leave_the_input_unchanged() {
        let validator = coercing(
            &json!({ "anyOf": [{ "type": "number" }, { "type": "array", "items": { "$ref": "#" } }] }),
        );
        for _ in 0..20 {
            assert!(!is_ok(&validator.parse(&json!({})).unwrap()));
            assert_eq!(validator.parse(&json!("42")).unwrap(), ok(json!(42)));
            let input = json!([1, "2", ["3"]]);
            assert_eq!(validator.parse(&input).unwrap(), ok(json!([1, 2, [3]])));
            assert_eq!(input, json!([1, "2", ["3"]]));
        }
    }

    #[test]
    fn convert_and_explain_a_deep_value_that_every_branch_of_a_recursive_union_rejects_in_linear_time()
     {
        // Each object branch converts and explains every child: without memoizing per call this is 2^depth work.
        let s = json!({
            "anyOf": [
                { "type": "object", "additionalProperties": { "$ref": "#/$defs/S" }, "required": ["a"] },
                { "type": "object", "additionalProperties": { "$ref": "#/$defs/S" }, "required": ["b"] },
            ],
        });
        let validator = coercing(
            &json!({ "type": "object", "properties": { "s": { "$ref": "#/$defs/S" } }, "$defs": { "S": s } }),
        );
        let mut value = json!({ "x": 1 });
        for _ in 0..40 {
            value = json!({ "c": value });
        }
        let result = validator.parse(&json!({ "s": value })).unwrap();
        assert!(!is_ok(&result));
        let mut errors: Vec<ValidationError> = (0..41)
            .map(|i| error(&format!("/s{}/a", "/c".repeat(i)), "required", "missing"))
            .collect();
        errors.push(error(
            &format!("/s{}/x", "/c".repeat(40)),
            "type",
            "expected object, got integer",
        ));
        assert_eq!(result, ParseResult::Err { errors });
    }

    #[test]
    fn convert_a_typebox_cyclic_union() {
        // Type.Cyclic({ Tree: Type.Union([Type.String(), Type.Array(Type.Ref("Tree"))]) }, "Tree") in Type.Object.
        let schema = json!({
            "type": "object",
            "required": ["t"],
            "properties": {
                "t": {
                    "$defs": {
                        "Tree": {
                            "anyOf": [{ "type": "string" }, { "type": "array", "items": { "$ref": "Tree" } }],
                            "$id": "Tree",
                        },
                    },
                    "$ref": "Tree",
                },
            },
        });
        let validator = coercing(&schema);
        assert_eq!(
            validator.parse(&json!({ "t": [5] })).unwrap(),
            ok(json!({ "t": ["5"] }))
        );
        assert!(!is_ok(
            &validator.parse(&json!({ "t": { "a": 1 } })).unwrap()
        ));
    }
}

mod member_keywords_across_the_passes {
    use super::*;

    #[test]
    fn keep_a_pattern_matched_property_from_additionalproperties_in_every_pass() {
        // Type.Record(Type.String(), Type.Number(), { additionalProperties: Type.String() }).
        let record = json!({
            "type": "object",
            "patternProperties": { "^.*$": { "type": "number" } },
            "additionalProperties": { "type": "string" },
        });
        assert_eq!(
            coercing(&record).parse(&json!({ "n1": "1" })).unwrap(),
            ok(json!({ "n1": 1 }))
        );
        let plain = json!({
            "type": "object",
            "patternProperties": { "^n_": { "type": ["integer", "null"] } },
            "additionalProperties": { "type": "string" },
        });
        assert_eq!(
            coerce(&plain, &json!({ "n_a": "5", "other": 7 })),
            json!({ "n_a": 5, "other": "7" })
        );
    }

    #[test]
    fn drop_optional_nulls_inside_declared_pattern_and_additional_property_values_alike() {
        let item = obj([("n", opt(int().minimum(1)).into())]);
        let schemas = [
            obj([("entry", item.clone().into())]).into_value(),
            map(item.clone()).into_value(),
            json!({ "type": "object", "patternProperties": { "^entry$": item }, "additionalProperties": false }),
        ];
        for schema in schemas {
            let input = json!({ "entry": { "n": null } });
            assert_eq!(
                coercing(&schema).parse(&input).unwrap(),
                ok(json!({ "entry": {} })),
                "{schema}"
            );
            assert_eq!(input, json!({ "entry": { "n": null } }));
        }
    }

    #[test]
    fn keep_a_null_under_pattern_and_additional_properties_their_keys_are_not_optional_properties()
    {
        let schema =
            json!({ "type": "object", "additionalProperties": { "type": ["integer", "null"] } });
        assert_eq!(
            coercing(&schema).parse(&json!({ "n": null })).unwrap(),
            ok(json!({ "n": null }))
        );
    }

    #[test]
    fn drop_optional_nulls_in_tuple_items_as_in_array_items() {
        let item = obj([("n", opt(int()).into())]);
        assert_eq!(
            coercing(&arr(item.clone()).into_value())
                .coerce(&json!([{ "n": null }]))
                .unwrap(),
            json!([{}])
        );
        assert_eq!(
            coercing(&tuple([item.into_value()]).into_value())
                .coerce(&json!([{ "n": null }]))
                .unwrap(),
            json!([{}])
        );
    }

    #[test]
    fn coerce_tuple_items_by_type_in_pass_3() {
        let schema = json!({
            "type": "array",
            "prefixItems": [{ "type": ["integer", "null"] }, { "type": ["boolean", "null"] }],
        });
        assert_eq!(coerce(&schema, &json!(["5", "true"])), json!([5, true]));
    }

    #[test]
    fn convert_the_properties_a_union_node_declares_besides_its_branches() {
        let schema = json!({
            "type": "object",
            "properties": { "a": { "type": "integer" }, "b": { "type": "integer" } },
            "anyOf": [{ "required": ["a"] }, { "required": ["b"] }],
        });
        assert_eq!(
            coercing(&schema).parse(&json!({ "a": "3.5" })).unwrap(),
            ok(json!({ "a": 3 }))
        );
    }

    /// `check ${keyword} candidates after the node's own properties convert`.
    fn check_candidates_after_the_node_s_own_properties_convert(keyword: &str) {
        let mut schema = json!({
            "type": "object",
            "properties": { "c": { "type": "integer" } },
            "required": ["c"],
        });
        schema[keyword] = json!([
            { "type": "object", "properties": { "a": { "type": "array", "items": { "type": "integer" } } }, "required": ["a"] },
            { "type": "object", "properties": { "b": { "type": "boolean" } }, "required": ["b"] },
        ]);
        let input = json!({ "a": "3", "c": "2" });
        assert_eq!(
            coercing(&schema).parse(&input).unwrap(),
            ok(json!({ "a": [3], "c": 2 }))
        );
        assert_eq!(input, json!({ "a": "3", "c": "2" }));
    }

    #[test]
    fn check_anyof_candidates_after_the_node_s_own_properties_convert() {
        check_candidates_after_the_node_s_own_properties_convert("anyOf");
    }

    #[test]
    fn check_oneof_candidates_after_the_node_s_own_properties_convert() {
        check_candidates_after_the_node_s_own_properties_convert("oneOf");
    }
}
