//! Port of packages/schema/test/typebox-static.test.ts at upstream 0b251093e.
//!
//! Upstream: Static for TypeBox-built schemas, type-level tests against TypeBox 1.3.27 (they pass when the file
//! type-checks). Rust has no TypeBox and no TypeScript types; a TypeBox schema reaches Rust as the JSON TypeBox
//! emits. Each case becomes a check of that JSON: compile() accepts the values of the static type upstream expects
//! and rejects values outside it. The schemas below are what TypeBox 1.x's builders return (`~kind`, `~optional`
//! and `~readonly` included; compile() ignores them as unknown keywords). The tuples are TypeBox 1.3.27's
//! `Type.Tuple` output, `{ type: "array", additionalItems: false, items, minItems }` with no `maxItems`, so a
//! value longer than the tuple fails on `additionalItems: false`, as upstream's compile() rejects it.

use pi_schema::{CompileOptions, Validator, compile};
use serde_json::{Value, json};

fn compiled(schema: &Value) -> Validator {
    compile(schema, &CompileOptions::default()).unwrap()
}

fn accepts(schema: &Value, values: &[Value]) {
    let validator = compiled(schema);
    for value in values {
        assert!(
            validator.check(value).unwrap(),
            "{schema} should accept {value}"
        );
    }
}

fn rejects(schema: &Value, values: &[Value]) {
    let validator = compiled(schema);
    for value in values {
        assert!(
            !validator.check(value).unwrap(),
            "{schema} should reject {value}"
        );
    }
}

fn string() -> Value {
    json!({ "~kind": "String", "type": "string" })
}

mod static_of_typebox_schemas {
    use super::*;

    #[test]
    fn maps_the_primitive_kinds_literals_and_unsafe() {
        accepts(&string(), &[json!(""), json!("a")]);
        rejects(&string(), &[json!(1), json!(null)]);
        let number = json!({ "~kind": "Number", "type": "number" });
        accepts(&number, &[json!(1), json!(1.5)]);
        rejects(&number, &[json!("1")]);
        let integer = json!({ "~kind": "Integer", "type": "integer" });
        accepts(&integer, &[json!(1)]);
        rejects(&integer, &[json!(1.5)]);
        let boolean = json!({ "~kind": "Boolean", "type": "boolean" });
        accepts(&boolean, &[json!(true), json!(false)]);
        rejects(&boolean, &[json!(0)]);
        let null = json!({ "~kind": "Null", "type": "null" });
        accepts(&null, &[json!(null)]);
        rejects(&null, &[json!(false)]);
        let every = [
            json!(null),
            json!(1),
            json!("a"),
            json!([1]),
            json!({ "a": 1 }),
        ];
        accepts(&json!({ "~kind": "Unknown" }), &every);
        accepts(&json!({ "~kind": "Any" }), &every);
        let literal = json!({ "~kind": "Literal", "const": "add" });
        accepts(&literal, &[json!("add")]);
        rejects(&literal, &[json!("sub")]);
        let unsafe_ = json!({ "type": "string", "enum": ["a", "b"] });
        accepts(&unsafe_, &[json!("a"), json!("b")]);
        rejects(&unsafe_, &[json!("c")]);
    }

    #[test]
    fn maps_objects_with_optional_and_readonly_properties_as_typebox_does() {
        let schema = json!({
            "~kind": "Object",
            "type": "object",
            "properties": {
                "path": string(),
                "offset": { "~kind": "Integer", "type": "integer", "~optional": true },
                "id": { "~kind": "String", "type": "string", "~readonly": true },
                "tag": { "~kind": "Literal", "const": "x", "~readonly": true, "~optional": true },
            },
            "required": ["path", "id"],
        });
        accepts(
            &schema,
            &[
                json!({ "path": "p", "id": "i" }),
                json!({ "path": "p", "offset": 1, "id": "i", "tag": "x" }),
            ],
        );
        rejects(
            &schema,
            &[
                json!({ "path": "p" }),
                json!({ "path": "p", "id": "i", "offset": "1" }),
                json!({ "path": "p", "id": "i", "tag": "y" }),
            ],
        );
        // No properties is TypeScript's `object`: any object.
        let empty = json!({ "~kind": "Object", "type": "object", "properties": {} });
        accepts(&empty, &[json!({}), json!({ "a": 1 })]);
        rejects(&empty, &[json!("a"), json!([])]);
    }

    #[test]
    fn maps_arrays_unions_and_records_nested() {
        let schema = json!({
            "~kind": "Object",
            "type": "object",
            "properties": {
                "edits": {
                    "~kind": "Array",
                    "type": "array",
                    "items": {
                        "~kind": "Object",
                        "type": "object",
                        "properties": { "oldText": string(), "newText": string() },
                        "required": ["oldText", "newText"],
                    },
                },
                "mode": {
                    "~kind": "Union",
                    "anyOf": [
                        { "~kind": "Literal", "const": "text" },
                        { "~kind": "Literal", "const": "binary" },
                        { "~kind": "Null", "type": "null" },
                    ],
                },
                "env": {
                    "~kind": "Record",
                    "type": "object",
                    "patternProperties": {
                        "^.*$": { "~kind": "Union", "anyOf": [string(), { "~kind": "Number", "type": "number" }] },
                    },
                },
                "counts": {
                    "~kind": "Record",
                    "type": "object",
                    "patternProperties": { "^-?(?:0|[1-9][0-9]*)$": { "~kind": "Boolean", "type": "boolean" } },
                },
            },
            "required": ["edits", "mode", "env", "counts"],
        });
        accepts(
            &schema,
            &[
                json!({ "edits": [], "mode": null, "env": {}, "counts": {} }),
                json!({
                    "edits": [{ "oldText": "a", "newText": "b" }],
                    "mode": "binary",
                    "env": { "A": "1", "B": 2 },
                    "counts": { "1": true, "-2": false },
                }),
            ],
        );
        rejects(
            &schema,
            &[
                json!({ "edits": [{ "oldText": "a" }], "mode": null, "env": {}, "counts": {} }),
                json!({ "edits": [], "mode": "other", "env": {}, "counts": {} }),
                json!({ "edits": [], "mode": null, "env": { "A": true }, "counts": {} }),
                json!({ "edits": [], "mode": null, "env": {}, "counts": { "1": 1 } }),
            ],
        );
    }

    #[test]
    fn maps_enums_and_tuples_as_typebox_does() {
        let enumeration = json!({ "~kind": "Enum", "enum": ["a", "b", 3] });
        accepts(&enumeration, &[json!("a"), json!("b"), json!(3)]);
        rejects(&enumeration, &[json!("c"), json!(4)]);
        let tuple = json!({
            "~kind": "Tuple",
            "type": "array",
            "items": [
                { "~kind": "Number", "type": "number" },
                { "~kind": "Union", "anyOf": [{ "~kind": "Number", "type": "number" }, { "~kind": "Null", "type": "null" }] },
            ],
            "additionalItems": false,
            "minItems": 2,
        });
        accepts(&tuple, &[json!([1, 2]), json!([1, null])]);
        rejects(&tuple, &[json!([1]), json!([1, 2, 3]), json!(["1", 2])]);
        let nested = json!({
            "~kind": "Object",
            "type": "object",
            "properties": {
                "points": {
                    "~kind": "Array",
                    "type": "array",
                    "items": {
                        "~kind": "Tuple",
                        "type": "array",
                        "items": [string(), { "~kind": "Enum", "enum": ["x", "y"] }],
                        "additionalItems": false,
                        "minItems": 2,
                    },
                },
            },
            "required": ["points"],
        });
        accepts(&nested, &[json!({ "points": [["a", "x"], ["b", "y"]] })]);
        rejects(&nested, &[json!({ "points": [["a", "z"]] })]);
    }

    #[test]
    fn maps_bigint_and_undefined_as_typebox_does() {
        // A bigint and undefined are no JSON values: no `serde_json::Value` has either type.
        let every = [
            json!(null),
            json!(0),
            json!(3),
            json!("3"),
            json!([]),
            json!({}),
        ];
        rejects(
            &json!({ "~kind": "BigInt", "type": "bigint", "minimum": 0 }),
            &every,
        );
        let metric = json!({ "~kind": "Union", "anyOf": [{ "~kind": "BigInt", "type": "bigint" }, { "~kind": "Null", "type": "null" }] });
        accepts(&metric, &[json!(null)]);
        rejects(&metric, &[json!(3)]);
        rejects(
            &json!({ "~kind": "Undefined", "type": "undefined" }),
            &every,
        );
    }

    #[test]
    fn gives_unknown_for_kinds_it_does_not_map() {
        let a = json!({ "~kind": "Object", "type": "object", "properties": { "a": string() }, "required": ["a"] });
        let b = json!({ "~kind": "Object", "type": "object", "properties": { "b": string() }, "required": ["b"] });
        let intersect = json!({ "~kind": "Intersect", "allOf": [a, b] });
        // The type is unknown, the check is still the schema's.
        accepts(&intersect, &[json!({ "a": "x", "b": "y" })]);
        rejects(&intersect, &[json!({ "a": "x" })]);
        // Inside a mapped kind, an unmapped kind is unknown only where it stands.
        let object = json!({
            "~kind": "Object",
            "type": "object",
            "properties": { "both": intersect, "name": string() },
            "required": ["both", "name"],
        });
        accepts(
            &object,
            &[json!({ "both": { "a": "x", "b": "y" }, "name": "n" })],
        );
        rejects(
            &object,
            &[json!({ "both": { "a": "x", "b": "y" }, "name": 1 })],
        );
    }

    // skip: types compile() and parse() for TypeBox schemas: js-only: it checks only the TypeScript type of parse()'s value, which has no Rust counterpart (a parsed value is a serde_json::Value)
}
