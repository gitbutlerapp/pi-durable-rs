//! Port of packages/schema/test/builders.test.ts at upstream 0b251093e.
//!
//! The builders: the JSON Schema they produce, the static types they carry, and how they compile.
//!
//! TypeScript's `expectTypeOf<Static<...>>()` checks become checks that the Rust type a builder records is the one
//! expected (`assert_static`), and that valid values deserialize into it.

use std::any::TypeId;

use pi_schema::{
    CompileOptions, HasStatic, Schema, Static, ValidationError, arr, bigint, bool, bytes, compile,
    int, lit, map, nul, nullable, num, obj, one_of, opt, recursive, str, tuple, union, unknown,
    unsafe_,
};
use serde::Deserialize;
use serde_json::{Value, json};

fn assert_static<S: HasStatic, T: 'static>(_: &S)
where
    Static<S>: 'static,
{
    assert_eq!(
        TypeId::of::<Static<S>>(),
        TypeId::of::<T>(),
        "{}",
        std::any::type_name::<Static<S>>()
    );
}

fn options() -> CompileOptions {
    CompileOptions::default()
}

fn error(path: &str, keyword: &str, message: &str) -> ValidationError {
    ValidationError {
        path: path.into(),
        keyword: keyword.into(),
        message: message.into(),
    }
}

mod builders {
    use super::*;

    #[test]
    fn produce_plain_json_schema() {
        let schema = obj([
            ("path", str().description("File path").min_length(1).into()),
            ("offset", opt(int().minimum(1)).into()),
            ("mode", one_of(["read", "write"]).into()),
        ]);
        let text = pi_js::stringify(&schema);
        assert_eq!(
            serde_json::from_str::<Value>(&text).unwrap(),
            json!({
                "type": "object",
                "properties": {
                    "path": { "type": "string", "description": "File path", "minLength": 1 },
                    "offset": { "type": "integer", "minimum": 1 },
                    "mode": { "enum": ["read", "write"] },
                },
                "required": ["path", "mode"],
                "additionalProperties": false,
            })
        );
    }

    #[test]
    fn produce_every_leaf() {
        let leaves: Vec<Value> = vec![
            str().into(),
            num().into(),
            int().into(),
            bool().into(),
            nul().into(),
            unknown().into(),
            lit(3).into(),
            bytes().max_length(8).into(),
        ];
        assert_eq!(
            leaves,
            vec![
                json!({ "type": "string" }),
                json!({ "type": "number" }),
                json!({ "type": "integer" }),
                json!({ "type": "boolean" }),
                json!({ "type": "null" }),
                json!({}),
                json!({ "const": 3 }),
                json!({ "type": "bytes", "maxLength": 8 }),
            ]
        );
        assert_eq!(
            arr(str()).max_items(2),
            json!({ "type": "array", "items": { "type": "string" }, "maxItems": 2 })
        );
        assert_eq!(
            map(num()),
            json!({ "type": "object", "additionalProperties": { "type": "number" } })
        );
        assert_eq!(
            tuple([str().into(), num().into()]),
            json!({
                "type": "array",
                "prefixItems": [{ "type": "string" }, { "type": "number" }],
                "items": false,
                "minItems": 2,
            })
        );
        assert_eq!(
            nullable(str()),
            json!({ "anyOf": [{ "type": "string" }, { "type": "null" }] })
        );
        assert_eq!(
            obj([("a", str().into())]).open(),
            json!({ "type": "object", "properties": { "a": { "type": "string" } }, "required": ["a"] })
        );
    }

    #[test]
    fn carry_the_static_type_of_valid_values() {
        #[derive(Debug, Deserialize, PartialEq)]
        #[serde(tag = "kind", rename_all = "lowercase", deny_unknown_fields)]
        enum Message {
            Text { text: String },
            Image { url: String, alt: Option<String> },
        }
        let message = union([
            obj([("kind", lit("text").into()), ("text", str().into())]).into(),
            obj([
                ("kind", lit("image").into()),
                ("url", str().into()),
                ("alt", opt(str()).into()),
            ])
            .into(),
        ])
        .typed::<Message>();
        assert_static::<_, Message>(&message);
        let check = compile(&message, &options()).unwrap();
        for value in [
            json!({ "kind": "text", "text": "a" }),
            json!({ "kind": "image", "url": "u" }),
        ] {
            assert!(check.check(&value).unwrap());
            serde_json::from_value::<Message>(value).unwrap();
        }
        let pair = tuple([str().into(), arr(int()).into()]).typed::<(String, Vec<f64>)>();
        assert_static::<_, (String, Vec<f64>)>(&pair);
        assert_eq!(
            serde_json::from_value::<(String, Vec<f64>)>(json!(["a", [1, 2]])).unwrap(),
            ("a".into(), vec![1.0, 2.0])
        );
        assert_static::<_, Option<String>>(&nullable::<String>(str()));
        // A schema the builders did not make has no recorded type: its values are JSON values.
        assert_static::<_, Value>(&json!({ "type": "string" }));
    }

    #[test]
    fn narrow_values_through_a_compiled_check() {
        #[derive(Debug, Deserialize)]
        struct Point {
            x: f64,
            y: f64,
            #[allow(dead_code)]
            label: Option<String>,
        }
        let point = obj([
            ("x", num().into()),
            ("y", num().into()),
            ("label", opt(str()).into()),
        ])
        .typed::<Point>();
        let value = json!({ "x": 1, "y": 2 });
        let validator = compile(&point, &options()).unwrap();
        assert!(validator.check(&value).unwrap(), "expected a point");
        let value: Static<Schema<Point>> = serde_json::from_value(value).unwrap();
        assert_eq!(value.x + value.y, 3.0);
    }

    #[test]
    fn build_a_bigint_with_bounds_typed_bigint() {
        let metric = nullable(bigint().minimum(0));
        assert_eq!(
            metric,
            json!({ "anyOf": [{ "type": "bigint", "minimum": 0 }, { "type": "null" }] })
        );
        assert_static::<_, Option<i128>>(&metric);
        // Upstream also checks that `3n` passes and `-1n` fails: a bigint is no JSON value, so `serde_json::Value`
        // has none to check, and a JSON number is never a bigint.
        assert!(
            !compile(&metric, &options())
                .unwrap()
                .check(&json!(3))
                .unwrap()
        );
        assert!(
            !compile(&metric, &options())
                .unwrap()
                .check(&json!(-1))
                .unwrap()
        );
    }

    #[test]
    fn type_a_schema_as_given_with_unsafe() {
        #[derive(Debug, Deserialize)]
        struct Usage {
            #[allow(dead_code)]
            input: f64,
            #[allow(dead_code)]
            output: f64,
        }
        #[derive(Debug, Deserialize)]
        #[serde(rename_all = "lowercase")]
        enum Level {
            Low,
            High,
        }
        #[derive(Debug, Deserialize)]
        struct Status {
            #[allow(dead_code)]
            usage: Option<Usage>,
            #[allow(dead_code)]
            level: Level,
        }
        let usage = unsafe_::<Usage>(json!({}));
        let level = unsafe_::<Level>(json!({ "type": "string", "enum": ["low", "high"] }));
        assert_eq!(usage, json!({}));
        assert_eq!(level, json!({ "type": "string", "enum": ["low", "high"] }));
        let status = obj([
            ("usage", nullable(usage.clone()).into()),
            ("level", level.clone().into()),
        ])
        .typed::<Status>();
        assert_static::<_, Status>(&status);
        assert_static::<_, Option<Usage>>(&nullable(usage.clone()));
        let value = json!({ "usage": null, "level": "high" });
        assert!(compile(&status, &options()).unwrap().check(&value).unwrap());
        assert!(matches!(
            serde_json::from_value::<Status>(value).unwrap().level,
            Level::High
        ));
        assert!(matches!(
            serde_json::from_value::<Level>(json!("low")).unwrap(),
            Level::Low
        ));
        // Nothing checks the given type: an unconstrained schema accepts any value.
        assert!(
            compile(&usage, &options())
                .unwrap()
                .check(&json!("not usage"))
                .unwrap()
        );
        assert!(
            !compile(&level, &options())
                .unwrap()
                .check(&json!("medium"))
                .unwrap()
        );
    }

    #[derive(Debug, Deserialize)]
    struct Tree {
        #[allow(dead_code)]
        name: String,
        #[allow(dead_code)]
        children: Vec<Tree>,
    }

    #[derive(Debug, Deserialize)]
    struct List {
        #[allow(dead_code)]
        value: f64,
        #[allow(dead_code)]
        next: Option<Box<List>>,
    }

    fn tree() -> Schema<Tree> {
        recursive::<Tree, _>("Tree", |tree| {
            obj([("name", str().into()), ("children", arr(tree).into())])
        })
    }

    #[test]
    fn build_a_recursive_schema_that_checks_every_level() {
        let tree = tree();
        assert_eq!(
            tree,
            json!({
                "type": "object",
                "properties": { "name": { "type": "string" }, "children": { "type": "array", "items": { "$ref": "Tree" } } },
                "required": ["name", "children"],
                "additionalProperties": false,
                "$id": "Tree",
            })
        );
        assert_static::<_, Tree>(&tree);
        let validator = compile(&tree, &options()).unwrap();
        assert!(
            validator
                .check(&json!({ "name": "a", "children": [{ "name": "b", "children": [] }] }))
                .unwrap()
        );
        let deep = json!({ "name": "a", "children": [{ "name": "b", "children": [{ "name": 1, "children": [] }] }] });
        assert_eq!(
            validator.errors(&deep).unwrap(),
            vec![error(
                "/children/0/children/0/name",
                "type",
                "expected string, got integer"
            )]
        );
    }

    #[test]
    fn nest_recursive_schemas_with_distinct_ids_inside_other_schemas() {
        #[derive(Debug, Deserialize)]
        struct Both {
            #[allow(dead_code)]
            tree: Tree,
            #[allow(dead_code)]
            list: Option<List>,
        }
        let tree = tree();
        let list = recursive::<List, _>("List", |list| {
            obj([("value", num().into()), ("next", nullable(list).into())])
        });
        let both = obj([("tree", tree.into()), ("list", opt(list).into())]).typed::<Both>();
        assert_static::<_, Both>(&both);
        let validator = compile(&both, &options()).unwrap();
        let root = json!({ "name": "a", "children": [{ "name": "b", "children": [] }] });
        let valid =
            json!({ "tree": root, "list": { "value": 1, "next": { "value": 2, "next": null } } });
        assert!(validator.check(&valid).unwrap());
        serde_json::from_value::<Both>(valid).unwrap();
        assert!(!validator.check(
            &json!({ "tree": root, "list": { "value": 1, "next": { "value": "2", "next": null } } })
        ).unwrap());
        assert!(!validator.check(&json!({ "tree": { "name": "a", "children": [{ "name": "b", "children": [{ "name": 3 }] }] } })).unwrap());
    }

    #[test]
    fn compile_into_checks_with_the_declared_semantics() {
        let validator = compile(
            &obj([
                ("name", str().min_length(1).into()),
                ("tags", opt(arr(str()).unique_items(true)).into()),
            ]),
            &options(),
        )
        .unwrap();
        assert!(validator.check(&json!({ "name": "a" })).unwrap());
        assert!(
            validator
                .check(&json!({ "name": "a", "tags": ["x", "y"] }))
                .unwrap()
        );
        assert_eq!(
            validator
                .errors(&json!({ "name": "", "tags": ["x", "x"], "other": 1 }))
                .unwrap(),
            vec![
                error("/name", "minLength", "expected at least 1 characters"),
                error("/tags", "uniqueItems", "expected unique items"),
                error("/other", "additionalProperties", "unknown field"),
            ]
        );
    }
}
