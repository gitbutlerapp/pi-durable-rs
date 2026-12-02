//! Port of packages/schema/test/coerce-typebox.test.ts at upstream 0b251093e.
//!
//! TypeBox 1.3.27's Value.Convert tests, run against the conversion pass of pi-schema's coercion (pass 2 alone, as
//! `Coercer::convert_only`). Upstream builds the schemas with TypeBox; Rust has no TypeBox, so `Type` below returns
//! the JSON that TypeBox 1.3.27's builders give (`JSON.stringify` of each builder's result at the pin). The
//! conversion reads only that JSON structure.
//!
//! Values are `serde_json::Value`, which has no `undefined`, no bigint and no symbol (coerce.rs, "Deviations"): the
//! cases whose schema or value is one of those are skipped as js-only, each with its reason. `Assert.IsEqual` is
//! vitest's `toEqual`, which compares numbers with `Object.is` (so `-0` is not `0`); `is_equal` does the same.
//! The value 3.14 is upstream's literal, not an approximation of pi.
#![allow(clippy::approx_constant)]

use pi_schema::coerce::Coercer;
use pi_schema::compiler::Compiler;
use pi_schema::formats::FORMATS;
use pi_schema::{CompileOptions, compile};
use serde_json::{Map, Value, json};

fn options() -> CompileOptions {
    CompileOptions {
        formats: Some(FORMATS.clone()),
        ..CompileOptions::default()
    }
}

/// Pass 2 alone, as TypeBox's Value.Convert(schema, value).
fn convert(schema: &Value, value: &Value) -> Value {
    let options = options();
    Coercer::new(Compiler::new(schema, &options, false), schema)
        .unwrap()
        .convert_only(value)
}

/// `Value.Check`: compile(schema, { formats }).check(value).unwrap().
fn check(schema: &Value, value: &Value) -> bool {
    compile(schema, &options()).unwrap().check(value).unwrap()
}

/// `Assert.IsEqual`, vitest's `toEqual`: structural, numbers by `Object.is`.
fn is_equal(actual: &Value, expected: &Value) {
    assert!(
        js_equal(actual, expected),
        "expected {expected}, got {actual}"
    );
}

fn js_equal(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Number(x), Value::Number(y)) => {
            let (x, y) = (x.as_f64().unwrap(), y.as_f64().unwrap());
            x == y && x.is_sign_negative() == y.is_sign_negative()
        }
        (Value::Array(x), Value::Array(y)) => {
            x.len() == y.len() && x.iter().zip(y).all(|(x, y)| js_equal(x, y))
        }
        (Value::Object(x), Value::Object(y)) => {
            x.len() == y.len()
                && x.iter()
                    .all(|(key, x)| y.get(key).is_some_and(|y| js_equal(x, y)))
        }
        _ => a == b,
    }
}

/// TypeBox 1.3.27's builders, as the JSON they return.
struct Type;

/// A number as a record key or a template literal part, as TypeBox writes its pattern.
const NUMBER_PATTERN: &str = "-?(?:0|[1-9][0-9]*)(?:\\.[0-9]+)?";

impl Type {
    fn any() -> Value {
        json!({})
    }

    fn unknown() -> Value {
        json!({})
    }

    fn never() -> Value {
        json!({ "not": {} })
    }

    fn number() -> Value {
        json!({ "type": "number" })
    }

    fn integer() -> Value {
        json!({ "type": "integer" })
    }

    fn string() -> Value {
        json!({ "type": "string" })
    }

    fn string_with(options: Value) -> Value {
        with(Self::string(), options)
    }

    fn boolean() -> Value {
        json!({ "type": "boolean" })
    }

    fn boolean_with(options: Value) -> Value {
        with(Self::boolean(), options)
    }

    fn null() -> Value {
        json!({ "type": "null" })
    }

    fn array(items: Value) -> Value {
        json!({ "type": "array", "items": items })
    }

    /// `Type.Object(properties)`: `required` lists the properties not marked by `Type::optional`, and is left out
    /// when there are none.
    fn object(properties: Vec<(&str, Value)>) -> Value {
        let mut required = Vec::new();
        let mut props = Map::new();
        for (key, mut schema) in properties {
            let optional = schema
                .as_object_mut()
                .and_then(|s| s.shift_remove("~optional"))
                .is_some();
            if !optional {
                required.push(Value::from(key));
            }
            props.insert(key.to_string(), schema);
        }
        let mut out = Map::new();
        out.insert("type".into(), json!("object"));
        if !required.is_empty() {
            out.insert("required".into(), Value::Array(required));
        }
        out.insert("properties".into(), Value::Object(props));
        Value::Object(out)
    }

    fn object_with(properties: Vec<(&str, Value)>, options: Value) -> Value {
        with(Self::object(properties), options)
    }

    /// A mark for `Type::object`, which leaves the property out of `required`; TypeBox's mark is not enumerable.
    fn optional(schema: Value) -> Value {
        with(schema, json!({ "~optional": true }))
    }

    fn union(branches: Vec<Value>) -> Value {
        json!({ "anyOf": branches })
    }

    fn intersect(members: Vec<Value>) -> Value {
        json!({ "allOf": members })
    }

    fn enum_(values: Value) -> Value {
        json!({ "enum": values })
    }

    fn literal(value: Value) -> Value {
        let t = match &value {
            Value::String(_) => "string",
            Value::Number(_) => "number",
            Value::Bool(_) => "boolean",
            _ => unreachable!("TypeBox literals are strings, numbers and booleans"),
        };
        json!({ "type": t, "const": value })
    }

    /// `Type.Record(key, value)`: one pattern property for the key schema (`Type.String()` any key, `Type.Number()`
    /// a number, a string's own `pattern`).
    fn record(key: Value, value: Value) -> Value {
        let pattern = match (key.get("pattern"), key["type"].as_str()) {
            (Some(Value::String(pattern)), _) => pattern.clone(),
            (_, Some("number")) => format!("^{NUMBER_PATTERN}$"),
            _ => "^.*$".to_string(),
        };
        let mut patterns = Map::new();
        patterns.insert(pattern, value);
        json!({ "type": "object", "patternProperties": patterns })
    }

    fn record_with(key: Value, value: Value, options: Value) -> Value {
        with(Self::record(key, value), options)
    }

    /// `Type.TemplateLiteral(source)`: a string with the pattern TypeBox makes of the template.
    fn template_literal(pattern: &str) -> Value {
        json!({ "type": "string", "pattern": pattern })
    }

    fn tuple(items: Vec<Value>) -> Value {
        let len = items.len();
        json!({ "type": "array", "additionalItems": false, "items": items, "minItems": len })
    }
}

/// `schema` with the keys of `options` added after its own.
fn with(mut schema: Value, options: Value) -> Value {
    let Value::Object(options) = options else {
        unreachable!("options are an object")
    };
    schema.as_object_mut().unwrap().extend(options);
    schema
}

mod value_convert_any {
    use super::*;

    #[test]
    fn should_convert_1() {
        let t = Type::any();
        let r = convert(&t, &json!(null));
        is_equal(&r, &json!(null));
    }

    // skip: Should Convert 2: js-only: it converts undefined, which no serde_json::Value is

    #[test]
    fn should_convert_3() {
        let t = Type::any();
        let r = convert(&t, &json!("hello"));
        is_equal(&r, &json!("hello"));
    }

    #[test]
    fn should_convert_4() {
        let t = Type::any();
        let r = convert(&t, &json!(42));
        is_equal(&r, &json!(42));
    }

    #[test]
    fn should_convert_5() {
        let t = Type::any();
        let r = convert(&t, &json!(true));
        is_equal(&r, &json!(true));
    }

    #[test]
    fn should_convert_6() {
        let t = Type::any();
        let r = convert(&t, &json!({ "x": 1 }));
        is_equal(&r, &json!({ "x": 1 }));
    }

    #[test]
    fn should_convert_7() {
        let t = Type::any();
        let r = convert(&t, &json!([1, 2, 3]));
        is_equal(&r, &json!([1, 2, 3]));
    }

    // Skipped upstream: the schema or the value has no JSON form.
    #[test]
    #[ignore = "upstream-skips: the schema or the value has no JSON form (a symbol)"]
    fn should_convert_8() {
        // Type.Symbol() and Symbol("x-symbol") have no serde_json::Value, so there is nothing to convert.
    }
}

mod value_convert_array {
    use super::*;

    #[test]
    fn should_convert_1() {
        let t = Type::array(Type::number());
        let r = convert(
            &t,
            &json!([1, 3.14, "1", "3.14", true, false, "true", "false", "hello"]),
        );
        is_equal(&r, &json!([1, 3.14, 1, 3.14, 1, 0, 1, 0, "hello"]));
    }

    #[test]
    fn should_convert_2() {
        let t = Type::array(Type::boolean());
        let r = convert(
            &t,
            &json!([1, 3.14, "1", "3.14", true, false, "true", "false", "hello"]),
        );
        is_equal(
            &r,
            &json!([true, 3.14, true, "3.14", true, false, true, false, "hello"]),
        );
    }

    #[test]
    fn should_convert_3() {
        let t = Type::array(Type::string());
        let r = convert(
            &t,
            &json!([1, 3.14, "1", "3.14", true, false, "true", "false", "hello"]),
        );
        is_equal(
            &r,
            &json!([
                "1", "3.14", "1", "3.14", "true", "false", "true", "false", "hello"
            ]),
        );
    }

    // ------------------------------------------------------------------
    // Added support for Array coercion
    //
    // https://github.com/sinclairzx81/typebox/issues/1469
    // ------------------------------------------------------------------
    #[test]
    fn should_convert_4() {
        let t = Type::array(Type::number());
        let r = convert(&t, &json!("1"));
        is_equal(&r, &json!([1]));
    }

    #[test]
    fn should_convert_5() {
        let t = Type::array(Type::number());
        let r = convert(&t, &json!([]));
        is_equal(&r, &json!([]));
    }

    #[test]
    fn should_convert_6() {
        let t = Type::array(Type::number());
        let r = convert(&t, &json!(42));
        is_equal(&r, &json!([42]));
    }

    #[test]
    fn should_convert_7() {
        let t = Type::array(Type::boolean());
        let r = convert(&t, &json!(true));
        is_equal(&r, &json!([true]));
    }

    #[test]
    fn should_convert_8() {
        let t = Type::array(Type::null());
        let r = convert(&t, &json!(null));
        is_equal(&r, &json!([null]));
    }

    // skip: Should Convert 9: js-only: it wraps undefined into an array, and no serde_json::Value is undefined
    // skip: Should Convert 10: js-only: Type.BigInt() and 1n have no serde_json::Value

    #[test]
    fn should_convert_11() {
        let t = Type::array(Type::object(vec![]));
        let r = convert(&t, &json!({}));
        is_equal(&r, &json!([{}]));
    }

    #[test]
    fn should_convert_12() {
        let t = Type::array(Type::object(vec![("x", Type::number())]));
        let r = convert(&t, &json!({ "x": 1 }));
        is_equal(&r, &json!([{ "x": 1 }]));
    }

    #[test]
    fn should_convert_13() {
        let t = Type::array(Type::number());
        let r = convert(&t, &json!("42"));
        is_equal(&r, &json!([42]));
    }

    #[test]
    fn should_convert_14() {
        let t = Type::array(Type::boolean());
        let r = convert(&t, &json!("true"));
        is_equal(&r, &json!([true]));
    }

    #[test]
    fn should_convert_15() {
        let t = Type::array(Type::boolean());
        let r = convert(&t, &json!(0));
        is_equal(&r, &json!([false]));
    }

    #[test]
    fn should_convert_16() {
        let t = Type::array(Type::number());
        let r = convert(&t, &json!("hello"));
        is_equal(&r, &json!(["hello"]));
    }

    #[test]
    fn should_convert_17() {
        let t = Type::array(Type::number());
        let r = convert(&t, &json!([1]));
        is_equal(&r, &json!([1]));
    }

    #[test]
    fn should_convert_18() {
        let t = Type::array(Type::array(Type::number()));
        let r = convert(&t, &json!([1, 2, 3]));
        assert!(check(&t, &r));
    }

    #[test]
    fn should_convert_19() {
        let t = Type::array(Type::number());
        let r = convert(&t, &json!({ "0": 1, "length": 1 }));
        is_equal(&r, &json!([{ "0": 1, "length": 1 }]));
    }

    #[test]
    fn should_convert_20() {
        let t = Type::array(Type::array(Type::number()));
        let r = convert(&t, &json!(42));
        assert!(check(&t, &r));
    }

    // ------------------------------------------------------------------
    // Union
    // ------------------------------------------------------------------
    #[test]
    fn should_convert_21() {
        let t = Type::array(Type::union(vec![Type::number(), Type::string()]));
        let r = convert(&t, &json!(1));
        assert!(check(&t, &r));
    }

    #[test]
    fn should_convert_22() {
        let t = Type::array(Type::union(vec![Type::number(), Type::string()]));
        let r = convert(&t, &json!("hello"));
        assert!(check(&t, &r));
    }

    #[test]
    fn should_convert_23() {
        let t = Type::array(Type::union(vec![Type::number(), Type::string()]));
        let r = convert(&t, &json!([1, "hello", true, "3.14"]));
        assert!(check(&t, &r));
    }

    #[test]
    fn should_convert_24() {
        let t = Type::union(vec![Type::array(Type::number()), Type::string()]);
        let r = convert(&t, &json!("1"));
        assert!(check(&t, &r));
    }

    #[test]
    fn should_convert_25() {
        let t = Type::array(Type::union(vec![
            Type::array(Type::number()),
            Type::string(),
        ]));
        let r = convert(&t, &json!(42));
        assert!(check(&t, &r));
    }

    // ------------------------------------------------------------------
    // Embedded Intersect
    // ------------------------------------------------------------------
    #[test]
    fn should_convert_26() {
        let t = Type::array(Type::intersect(vec![
            Type::object(vec![("x", Type::number())]),
            Type::object(vec![("y", Type::number())]),
        ]));
        let r = convert(&t, &json!({ "x": 1, "y": 2 }));
        assert!(check(&t, &r));
    }

    #[test]
    fn should_convert_27() {
        let t = Type::array(Type::intersect(vec![
            Type::object(vec![("x", Type::number())]),
            Type::object(vec![("y", Type::number())]),
        ]));
        let r = convert(
            &t,
            &json!([
                { "x": "1", "y": "2" },
                { "x": "3", "y": "4" },
            ]),
        );
        assert!(check(&t, &r));
    }

    #[test]
    fn should_convert_28() {
        let t = Type::intersect(vec![
            Type::array(Type::number()),
            Type::array(Type::number()),
        ]);
        let r = convert(&t, &json!(42));
        assert!(check(&t, &r));
    }

    #[test]
    fn should_convert_29() {
        let t = Type::intersect(vec![
            Type::array(Type::number()),
            Type::object(vec![("x", Type::number())]),
        ]);
        let r = convert(&t, &json!(42));
        assert!(!check(&t, &r));
    }
}

mod value_convert_boolean {
    use super::*;

    #[test]
    fn should_convert_1() {
        let t = Type::boolean();
        let r = convert(&t, &json!("1"));
        is_equal(&r, &json!(true));
    }

    #[test]
    fn should_convert_2() {
        let t = Type::boolean();
        let r = convert(&t, &json!("3.14"));
        is_equal(&r, &json!("3.14"));
    }

    #[test]
    fn should_convert_3() {
        let t = Type::boolean();
        let r = convert(&t, &json!("true"));
        is_equal(&r, &json!(true));
    }

    #[test]
    fn should_convert_4() {
        let t = Type::boolean();
        let r = convert(&t, &json!("false"));
        is_equal(&r, &json!(false));
    }

    #[test]
    fn should_convert_5() {
        let t = Type::boolean();
        let r = convert(&t, &json!(1));
        is_equal(&r, &json!(true));
    }

    #[test]
    fn should_convert_6() {
        let t = Type::boolean();
        let r = convert(&t, &json!(3.14));
        is_equal(&r, &json!(3.14));
    }

    #[test]
    fn should_convert_7() {
        let t = Type::boolean();
        let r = convert(&t, &json!(1.1));
        is_equal(&r, &json!(1.1));
    }

    #[test]
    fn should_convert_8() {
        let t = Type::boolean();
        let r = convert(&t, &json!(true));
        is_equal(&r, &json!(true));
    }

    #[test]
    fn should_convert_9() {
        let t = Type::boolean();
        let r = convert(&t, &json!(false));
        is_equal(&r, &json!(false));
    }

    // ----------------------------------------------------------
    // Casts
    // ----------------------------------------------------------
    #[test]
    fn should_convert_10() {
        let value = json!("hello");
        let result = convert(&Type::boolean(), &value);
        is_equal(&result, &json!("hello"));
    }

    #[test]
    fn should_convert_11() {
        let value = json!("true");
        let result = convert(&Type::boolean(), &value);
        is_equal(&result, &json!(true));
    }

    #[test]
    fn should_convert_12() {
        let value = json!("TRUE");
        let result = convert(&Type::boolean(), &value);
        is_equal(&result, &json!(true));
    }

    #[test]
    fn should_convert_13() {
        let value = json!("false");
        let result = convert(&Type::boolean(), &value);
        is_equal(&result, &json!(false));
    }

    #[test]
    fn should_convert_14() {
        let value = json!("0");
        let result = convert(&Type::boolean(), &value);
        is_equal(&result, &json!(false));
    }

    #[test]
    fn should_convert_15() {
        let value = json!("1");
        let result = convert(&Type::boolean(), &value);
        is_equal(&result, &json!(true));
    }

    #[test]
    fn should_convert_16() {
        let value = json!("0");
        let result = convert(&Type::boolean_with(json!({ "default": true })), &value);
        is_equal(&result, &json!(false));
    }

    #[test]
    fn should_convert_17() {
        let value = json!("1");
        let result = convert(&Type::boolean_with(json!({ "default": false })), &value);
        is_equal(&result, &json!(true));
    }

    #[test]
    fn should_convert_18() {
        let value = json!("2");
        let result = convert(&Type::boolean_with(json!({ "default": true })), &value);
        is_equal(&result, &json!("2"));
    }

    #[test]
    fn should_convert_19() {
        let value = json!(0);
        let result = convert(&Type::boolean(), &value);
        is_equal(&result, &json!(false));
    }

    // skip: Should Convert 20: js-only: it converts the bigint 1n, which no serde_json::Value is

    #[test]
    fn should_convert_21() {
        let value = json!(1);
        let result = convert(&Type::boolean(), &value);
        is_equal(&result, &json!(true));
    }

    #[test]
    fn should_convert_22() {
        let value = json!(2);
        let result = convert(&Type::boolean(), &value);
        is_equal(&result, &json!(2));
    }

    #[test]
    fn should_convert_23() {
        let value = json!(0);
        let result = convert(&Type::boolean_with(json!({ "default": true })), &value);
        is_equal(&result, &json!(false));
    }

    #[test]
    fn should_convert_24() {
        let value = json!(1);
        let result = convert(&Type::boolean_with(json!({ "default": false })), &value);
        is_equal(&result, &json!(true));
    }

    #[test]
    fn should_convert_25() {
        let value = json!(2);
        let result = convert(&Type::boolean_with(json!({ "default": true })), &value);
        is_equal(&result, &json!(2));
    }

    #[test]
    fn should_convert_26() {
        let value = json!(true);
        let result = convert(&Type::boolean(), &value);
        is_equal(&result, &json!(true));
    }

    #[test]
    fn should_convert_27() {
        let value = json!(false);
        let result = convert(&Type::boolean(), &value);
        is_equal(&result, &json!(false));
    }

    #[test]
    fn should_convert_28() {
        let value = json!({});
        let result = convert(&Type::boolean(), &value);
        is_equal(&result, &json!({}));
    }

    #[test]
    fn should_convert_29() {
        let value = json!([]);
        let result = convert(&Type::boolean(), &value);
        is_equal(&result, &json!([]));
    }

    // ------------------------------------------------------------------
    // Coverage
    // ------------------------------------------------------------------
    // skip: Should Convert 17: js-only: it converts BigInt(0), which no serde_json::Value is
    // skip: Should Convert 18: js-only: it converts BigInt(1), which no serde_json::Value is
    // skip: Should Convert 19: js-only: it converts BigInt(2), which no serde_json::Value is

    #[test]
    fn should_convert_20_2() {
        let t = Type::boolean();
        let r = convert(&t, &json!(true));
        is_equal(&r, &json!(true));
    }

    #[test]
    fn should_convert_21_2() {
        let t = Type::boolean();
        let r = convert(&t, &json!(false));
        is_equal(&r, &json!(false));
    }

    #[test]
    fn should_convert_22_2() {
        let t = Type::boolean();
        let r = convert(&t, &json!(null));
        is_equal(&r, &json!(false));
    }

    // skip: Should Convert 23: js-only: it converts undefined, which no serde_json::Value is
}

mod value_convert_enum {
    use super::*;

    #[test]
    fn should_convert_1() {
        let t = Type::object(vec![("x", Type::enum_(json!([1, 2, "hello"])))]);
        let r0 = convert(&t, &json!({ "x": "1" }));
        let r1 = convert(&t, &json!({ "x": "2" }));
        let r2 = convert(&t, &json!({ "x": "hello" }));
        let r3 = convert(&t, &json!({ "x": "world" }));
        is_equal(&r0, &json!({ "x": 1 }));
        is_equal(&r1, &json!({ "x": 2 }));
        is_equal(&r2, &json!({ "x": "hello" }));
        is_equal(&r3, &json!({ "x": "world" }));
    }
}

mod value_convert_integer {
    use super::*;

    #[test]
    fn should_convert_1() {
        let t = Type::integer();
        let r = convert(&t, &json!("3.14"));
        is_equal(&r, &json!(3));
    }

    #[test]
    fn should_convert_2() {
        let t = Type::integer();
        let r = convert(&t, &json!("42"));
        is_equal(&r, &json!(42));
    }

    #[test]
    fn should_convert_3() {
        let t = Type::integer();
        let r = convert(&t, &json!(true));
        is_equal(&r, &json!(1));
    }

    #[test]
    fn should_convert_4() {
        let t = Type::integer();
        let r = convert(&t, &json!(false));
        is_equal(&r, &json!(0));
    }

    #[test]
    fn should_convert_5() {
        let t = Type::integer();
        let r = convert(&t, &json!(3.14));
        is_equal(&r, &json!(3));
    }

    // ----------------------------------------------------------
    // Casts
    // ----------------------------------------------------------
    #[test]
    fn should_convert_6() {
        let value = json!("hello");
        let result = convert(&Type::integer(), &value);
        is_equal(&result, &json!("hello"));
    }

    #[test]
    fn should_convert_7() {
        let value = json!("3.14");
        let result = convert(&Type::integer(), &value);
        is_equal(&result, &json!(3));
    }

    #[test]
    fn should_convert_8() {
        let value = json!("-0");
        let result = convert(&Type::integer(), &value);
        is_equal(&result, &json!(-0.0));
    }

    #[test]
    fn should_convert_9() {
        let value = json!("-100");
        let result = convert(&Type::integer(), &value);
        is_equal(&result, &json!(-100));
    }

    #[test]
    fn should_convert_10() {
        let value = json!(42);
        let result = convert(&Type::integer(), &value);
        is_equal(&result, &json!(42));
    }

    #[test]
    fn should_convert_11() {
        let value = json!(true);
        let result = convert(&Type::integer(), &value);
        is_equal(&result, &json!(1));
    }

    #[test]
    fn should_convert_12() {
        let value = json!(false);
        let result = convert(&Type::integer(), &value);
        is_equal(&result, &json!(0));
    }

    #[test]
    fn should_convert_13() {
        let value = json!({});
        let result = convert(&Type::integer(), &value);
        is_equal(&result, &json!({}));
    }

    #[test]
    fn should_convert_14() {
        let value = json!([]);
        let result = convert(&Type::integer(), &value);
        is_equal(&result, &json!([]));
    }

    // ----------------------------------------------------------
    // https://github.com/sinclairzx81/typebox/issues/1147
    // ----------------------------------------------------------
    #[test]
    fn should_convert_15() {
        let n = json!(1738213389080_i64);
        let r = convert(&Type::integer(), &n);
        is_equal(&r, &n);
    }

    #[test]
    fn should_convert_16() {
        let n = json!(1_738_213_389_080.555_5);
        let r = convert(&Type::integer(), &n);
        is_equal(&r, &json!(1738213389080_i64));
    }

    #[test]
    fn should_convert_17() {
        let n = json!("1738213389080");
        let r = convert(&Type::integer(), &n);
        is_equal(&r, &json!(1738213389080_i64));
    }

    #[test]
    fn should_convert_18() {
        let n = json!("1738213389080.555");
        let r = convert(&Type::integer(), &n);
        is_equal(&r, &json!(1738213389080_i64));
    }
}

mod value_convert_intersect {
    use super::*;

    #[test]
    fn should_convert_intersected_objects() {
        let t = Type::intersect(vec![
            Type::object(vec![("x", Type::number())]),
            Type::object(vec![("y", Type::number())]),
        ]);
        let r = convert(&t, &json!({ "x": "1", "y": "2" }));
        is_equal(&r, &json!({ "x": 1, "y": 2 }));
    }

    // ----------------------------------------------------------------
    // Intersection Complex
    // ----------------------------------------------------------------
    #[test]
    fn should_complex_intersect_1() {
        let t = Type::intersect(vec![
            Type::number(),
            Type::object(vec![("x", Type::number())]),
            Type::object(vec![("y", Type::number())]),
        ]);
        let r = convert(&t, &json!({ "x": "1", "y": "2" }));
        is_equal(&r, &json!({ "x": 1, "y": 2 }));
    }

    #[test]
    fn should_complex_intersect_2() {
        let t = Type::intersect(vec![
            Type::object(vec![("x", Type::number())]),
            Type::object(vec![("y", Type::number())]),
            Type::number(),
        ]);
        let r = convert(&t, &json!({ "x": "3", "y": "4" }));
        is_equal(&r, &json!({ "x": 3, "y": 4 }));
    }

    // Differs from TypeBox: allOf converts with each member in turn; TypeBox first merges an intersection into one
    // object and drops the number.
    #[test]
    fn should_complex_intersect_3() {
        let t = Type::intersect(vec![
            Type::number(), // lost in Evaluate
            Type::object(vec![("x", Type::number())]),
            Type::object(vec![("y", Type::number())]),
        ]);
        let r = convert(&t, &json!("123"));
        is_equal(&r, &json!(123));
    }
}

mod value_convert_literal {
    use super::*;

    #[test]
    fn literalstring_should_convert_1() {
        let t = Type::literal(json!("1"));
        let r = convert(&t, &json!(1));
        is_equal(&r, &json!("1"));
    }

    #[test]
    fn literalstring_should_convert_2() {
        let t = Type::literal(json!("1"));
        let r = convert(&t, &json!(2));
        is_equal(&r, &json!(2));
    }

    #[test]
    fn literalstring_should_convert_3() {
        let t = Type::literal(json!("true"));
        let r = convert(&t, &json!(true));
        is_equal(&r, &json!("true"));
    }

    // ------------------------------------------------------------------
    // LiteralNumber
    // ------------------------------------------------------------------
    #[test]
    fn literalnumber_should_convert_1() {
        let t = Type::literal(json!(3.14));
        let r = convert(&t, &json!("3.14"));
        is_equal(&r, &json!(3.14));
    }

    #[test]
    fn literalnumber_should_convert_2() {
        let t = Type::literal(json!(3.14));
        let r = convert(&t, &json!("3.15"));
        is_equal(&r, &json!("3.15"));
    }

    #[test]
    fn literalnumber_should_convert_3() {
        let t = Type::literal(json!(1));
        let r = convert(&t, &json!(true));
        is_equal(&r, &json!(1));
    }

    #[test]
    fn literalnumber_should_convert_4() {
        let t = Type::literal(json!(0));
        let r = convert(&t, &json!(false));
        is_equal(&r, &json!(0));
    }

    #[test]
    fn literalnumber_should_convert_5() {
        let t = Type::literal(json!(2));
        let r = convert(&t, &json!(true));
        is_equal(&r, &json!(true));
    }

    // ------------------------------------------------------------------
    // LiteralBoolean
    // ------------------------------------------------------------------
    #[test]
    fn literalboolean_should_convert_1() {
        let t = Type::literal(json!(true));
        let r = convert(&t, &json!(3.14));
        is_equal(&r, &json!(3.14));
    }

    #[test]
    fn literalboolean_should_convert_2() {
        let t = Type::literal(json!(true));
        let r = convert(&t, &json!(1));
        is_equal(&r, &json!(true));
    }

    #[test]
    fn literalboolean_should_convert_3() {
        let t = Type::literal(json!(true));
        let r = convert(&t, &json!("true"));
        is_equal(&r, &json!(true));
    }

    #[test]
    fn literalboolean_should_convert_4() {
        let t = Type::literal(json!(false));
        let r = convert(&t, &json!("false"));
        is_equal(&r, &json!(false));
    }

    #[test]
    fn literalboolean_should_convert_5() {
        let t = Type::literal(json!(true));
        let r = convert(&t, &json!("1"));
        is_equal(&r, &json!(true));
    }

    #[test]
    fn literalboolean_should_convert_6() {
        let t = Type::literal(json!(false));
        let r = convert(&t, &json!("0"));
        is_equal(&r, &json!(false));
    }

    #[test]
    fn literalboolean_should_convert_7() {
        let t = Type::literal(json!(false));
        let r = convert(&t, &json!("2"));
        is_equal(&r, &json!("2"));
    }

    // ------------------------------------------------------------------
    // LiteralBigInt
    // ------------------------------------------------------------------
    // skip: LiteralBigInt: Should convert 1: js-only: Type.Literal(100n) is a bigint const, and no serde_json::Value is a bigint
    // skip: LiteralBigInt: Should convert 2: js-only: Type.Literal(100n) is a bigint const, and no serde_json::Value is a bigint
    // skip: LiteralBigInt: Should convert 3: js-only: Type.Literal(1n) is a bigint const, and no serde_json::Value is a bigint
    // skip: LiteralBigInt: Should convert 4: js-only: Type.Literal(0n) is a bigint const, and no serde_json::Value is a bigint
    // skip: LiteralBigInt: Should convert 5: js-only: Type.Literal(1n) is a bigint const, and no serde_json::Value is a bigint
    // skip: LiteralBigInt: Should convert 6: js-only: Type.Literal(0n) is a bigint const, and no serde_json::Value is a bigint
    // skip: LiteralBigInt: Should convert 7: js-only: Type.Literal(100n) is a bigint const, and no serde_json::Value is a bigint
    // ------------------------------------------------------------------
    // LiteralBigInt
    // ------------------------------------------------------------------
    // skip: LiteralBigInt: Should convert 1: js-only: Type.Literal(100n) is a bigint const, and no serde_json::Value is a bigint
    // skip: LiteralBigInt: Should convert 2: js-only: Type.Literal(100n) is a bigint const, and no serde_json::Value is a bigint
    // skip: LiteralBigInt: Should convert 3: js-only: Type.Literal(1n) is a bigint const, and no serde_json::Value is a bigint
    // skip: LiteralBigInt: Should convert 4: js-only: Type.Literal(0n) is a bigint const, and no serde_json::Value is a bigint
    // skip: LiteralBigInt: Should convert 5: js-only: Type.Literal(1n) is a bigint const, and no serde_json::Value is a bigint
    // skip: LiteralBigInt: Should convert 6: js-only: Type.Literal(0n) is a bigint const, and no serde_json::Value is a bigint
    // skip: LiteralBigInt: Should convert 7: js-only: Type.Literal(100n) is a bigint const, and no serde_json::Value is a bigint
}

mod value_convert_never {
    use super::*;

    #[test]
    fn should_not_1() {
        let t = Type::never();
        let r = convert(&t, &json!(true));
        is_equal(&r, &json!(true));
    }

    #[test]
    fn should_not_2() {
        let t = Type::never();
        let r = convert(&t, &json!(42));
        is_equal(&r, &json!(42));
    }

    #[test]
    fn should_not_3() {
        let t = Type::never();
        let r = convert(&t, &json!("true"));
        is_equal(&r, &json!("true"));
    }
}

mod value_convert_null {
    use super::*;

    #[test]
    fn should_convert_1() {
        let t = Type::null();
        let r = convert(&t, &json!("null"));
        is_equal(&r, &json!(null));
    }

    #[test]
    fn should_convert_2() {
        let t = Type::null();
        let r = convert(&t, &json!("NULL"));
        is_equal(&r, &json!(null));
    }

    #[test]
    fn should_convert_3() {
        let t = Type::null();
        let r = convert(&t, &json!("nil"));
        is_equal(&r, &json!("nil"));
    }

    #[test]
    fn should_convert_4() {
        let t = Type::null();
        let r = convert(&t, &json!("undefined"));
        is_equal(&r, &json!(null));
    }

    #[test]
    fn should_convert_5() {
        let t = Type::null();
        let r = convert(&t, &json!("hello"));
        is_equal(&r, &json!("hello"));
    }

    #[test]
    fn should_convert_6() {
        let t = Type::null();
        let r = convert(&t, &json!(null));
        is_equal(&r, &json!(null));
    }

    #[test]
    fn should_convert_7() {
        let t = Type::null();
        let r = convert(&t, &json!(0));
        is_equal(&r, &json!(null));
    }

    #[test]
    fn should_convert_8() {
        let t = Type::null();
        let r = convert(&t, &json!(false));
        is_equal(&r, &json!(null));
    }

    #[test]
    fn should_convert_9() {
        let t = Type::null();
        let r = convert(&t, &json!(""));
        is_equal(&r, &json!(null));
    }

    // ------------------------------------------------------------------
    // Coverage
    // ------------------------------------------------------------------
    // skip: Should Convert 10: js-only: it converts BigInt(0), which no serde_json::Value is
    // skip: Should Convert 11: js-only: it converts BigInt(1), which no serde_json::Value is

    #[test]
    fn should_convert_12() {
        let t = Type::null();
        let r = convert(&t, &json!(false));
        is_equal(&r, &json!(null));
    }

    #[test]
    fn should_convert_13() {
        let t = Type::null();
        let r = convert(&t, &json!(true));
        is_equal(&r, &json!(true));
    }

    #[test]
    fn should_convert_14() {
        let t = Type::null();
        let r = convert(&t, &json!(0));
        is_equal(&r, &json!(null));
    }

    #[test]
    fn should_convert_15() {
        let t = Type::null();
        let r = convert(&t, &json!(1));
        is_equal(&r, &json!(1));
    }

    #[test]
    fn should_convert_16() {
        let t = Type::null();
        let r = convert(&t, &json!(null));
        is_equal(&r, &json!(null));
    }

    // skip: Should Convert 17: js-only: it converts undefined, which no serde_json::Value is

    // Skipped upstream: the schema or the value has no JSON form.
    #[test]
    #[ignore = "upstream-skips: the schema or the value has no JSON form (a symbol)"]
    fn should_convert_18() {
        // Symbol("hello") has no serde_json::Value, so there is nothing to convert.
    }
}

mod value_convert_number {
    use super::*;

    #[test]
    fn should_convert_1() {
        let t = Type::number();
        let r = convert(&t, &json!("3.14"));
        is_equal(&r, &json!(3.14));
    }

    #[test]
    fn should_convert_2() {
        let t = Type::number();
        let r = convert(&t, &json!("42"));
        is_equal(&r, &json!(42));
    }

    #[test]
    fn should_convert_3() {
        let t = Type::number();
        let r = convert(&t, &json!(true));
        is_equal(&r, &json!(1));
    }

    #[test]
    fn should_convert_4() {
        let t = Type::number();
        let r = convert(&t, &json!(false));
        is_equal(&r, &json!(0));
    }

    #[test]
    fn should_convert_5() {
        let t = Type::number();
        let r = convert(&t, &json!(3.14));
        is_equal(&r, &json!(3.14));
    }

    // ----------------------------------------------------------
    // Casts
    // ----------------------------------------------------------
    #[test]
    fn should_convert_6() {
        let t = Type::number();
        let r = convert(&t, &json!("hello"));
        is_equal(&r, &json!("hello"));
    }

    #[test]
    fn should_convert_7() {
        let t = Type::number();
        let r = convert(&t, &json!("3.14"));
        is_equal(&r, &json!(3.14));
    }

    #[test]
    fn should_convert_8() {
        let t = Type::number();
        let r = convert(&t, &json!("-0"));
        is_equal(&r, &json!(-0.0));
    }

    #[test]
    fn should_convert_9() {
        let t = Type::number();
        let r = convert(&t, &json!("-100"));
        is_equal(&r, &json!(-100));
    }

    #[test]
    fn should_convert_10() {
        let t = Type::number();
        let r = convert(&t, &json!(42));
        is_equal(&r, &json!(42));
    }

    #[test]
    fn should_convert_11() {
        let t = Type::number();
        let r = convert(&t, &json!(true));
        is_equal(&r, &json!(1));
    }

    #[test]
    fn should_convert_12() {
        let t = Type::number();
        let r = convert(&t, &json!(false));
        is_equal(&r, &json!(0));
    }

    #[test]
    fn should_convert_13() {
        let t = Type::number();
        let r = convert(&t, &json!({}));
        is_equal(&r, &json!({}));
    }

    #[test]
    fn should_convert_14() {
        let t = Type::number();
        let r = convert(&t, &json!([]));
        is_equal(&r, &json!([]));
    }

    // ------------------------------------------------------------------
    // Coverage
    // ------------------------------------------------------------------
    // skip: Should Convert 10: js-only: it converts BigInt(0), which no serde_json::Value is
    // skip: Should Convert 11: js-only: it converts a bigint above 2^53, which no serde_json::Value is

    #[test]
    fn should_convert_12_2() {
        let t = Type::number();
        let r = convert(&t, &json!(null));
        is_equal(&r, &json!(0));
    }

    #[test]
    fn should_convert_13_2() {
        let t = Type::number();
        let r = convert(&t, &json!("false"));
        is_equal(&r, &json!(0));
    }

    #[test]
    fn should_convert_14_2() {
        let t = Type::number();
        let r = convert(&t, &json!("true"));
        is_equal(&r, &json!(1));
    }

    #[test]
    fn should_convert_15() {
        let t = Type::number();
        let r = convert(&t, &json!("123"));
        is_equal(&r, &json!(123));
    }

    #[test]
    fn should_convert_16() {
        let t = Type::number();
        let r = convert(&t, &json!("123.456"));
        is_equal(&r, &json!(123.456));
    }

    #[test]
    fn should_convert_17() {
        let t = Type::number();
        let r = convert(&t, &json!("123.456"));
        is_equal(&r, &json!(123.456));
    }

    #[test]
    fn should_convert_18() {
        let t = Type::number();
        let r = convert(&t, &json!("123n"));
        is_equal(&r, &json!(123));
    }

    // skip: Should Convert 19: js-only: it converts undefined, which no serde_json::Value is

    #[test]
    fn should_convert_20() {
        let t = Type::number();
        let r = convert(&t, &json!("90071992547409910n")); // trailing 0 too large
        is_equal(&r, &json!("90071992547409910n"));
    }
}

mod value_convert_object {
    use super::*;

    #[test]
    fn should_convert_1() {
        let t = Type::object(vec![
            ("x", Type::number()),
            ("y", Type::boolean()),
            ("z", Type::boolean()),
        ]);
        let r = convert(&t, &json!({ "x": "42", "y": "true", "z": "hello" }));
        is_equal(&r, &json!({ "x": 42, "y": true, "z": "hello" }));
    }

    #[test]
    fn should_convert_2() {
        let t = Type::object(vec![("x", Type::number()), ("y", Type::boolean())]);
        let r = convert(&t, &json!({ "x": "42", "y": "true", "z": "hello" }));
        is_equal(&r, &json!({ "x": 42, "y": true, "z": "hello" }));
    }

    #[test]
    fn should_convert_3() {
        let t = Type::object(vec![("x", Type::number())]);
        let r = convert(&t, &json!({}));
        is_equal(&r, &json!({}));
    }

    #[test]
    fn should_convert_4() {
        let t = Type::object_with(
            vec![("x", Type::number())],
            json!({ "additionalProperties": Type::null() }),
        );
        let r = convert(&t, &json!({ "x": "1", "y": 0 }));
        is_equal(&r, &json!({ "x": 1, "y": null }));
    }

    // ------------------------------------------------------------------
    // IsOptionalUndefined
    //
    // https://github.com/sinclairzx81/typebox/issues/1336#issuecomment-3312808962
    // ------------------------------------------------------------------
    #[test]
    fn should_convert_5() {
        let t = Type::object(vec![("x", Type::optional(Type::number()))]);
        let r = convert(&t, &json!({ "x": 1 }));
        is_equal(&r, &json!({ "x": 1 }));
    }

    #[test]
    fn should_convert_6() {
        let t = Type::object(vec![("x", Type::optional(Type::number()))]);
        let r = convert(&t, &json!({ "x": "1" }));
        is_equal(&r, &json!({ "x": 1 }));
    }

    // skip: Should Convert 7: js-only: it keeps a property whose value is undefined, and no serde_json::Value is undefined (a JSON object has no such property)
}

mod value_convert_record {
    use super::*;

    #[test]
    fn should_convert_1() {
        let t = Type::record(Type::string(), Type::number());
        let r = convert(&t, &json!({ "x": "42", "y": "24", "z": "hello" }));
        is_equal(&r, &json!({ "x": 42, "y": 24, "z": "hello" }));
    }

    // ----------------------------------------------------------------
    // https://github.com/sinclairzx81/typebox/issues/930
    // ----------------------------------------------------------------
    #[test]
    fn should_convert_2() {
        let t = Type::union(vec![
            Type::null(),
            Type::record(Type::number(), Type::any()),
        ]);
        let r = convert(&t, &json!({}));
        is_equal(&r, &json!({}));
    }

    #[test]
    fn should_convert_3() {
        let t = Type::union(vec![
            Type::record(Type::number(), Type::any()),
            Type::null(),
        ]);
        let r = convert(&t, &json!({}));
        is_equal(&r, &json!({}));
    }

    #[test]
    fn should_convert_4() {
        let t = Type::union(vec![
            Type::null(),
            Type::record(Type::number(), Type::any()),
        ]);
        let r = convert(&t, &json!(null));
        is_equal(&r, &json!(null));
    }

    #[test]
    fn should_convert_5() {
        let t = Type::union(vec![
            Type::record(Type::number(), Type::any()),
            Type::null(),
        ]);
        let r = convert(&t, &json!(null));
        is_equal(&r, &json!(null));
    }

    #[test]
    fn should_convert_6() {
        let t = Type::union(vec![
            Type::null(),
            Type::record(Type::number(), Type::any()),
        ]);
        let r = convert(&t, &json!("NULL"));
        is_equal(&r, &json!(null));
    }

    #[test]
    fn should_convert_7() {
        let t = Type::union(vec![
            Type::record(Type::number(), Type::any()),
            Type::null(),
        ]);
        let r = convert(&t, &json!("NULL"));
        is_equal(&r, &json!(null));
    }

    #[test]
    fn should_convert_8() {
        let t = Type::record_with(
            Type::number(),
            Type::number(),
            json!({ "additionalProperties": Type::null() }),
        );
        let r = convert(&t, &json!({ "0": "1", "x": 0 }));
        is_equal(&r, &json!({ "0": 1, "x": null }));
    }
}

mod value_convert_string {
    use super::*;

    #[test]
    fn should_convert_1() {
        let t = Type::string();
        let r = convert(&t, &json!(3.14));
        is_equal(&r, &json!("3.14"));
    }

    #[test]
    fn should_convert_2() {
        let t = Type::string();
        let r = convert(&t, &json!(3));
        is_equal(&r, &json!("3"));
    }

    #[test]
    fn should_convert_3() {
        let t = Type::string();
        let r = convert(&t, &json!(true));
        is_equal(&r, &json!("true"));
    }

    #[test]
    fn should_convert_4() {
        let t = Type::string();
        let r = convert(&t, &json!(false));
        is_equal(&r, &json!("false"));
    }

    // skip: Should Convert 5: js-only: it converts BigInt(12345), which no serde_json::Value is

    // ----------------------------------------------------------
    // Casts
    // ----------------------------------------------------------
    #[test]
    fn should_convert_6() {
        let t = Type::string();
        let r = convert(&t, &json!("hello"));
        is_equal(&r, &json!("hello"));
    }

    #[test]
    fn should_convert_7() {
        let t = Type::string();
        let r = convert(&t, &json!(42));
        is_equal(&r, &json!("42"));
    }

    // skip: Should Convert 8: js-only: it converts the bigint 42n, which no serde_json::Value is

    #[test]
    fn should_convert_9() {
        let t = Type::string();
        let r = convert(&t, &json!(true));
        is_equal(&r, &json!("true"));
    }

    #[test]
    fn should_convert_10() {
        let t = Type::string();
        let r = convert(&t, &json!(false));
        is_equal(&r, &json!("false"));
    }

    #[test]
    fn should_convert_11() {
        let t = Type::string();
        let r = convert(&t, &json!({}));
        is_equal(&r, &json!({}));
    }

    #[test]
    fn should_convert_12() {
        let t = Type::string();
        let r = convert(&t, &json!([]));
        is_equal(&r, &json!([]));
    }

    // ------------------------------------------------------------------
    // Coverage
    // ------------------------------------------------------------------
    #[test]
    fn should_convert_13() {
        let t = Type::string();
        let r = convert(&t, &json!(null));
        is_equal(&r, &json!("null"));
    }

    // skip: Should Convert 14: js-only: it converts undefined, which no serde_json::Value is
}

mod value_convert_templateliteral {
    use super::*;

    // Differs from TypeBox: a template literal is a string with a pattern in JSON Schema; TypeBox converts a finite
    // one as a union of literals.
    #[test]
    fn should_convert_1() {
        // Type.TemplateLiteral("${1 | 2 | 3}")
        let t = Type::template_literal("^(1|2|3)$");
        let r0 = convert(&t, &json!(1));
        let r1 = convert(&t, &json!(2));
        let r2 = convert(&t, &json!(3));
        let r3 = convert(&t, &json!(4));
        is_equal(&r0, &json!("1"));
        is_equal(&r1, &json!("2"));
        is_equal(&r2, &json!("3"));
        is_equal(&r3, &json!("4"));
    }

    // ------------------------------------------------------------------
    // https://github.com/sinclairzx81/typebox/issues/1510
    // ------------------------------------------------------------------
    #[test]
    fn should_convert_2() {
        // Type.TemplateLiteral('${number}${"a"|"b"|"c"}')
        let t = Type::object(vec![(
            "test",
            Type::template_literal(&format!("^{NUMBER_PATTERN}(a|b|c)$")),
        )]);
        let r0 = convert(&t, &json!({ "test": "123b" }));
        is_equal(&r0, &json!({ "test": "123b" }));
    }
}

mod value_convert_tuple {
    use super::*;

    #[test]
    fn should_convert_1() {
        let t = Type::tuple(vec![Type::number(), Type::number()]);
        let r = convert(&t, &json!(["1", "true"]));
        is_equal(&r, &json!([1, 1]));
    }

    #[test]
    fn should_convert_2() {
        let t = Type::tuple(vec![Type::number(), Type::number()]);
        let r = convert(&t, &json!(["1"]));
        is_equal(&r, &json!([1]));
    }

    #[test]
    fn should_convert_3() {
        let t = Type::tuple(vec![Type::number(), Type::number()]);
        let r = convert(&t, &json!(["1", "2", "3"]));
        is_equal(&r, &json!([1, 2, "3"]));
    }

    #[test]
    fn should_convert_4() {
        let t = Type::tuple(vec![Type::number(), Type::number()]);
        let r = convert(&t, &json!("not an array"));
        is_equal(&r, &json!("not an array"));
    }

    #[test]
    fn should_convert_5() {
        let t = Type::tuple(vec![Type::number(), Type::number()]);
        let r = convert(&t, &json!(42));
        is_equal(&r, &json!(42));
    }

    #[test]
    fn should_convert_6() {
        let t = Type::tuple(vec![Type::number(), Type::number()]);
        let r = convert(&t, &json!(null));
        is_equal(&r, &json!(null));
    }

    #[test]
    fn should_convert_7() {
        let t = Type::tuple(vec![Type::number(), Type::number()]);
        let r = convert(&t, &json!({ "0": "1", "1": "2" }));
        is_equal(&r, &json!({ "0": "1", "1": "2" }));
    }
}

mod value_convert_union {
    use super::*;

    #[test]
    fn should_convert_1() {
        let t = Type::object(vec![("x", Type::union(vec![Type::number(), Type::null()]))]);
        let r0 = convert(&t, &json!({ "x": "42" }));
        let r1 = convert(&t, &json!({ "x": "null" }));
        let r2 = convert(&t, &json!({ "x": "hello" }));
        is_equal(&r0, &json!({ "x": 42 }));
        is_equal(&r1, &json!({ "x": null }));
        is_equal(&r2, &json!({ "x": "hello" }));
    }

    #[test]
    fn should_convert_2() {
        let t = Type::object(vec![(
            "x",
            Type::union(vec![Type::boolean(), Type::number()]),
        )]);
        let r = convert(&t, &json!({ "x": "1" }));
        is_equal(&r, &json!({ "x": true }));
    }

    // ----------------------------------------------------------------
    // https://github.com/sinclairzx81/typebox/issues/787
    // ----------------------------------------------------------------
    #[test]
    fn should_convert_3() {
        let t = Type::intersect(vec![
            Type::union(vec![
                Type::object(vec![("a", Type::number())]),
                Type::object(vec![("b", Type::number())]),
            ]),
            Type::object(vec![("c", Type::number())]),
        ]);
        let r0 = convert(&t, &json!({ "a": "1", "c": "2" }));
        let r1 = convert(&t, &json!({ "b": "1", "c": "2" }));
        let r2 = convert(&t, &json!({ "a": "1", "b": "2", "c": "3" }));
        is_equal(&r0, &json!({ "a": 1, "c": 2 }));
        is_equal(&r1, &json!({ "b": 1, "c": 2 }));
        is_equal(&r2, &json!({ "a": 1, "b": "2", "c": 3 })); // note: matching on first
    }

    // ----------------------------------------------------------------
    // https://github.com/sinclairzx81/typebox/issues/1295
    // ----------------------------------------------------------------
    #[test]
    fn should_guard_against_array_conversion_in_object() {
        let t = Type::union(vec![
            Type::object(vec![
                ("type", Type::literal(json!("A"))),
                ("values", Type::union(vec![Type::string(), Type::number()])),
            ]),
            Type::object(vec![
                ("type", Type::literal(json!("B"))),
                ("values", Type::string()),
            ]),
        ]);
        let converted = convert(&t, &json!([{ "type": "A", "values": 1 }]));
        is_equal(&converted, &json!([{ "type": "A", "values": 1 }]));
    }

    #[test]
    fn should_guard_against_array_conversion_in_record() {
        let t = Type::union(vec![
            Type::record(
                Type::string_with(json!({ "pattern": "^values$" })),
                Type::union(vec![Type::string(), Type::number()]),
            ),
            Type::record(
                Type::string_with(json!({ "pattern": "^type$" })),
                Type::union(vec![Type::string(), Type::number()]),
            ),
        ]);
        let converted = convert(&t, &json!([{ "type": "A", "values": 1 }]));
        is_equal(&converted, &json!([{ "type": "A", "values": 1 }]));
    }
}

mod value_convert_unknown {
    use super::*;

    #[test]
    fn should_convert_1() {
        let v = json!(null);
        let t = Type::unknown();
        let r = convert(&t, &v);
        is_equal(&r, &v);
    }

    // skip: Should Convert 2: js-only: it converts undefined, which no serde_json::Value is

    #[test]
    fn should_convert_3() {
        let v = json!("hello");
        let t = Type::unknown();
        let r = convert(&t, &v);
        is_equal(&r, &v);
    }

    #[test]
    fn should_convert_4() {
        let v = json!(42);
        let t = Type::unknown();
        let r = convert(&t, &v);
        is_equal(&r, &v);
    }

    #[test]
    fn should_convert_5() {
        let t = Type::unknown();
        let r = convert(&t, &json!(true));
        is_equal(&r, &json!(true));
    }

    #[test]
    fn should_convert_6() {
        let t = Type::unknown();
        let r = convert(&t, &json!({ "x": 1 }));
        is_equal(&r, &json!({ "x": 1 }));
    }

    #[test]
    fn should_convert_7() {
        let t = Type::unknown();
        let r = convert(&t, &json!([1, 2, 3]));
        is_equal(&r, &json!([1, 2, 3]));
    }
}
