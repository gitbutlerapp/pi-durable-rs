//! equal(): JSON equality, a drop-in for TypeBox's Value.Equal.
//!
//! The expected results are TypeBox's `Value.Equal` results, written out here. The two cases with `undefined`
//! (`[null, undefined]` and `[{ a: undefined }, {}]`, both unequal) have no JSON form: a `serde_json::Value` is never
//! undefined, and a property is either absent or has a value.

use pi_durable_rs_schema::equal;
use serde_json::json;

mod equal {
    use super::*;

    #[test]
    fn compares_json_values_structurally_as_typebox_s_value_equal_does() {
        let cases = [
            (json!(1), json!(1), true),
            (json!("a"), json!("b"), false),
            (json!(null), json!(null), true),
            (
                json!({ "a": 1, "b": [1, { "c": 2 }] }),
                json!({ "b": [1, { "c": 2 }], "a": 1 }),
                true,
            ),
            (json!({ "a": 1 }), json!({ "a": 1, "b": 2 }), false),
            (json!([1, 2]), json!([2, 1]), false),
            (json!([1]), json!({ "0": 1 }), false),
            (json!({}), json!([]), false),
        ];
        for (a, b, expected) in cases {
            assert_eq!(equal(&a, &b), expected, "{a} {b}");
        }
    }
}
