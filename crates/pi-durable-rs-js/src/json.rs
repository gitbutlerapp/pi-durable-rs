//! `JSON.stringify` for JSON values.
//!
//! Three things differ from `serde_json::to_string`, and this module does them as JavaScript does:
//! - Numbers print as `Number.prototype.toString` prints them: `1` for `1.0`, `1e+21`, `0` for `-0`. Integers
//!   beyond 2^53 print as the nearest double, since JavaScript holds every number as one.
//! - Object keys that are array indices (`"0"` to `"4294967294"`, canonical decimal) come first in ascending numeric
//!   order, then the other keys in insertion order, as JavaScript enumerates an object's own keys.
//! - Pretty output follows the `space` argument: an indent of at most 10 characters, `": "` after keys, and `[]` and
//!   `{}` for empty arrays and objects.
//!
//! A value nested deeper than V8's stack holds makes `JSON.stringify` throw `RangeError: Maximum call stack size
//! exceeded`. `stringify` adds stack as it nests (`depth::grow`) and writes any value; `try_stringify` refuses one
//! nested more than `depth::MAX_DEPTH` levels deep with `StackOverflow`, for callers whose JavaScript throw lands
//! somewhere a test can see.
//!
//! Strings escape `"`, `\`, `\b`, `\f`, `\n`, `\r`, `\t` and other characters below U+0020 as `\u00xx` with lower case
//! hex, and nothing else. JavaScript also escapes a lone surrogate as `\udxxx`. A Rust string holds none: the UTF-16
//! helpers turn the half of a pair that a cut keeps into U+FFFD, which this module writes as is. So for a string cut
//! inside a surrogate pair the JSON differs from JavaScript's (`"a\u{FFFD}"` against `"a\ud83d"`, see `utf16.rs`).

use serde::Serialize;
use serde_json::{Map, Value};

use crate::depth::{StackOverflow, check_depth, grow};
use crate::number::number_to_string;

/// `JSON.stringify(value)`.
pub fn stringify(value: &Value) -> String {
    stringify_with_gap(value, "")
}

/// `JSON.stringify(value)`, or `StackOverflow` for a value nested more than `depth::MAX_DEPTH` levels deep, where
/// JavaScript throws a RangeError.
pub fn try_stringify(value: &Value) -> Result<String, StackOverflow> {
    check_depth(value)?;
    Ok(stringify(value))
}

/// `JSON.stringify(value, null, spaces)`: an indent of `spaces` spaces, at most 10.
pub fn stringify_pretty(value: &Value, spaces: usize) -> String {
    stringify_with_gap(value, &" ".repeat(spaces.min(10)))
}

/// `JSON.stringify(value, null, gap)` with a string `gap`: its first 10 UTF-16 code units are the indent. An empty gap
/// gives the compact text of `stringify`.
pub fn stringify_with_gap(value: &Value, gap: &str) -> String {
    let gap = crate::utf16::utf16_slice(gap, 0, Some(10));
    let mut writer = Writer {
        out: String::new(),
        gap: &gap,
        indent: String::new(),
    };
    writer.value(value);
    writer.out
}

/// `JSON.stringify` of a value that serializes to JSON, such as a record struct: `serde_json::to_value`, then
/// `stringify`.
pub fn to_string<T: Serialize + ?Sized>(value: &T) -> serde_json::Result<String> {
    Ok(stringify(&serde_json::to_value(value)?))
}

/// `JSON.stringify(value, null, spaces)` of a value that serializes to JSON.
pub fn to_string_pretty<T: Serialize + ?Sized>(
    value: &T,
    spaces: usize,
) -> serde_json::Result<String> {
    Ok(stringify_pretty(&serde_json::to_value(value)?, spaces))
}

struct Writer<'a> {
    out: String,
    gap: &'a str,
    indent: String,
}

impl Writer<'_> {
    fn value(&mut self, value: &Value) {
        match value {
            Value::Null => self.out.push_str("null"),
            Value::Bool(b) => self.out.push_str(if *b { "true" } else { "false" }),
            Value::Number(n) => self.number(n),
            Value::String(s) => quote(&mut self.out, s),
            Value::Array(items) => grow(|| self.array(items)),
            Value::Object(map) => grow(|| self.object(map)),
        }
    }

    fn number(&mut self, n: &serde_json::Number) {
        // Without arbitrary_precision every Number converts to f64; integers above 2^53 round as JavaScript's do.
        let f = n.as_f64().unwrap_or(f64::NAN);
        if f.is_finite() {
            self.out.push_str(&number_to_string(f));
        } else {
            self.out.push_str("null");
        }
    }

    fn array(&mut self, items: &[Value]) {
        if items.is_empty() {
            self.out.push_str("[]");
            return;
        }
        self.out.push('[');
        let outer = self.open();
        for (i, item) in items.iter().enumerate() {
            if i > 0 {
                self.out.push(',');
            }
            self.newline();
            self.value(item);
        }
        self.close(outer);
        self.out.push(']');
    }

    fn object(&mut self, map: &Map<String, Value>) {
        if map.is_empty() {
            self.out.push_str("{}");
            return;
        }
        self.out.push('{');
        let outer = self.open();
        for (i, (key, value)) in object_entries(map).into_iter().enumerate() {
            if i > 0 {
                self.out.push(',');
            }
            self.newline();
            quote(&mut self.out, key);
            self.out.push(':');
            if !self.gap.is_empty() {
                self.out.push(' ');
            }
            self.value(value);
        }
        self.close(outer);
        self.out.push('}');
    }

    /// Steps one level in and returns the indent to restore.
    fn open(&mut self) -> usize {
        let outer = self.indent.len();
        self.indent.push_str(self.gap);
        outer
    }

    fn close(&mut self, outer: usize) {
        self.indent.truncate(outer);
        self.newline();
    }

    fn newline(&mut self) {
        if !self.gap.is_empty() {
            self.out.push('\n');
            self.out.push_str(&self.indent);
        }
    }
}

/// `Object.entries(map)`: the entries in JavaScript's `OrdinaryOwnPropertyKeys` order, array indices ascending, then
/// the rest in insertion order.
pub fn object_entries(map: &Map<String, Value>) -> Vec<(&String, &Value)> {
    let mut entries: Vec<(&String, &Value)> = map.iter().collect();
    if entries.iter().any(|(key, _)| array_index(key).is_some()) {
        // A stable sort keeps the other keys in insertion order behind the indices.
        entries.sort_by_key(|(key, _)| array_index(key).map_or(u64::MAX, u64::from));
    }
    entries
}

/// The index a property key names if it is an array index (ECMAScript's `CanonicalNumericIndexString`): the key is
/// `String(ToUint32(key))` and below 2^32 - 1. So `"0"` and `"4294967294"` are indices, and `"+1"`, `"01"`, `"-0"`,
/// `" 1"` and `"4294967295"` are not. JavaScript enumerates these keys first, ascending, then the others in insertion
/// order (`OrdinaryOwnPropertyKeys`), and `JSON.parse` and `JSON.stringify` follow that order.
pub fn array_index(key: &str) -> Option<u32> {
    let bytes = key.as_bytes();
    if bytes.is_empty() || bytes.len() > 10 || !bytes.iter().all(u8::is_ascii_digit) {
        return None;
    }
    if bytes.len() > 1 && bytes[0] == b'0' {
        return None;
    }
    let index: u64 = key.parse().ok()?;
    u32::try_from(index).ok().filter(|index| *index != u32::MAX)
}

/// `QuoteJSONString`: the string in double quotes with JSON escapes.
fn quote(out: &mut String, s: &str) {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    out.push('"');
    let mut start = 0;
    for (i, byte) in s.bytes().enumerate() {
        let escape = match byte {
            b'"' => "\\\"",
            b'\\' => "\\\\",
            0x08 => "\\b",
            0x0c => "\\f",
            b'\n' => "\\n",
            b'\r' => "\\r",
            b'\t' => "\\t",
            0x00..=0x1f => "",
            _ => continue,
        };
        out.push_str(&s[start..i]);
        if escape.is_empty() {
            out.push_str("\\u00");
            out.push(char::from(HEX[usize::from(byte >> 4)]));
            out.push(char::from(HEX[usize::from(byte & 0xf)]));
        } else {
            out.push_str(escape);
        }
        start = i + 1;
    }
    out.push_str(&s[start..]);
    out.push('"');
}

/// `String(value)` for a JSON value: arrays join their items with `,` (null items as empty), objects are
/// `[object Object]`.
pub fn js_string(value: &Value) -> String {
    match value {
        Value::Null => "null".to_owned(),
        Value::Bool(flag) => flag.to_string(),
        Value::Number(number) => crate::number_to_string(number.as_f64().unwrap_or(f64::NAN)),
        Value::String(text) => text.clone(),
        Value::Array(items) => items
            .iter()
            .map(|item| {
                if item.is_null() {
                    String::new()
                } else {
                    js_string(item)
                }
            })
            .collect::<Vec<_>>()
            .join(","),
        Value::Object(_) => "[object Object]".to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use pretty_assertions::assert_eq;
    use proptest::prelude::*;
    use serde_json::json;

    fn parse(text: &str) -> Value {
        serde_json::from_str(text).unwrap()
    }

    // Every expected text below is what Node 24 prints for the same value.

    #[test]
    fn numbers_print_as_javascript_prints_them() {
        let value = parse(
            "[0, -0, 1.0, -1, 1.5, 0.1, 1e21, 1e20, 1e-6, 1e-7, 2.5E+3, 5e-324, 1.7976931348623157e308]",
        );
        assert_eq!(
            stringify(&value),
            "[0,0,1,-1,1.5,0.1,1e+21,100000000000000000000,0.000001,1e-7,2500,5e-324,1.7976931348623157e+308]"
        );
    }

    #[test]
    fn integers_beyond_two_to_the_53_round_to_a_double() {
        // JSON.stringify(JSON.parse("[12345678901234567890, 9007199254740993, -9223372036854775808]"))
        let value = parse("[12345678901234567890, 9007199254740993, -9223372036854775808]");
        assert_eq!(
            stringify(&value),
            "[12345678901234567000,9007199254740992,-9223372036854776000]"
        );
    }

    #[test]
    fn strings_escape_as_javascript_escapes_them() {
        let value = json!("a\"b\\c\u{8}\u{c}\n\r\t\u{0}\u{1}\u{1f}\u{7f}\u{2028}\u{2029}é😀/<>");
        assert_eq!(
            stringify(&value),
            "\"a\\\"b\\\\c\\b\\f\\n\\r\\t\\u0000\\u0001\\u001f\u{7f}\u{2028}\u{2029}é😀/<>\""
        );
    }

    #[test]
    fn compact_object_keeps_insertion_order() {
        let value =
            parse(r#"{"b":1,"a":[1,2.5,{}],"c":{},"d":[],"e":null,"f":true,"g":"x","h":{"z":-0}}"#);
        assert_eq!(
            stringify(&value),
            r#"{"b":1,"a":[1,2.5,{}],"c":{},"d":[],"e":null,"f":true,"g":"x","h":{"z":0}}"#
        );
    }

    #[test]
    fn array_index_keys_come_first_in_numeric_order() {
        // JSON.stringify({"b":1,"2":2,"a":3,"1":4,"01":5,"4294967294":6,"4294967295":7,"-1":8})
        let value =
            parse(r#"{"b":1,"2":2,"a":3,"1":4,"01":5,"4294967294":6,"4294967295":7,"-1":8}"#);
        assert_eq!(
            stringify(&value),
            r#"{"1":4,"2":2,"4294967294":6,"b":1,"a":3,"01":5,"4294967295":7,"-1":8}"#
        );
    }

    #[test]
    fn array_index_takes_only_canonical_decimal_keys_below_two_to_the_32_minus_one() {
        // Object.keys({"b":0,"+1":0,"01":0,"-0":0," 1":0,"4294967295":0,"4294967294":0,"0":0,"1":0})
        // is ["0","1","4294967294","b","+1","01","-0"," 1","4294967295"].
        for (key, index) in [
            ("0", Some(0)),
            ("1", Some(1)),
            ("4294967294", Some(4_294_967_294)),
        ] {
            assert_eq!(array_index(key), index, "{key}");
        }
        for key in [
            "",
            "+1",
            "01",
            "007",
            "-0",
            "-1",
            " 1",
            "1 ",
            "1.0",
            "1e3",
            "4294967295",
            "99999999999",
        ] {
            assert_eq!(array_index(key), None, "{key}");
        }
    }

    #[test]
    fn pretty_with_two_spaces() {
        let value =
            parse(r#"{"b":1,"a":[1,2.5,{}],"c":{},"d":[],"e":null,"f":true,"g":"x","h":{"z":-0}}"#);
        assert_eq!(
            stringify_pretty(&value, 2),
            "{\n  \"b\": 1,\n  \"a\": [\n    1,\n    2.5,\n    {}\n  ],\n  \"c\": {},\n  \"d\": [],\n  \"e\": null,\n  \"f\": true,\n  \"g\": \"x\",\n  \"h\": {\n    \"z\": 0\n  }\n}"
        );
    }

    #[test]
    fn pretty_with_a_tab_gap() {
        let value = parse(r#"[[],[[1]],{"a":{"b":[]}}]"#);
        assert_eq!(
            stringify_with_gap(&value, "\t"),
            "[\n\t[],\n\t[\n\t\t[\n\t\t\t1\n\t\t]\n\t],\n\t{\n\t\t\"a\": {\n\t\t\t\"b\": []\n\t\t}\n\t}\n]"
        );
    }

    #[test]
    fn indent_is_at_most_ten() {
        // JSON.stringify({a:[1]}, null, 20) and JSON.stringify({a:[1]}, null, "abcdefghijkl")
        let value = json!({"a": [1]});
        assert_eq!(
            stringify_pretty(&value, 20),
            "{\n          \"a\": [\n                    1\n          ]\n}"
        );
        assert_eq!(
            stringify_with_gap(&value, "abcdefghijkl"),
            "{\nabcdefghij\"a\": [\nabcdefghijabcdefghij1\nabcdefghij]\n}"
        );
    }

    #[test]
    fn zero_indent_is_compact() {
        let value = json!({"a": [1, {"b": null}]});
        assert_eq!(stringify_pretty(&value, 0), r#"{"a":[1,{"b":null}]}"#);
        assert_eq!(stringify_with_gap(&value, ""), r#"{"a":[1,{"b":null}]}"#);
    }

    #[test]
    fn scalars_at_the_top_level() {
        assert_eq!(stringify(&json!(null)), "null");
        assert_eq!(stringify(&json!(true)), "true");
        assert_eq!(stringify(&json!(3.0)), "3");
        assert_eq!(stringify(&json!("")), "\"\"");
        assert_eq!(stringify_pretty(&json!([]), 2), "[]");
        assert_eq!(stringify_pretty(&json!({}), 2), "{}");
    }

    #[test]
    fn serializable_values() {
        #[derive(Serialize)]
        #[serde(rename_all = "camelCase")]
        struct Record {
            seq: u64,
            created_at: f64,
            label: Option<String>,
        }
        let record = Record {
            seq: 7,
            created_at: 1.0,
            label: None,
        };
        assert_eq!(
            to_string(&record).unwrap(),
            r#"{"seq":7,"createdAt":1,"label":null}"#
        );
        assert_eq!(
            to_string_pretty(&record, 2).unwrap(),
            "{\n  \"seq\": 7,\n  \"createdAt\": 1,\n  \"label\": null\n}"
        );
    }

    fn arb_value() -> impl Strategy<Value = Value> {
        let leaf = prop_oneof![
            Just(Value::Null),
            any::<bool>().prop_map(Value::Bool),
            any::<i64>().prop_map(Value::from),
            any::<f64>()
                .prop_filter("finite", |f| f.is_finite())
                .prop_map(Value::from),
            any::<String>().prop_map(Value::String),
        ];
        leaf.prop_recursive(4, 32, 6, |inner| {
            prop_oneof![
                prop::collection::vec(inner.clone(), 0..6).prop_map(Value::Array),
                prop::collection::vec(("[a-c0-9]{0,3}", inner), 0..6)
                    .prop_map(|entries| Value::Object(entries.into_iter().collect())),
            ]
        })
    }

    /// The value as JavaScript holds it after `JSON.parse`: every number a double.
    fn as_doubles(value: &Value) -> Value {
        match value {
            Value::Number(n) => {
                let f = n.as_f64().unwrap();
                if f == 0.0 { json!(0) } else { json!(f) }
            }
            Value::Array(items) => Value::Array(items.iter().map(as_doubles).collect()),
            Value::Object(map) => Value::Object(
                map.iter()
                    .map(|(k, v)| (k.clone(), as_doubles(v)))
                    .collect(),
            ),
            other => other.clone(),
        }
    }

    proptest! {
        #[test]
        fn text_parses_back_to_the_same_value(value in arb_value()) {
            let compact = stringify(&value);
            let pretty = stringify_pretty(&value, 2);
            prop_assert_eq!(as_doubles(&parse(&compact)), as_doubles(&value));
            prop_assert_eq!(as_doubles(&parse(&pretty)), as_doubles(&value));
            // serde_json's text reads back to the same value; only number spelling and key order differ.
            let reparsed = parse(&serde_json::to_string(&value).unwrap());
            prop_assert_eq!(as_doubles(&reparsed), as_doubles(&parse(&compact)));
        }
    }
}
