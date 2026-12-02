//! Port of packages/ai/src/utils/json-parse.ts at upstream 0b251093e.
//!
//! Deviations:
//! - Parsed values are `serde_json::Value`s; upstream's type parameter is an unchecked cast.
//! - `JSON.parse` is [`pi_js::json_parse`], which gives V8's `SyntaxError` message that `argumentsError` stores.
//! - The `partial-json` package (0.1.7, `parse` with `Allow.ALL`) is ported below as `partial_parse`. `Infinity`,
//!   `-Infinity` and `NaN`, which it accepts and JSON can't hold, become `null`, as `JSON.stringify` writes them.

use serde_json::{Map, Value};

use crate::types::JsonObject;

pub use pi_js::{JsonSyntaxError, json_parse};

const VALID_JSON_ESCAPES: [char; 8] = ['"', '\\', '/', 'b', 'f', 'n', 'r', 't'];

fn is_control_character(char: char) -> bool {
    u32::from(char) <= 0x1f
}

fn escape_control_character(char: char) -> String {
    match char {
        '\u{8}' => "\\b".to_owned(),
        '\u{c}' => "\\f".to_owned(),
        '\n' => "\\n".to_owned(),
        '\r' => "\\r".to_owned(),
        '\t' => "\\t".to_owned(),
        _ => format!("\\u{:04x}", u32::from(char)),
    }
}

/// Repairs malformed JSON string literals by:
/// - escaping raw control characters inside strings
/// - doubling backslashes before invalid escape characters
pub fn repair_json(json: &str) -> String {
    let chars: Vec<char> = json.chars().collect();
    let mut repaired = String::with_capacity(json.len());
    let mut in_string = false;

    let mut index = 0;
    while index < chars.len() {
        let char = chars[index];

        if !in_string {
            repaired.push(char);
            if char == '"' {
                in_string = true;
            }
            index += 1;
            continue;
        }

        if char == '"' {
            repaired.push(char);
            in_string = false;
            index += 1;
            continue;
        }

        if char == '\\' {
            let Some(&next_char) = chars.get(index + 1) else {
                repaired.push_str("\\\\");
                index += 1;
                continue;
            };

            if next_char == 'u' {
                let unicode_digits =
                    &chars[(index + 2).min(chars.len())..(index + 6).min(chars.len())];
                if unicode_digits.len() == 4 && unicode_digits.iter().all(char::is_ascii_hexdigit) {
                    repaired.push_str("\\u");
                    repaired.extend(unicode_digits);
                    index += 6;
                    continue;
                }
            }

            if VALID_JSON_ESCAPES.contains(&next_char) {
                repaired.push('\\');
                repaired.push(next_char);
                index += 2;
                continue;
            }

            repaired.push_str("\\\\");
            index += 1;
            continue;
        }

        if is_control_character(char) {
            repaired.push_str(&escape_control_character(char));
        } else {
            repaired.push(char);
        }
        index += 1;
    }

    repaired
}

pub fn parse_json_with_repair(json: &str) -> Result<Value, JsonSyntaxError> {
    match json_parse(json) {
        Ok(value) => Ok(value),
        Err(error) => {
            let repaired_json = repair_json(json);
            if repaired_json != json {
                return json_parse(&repaired_json);
            }
            Err(error)
        }
    }
}

/// `Pick<ToolCall, "arguments" | "argumentsError">`.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct ParsedToolCallArguments {
    pub arguments: JsonObject,
    pub arguments_error: Option<String>,
}

/// Parses the model's complete arguments text of a finished tool call.
///
/// Unlike [`parse_streaming_json`], this never keeps a partially parsed prefix: once the call is
/// finished, text that is not a valid JSON object means the model sent malformed arguments. In that
/// case `arguments` is `{}` and `argumentsError` describes the problem, including the text the
/// model sent, so tool validation can report it back to the model.
pub fn parse_tool_call_arguments(json: Option<&str>) -> ParsedToolCallArguments {
    let Some(json) = json.filter(|json| !pi_js::trim(json).is_empty()) else {
        return ParsedToolCallArguments::default();
    };
    let parsed = parse_json_with_repair(json)
        .map_err(|error| error.to_string())
        .and_then(|parsed| match parsed {
            Value::Object(arguments) => Ok(arguments),
            _ => Err("Tool arguments must be a JSON object".to_owned()),
        });
    match parsed {
        Ok(arguments) => ParsedToolCallArguments {
            arguments,
            arguments_error: None,
        },
        Err(message) => ParsedToolCallArguments {
            arguments: Map::new(),
            arguments_error: Some(format!("{message}\n\nReceived arguments:\n{json}")),
        },
    }
}

/// Attempts to parse potentially incomplete JSON during streaming.
/// Always returns a valid value, even if the JSON is incomplete: an empty object if parsing fails.
pub fn parse_streaming_json(partial_json: Option<&str>) -> Value {
    let Some(partial_json) = partial_json.filter(|json| !pi_js::trim(json).is_empty()) else {
        return Value::Object(Map::new());
    };

    // `result ?? {}`: a `null` result is an empty object too.
    let or_empty = |value: Value| {
        if value.is_null() {
            Value::Object(Map::new())
        } else {
            value
        }
    };
    if let Ok(value) = parse_json_with_repair(partial_json) {
        return value;
    }
    if let Ok(value) = partial_parse(partial_json) {
        return or_empty(value);
    }
    if let Ok(value) = partial_parse(&repair_json(partial_json)) {
        return or_empty(value);
    }
    Value::Object(Map::new())
}

/// Why `partial_parse` failed: `PartialJSON` or `MalformedJSON` (or a `JSON.parse` error) in `partial-json`.
#[derive(Debug)]
struct PartialParseError;

/// `parse` of the `partial-json` package with `Allow.ALL`: parses JSON that may be cut off anywhere.
fn partial_parse(json_string: &str) -> Result<Value, PartialParseError> {
    let json_string = pi_js::trim(json_string);
    if json_string.is_empty() {
        return Err(PartialParseError);
    }
    let chars: Vec<char> = json_string.chars().collect();
    PartialParser {
        chars: &chars,
        index: 0,
    }
    .parse_any()
}

struct PartialParser<'a> {
    chars: &'a [char],
    index: usize,
}

impl PartialParser<'_> {
    fn len(&self) -> usize {
        self.chars.len()
    }

    fn at(&self, index: usize) -> Option<char> {
        self.chars.get(index).copied()
    }

    /// `jsonString.substring(start, end)`: arguments clamped to the length and swapped when `start > end`.
    fn substring(&self, start: isize, end: isize) -> String {
        let clamp = |value: isize| value.clamp(0, self.len() as isize) as usize;
        let (mut start, mut end) = (clamp(start), clamp(end));
        if start > end {
            std::mem::swap(&mut start, &mut end);
        }
        self.chars[start..end].iter().collect()
    }

    /// `jsonString.lastIndexOf(char)`, -1 when absent.
    fn last_index_of(&self, char: char) -> isize {
        self.chars
            .iter()
            .rposition(|&c| c == char)
            .map_or(-1, |index| index as isize)
    }

    fn json_parse(text: &str) -> Result<Value, PartialParseError> {
        pi_js::json_parse(text).map_err(|_| PartialParseError)
    }

    /// Whether the rest of the input, shorter than `word`, starts `word`, or the input continues with `word`.
    fn matches_word(&self, word: &str) -> bool {
        let rest = self.substring(self.index as isize, self.len() as isize);
        let word_len = word.chars().count();
        self.substring(self.index as isize, (self.index + word_len) as isize) == word
            || (self.len() - self.index < word_len && word.starts_with(&rest))
    }

    fn parse_any(&mut self) -> Result<Value, PartialParseError> {
        self.skip_blank();
        if self.index >= self.len() {
            return Err(PartialParseError);
        }
        match self.chars[self.index] {
            '"' => return self.parse_str(),
            '{' => return self.parse_obj(),
            '[' => return self.parse_arr(),
            _ => {}
        }
        if self.matches_word("null") {
            self.index += 4;
            return Ok(Value::Null);
        }
        if self.matches_word("true") {
            self.index += 4;
            return Ok(Value::Bool(true));
        }
        if self.matches_word("false") {
            self.index += 5;
            return Ok(Value::Bool(false));
        }
        if self.matches_word("Infinity") {
            self.index += 8;
            return Ok(Value::Null);
        }
        if self.substring(self.index as isize, self.index as isize + 9) == "-Infinity"
            || (1 < self.len() - self.index && self.matches_word("-Infinity"))
        {
            self.index += 9;
            return Ok(Value::Null);
        }
        if self.matches_word("NaN") {
            self.index += 3;
            return Ok(Value::Null);
        }
        self.parse_num()
    }

    fn parse_str(&mut self) -> Result<Value, PartialParseError> {
        let start = self.index;
        let mut escape = false;
        self.index += 1; // skip initial quote
        while self.index < self.len()
            && (self.chars[self.index] != '"' || (escape && self.chars[self.index - 1] == '\\'))
        {
            escape = if self.chars[self.index] == '\\' {
                !escape
            } else {
                false
            };
            self.index += 1;
        }
        let escape_offset = isize::from(escape);
        if self.at(self.index) == Some('"') {
            self.index += 1;
            return Self::json_parse(
                &self.substring(start as isize, self.index as isize - escape_offset),
            );
        }
        // Allow.STR
        let text = self.substring(start as isize, self.index as isize - escape_offset) + "\"";
        Self::json_parse(&text).or_else(|_| {
            // SyntaxError: Invalid escape sequence
            Self::json_parse(&(self.substring(start as isize, self.last_index_of('\\')) + "\""))
        })
    }

    fn parse_obj(&mut self) -> Result<Value, PartialParseError> {
        self.index += 1; // skip initial brace
        self.skip_blank();
        let mut obj = Map::new();
        while self.at(self.index) != Some('}') {
            self.skip_blank();
            if self.index >= self.len() {
                return Ok(Value::Object(obj)); // Allow.OBJ
            }
            let Ok(key) = self.parse_str() else {
                return Ok(Value::Object(obj));
            };
            self.skip_blank();
            self.index += 1; // skip colon
            match self.parse_any() {
                Ok(value) => {
                    obj.insert(property_key(&key), value);
                }
                Err(_) => return Ok(Value::Object(obj)), // Allow.OBJ
            }
            self.skip_blank();
            if self.at(self.index) == Some(',') {
                self.index += 1; // skip comma
            }
        }
        self.index += 1; // skip final brace
        Ok(Value::Object(obj))
    }

    fn parse_arr(&mut self) -> Result<Value, PartialParseError> {
        self.index += 1; // skip initial bracket
        let mut arr = Vec::new();
        while self.at(self.index) != Some(']') {
            match self.parse_any() {
                Ok(value) => arr.push(value),
                Err(_) => return Ok(Value::Array(arr)), // Allow.ARR
            }
            self.skip_blank();
            if self.at(self.index) == Some(',') {
                self.index += 1; // skip comma
            }
        }
        self.index += 1; // skip final bracket
        Ok(Value::Array(arr))
    }

    fn parse_num(&mut self) -> Result<Value, PartialParseError> {
        if self.index == 0 {
            let whole: String = self.chars.iter().collect();
            if whole == "-" {
                return Err(PartialParseError);
            }
            return Self::json_parse(&whole).or_else(|_| {
                // Allow.NUM
                Self::json_parse(&self.substring(0, self.last_index_of('e')))
            });
        }
        let start = self.index;
        if self.at(self.index) == Some('-') {
            self.index += 1;
        }
        while let Some(char) = self.at(self.index) {
            if ",]}".contains(char) {
                break;
            }
            self.index += 1;
        }
        let text = self.substring(start as isize, self.index as isize);
        Self::json_parse(&text).or_else(|_| {
            if text == "-" {
                return Err(PartialParseError);
            }
            Self::json_parse(&self.substring(start as isize, self.last_index_of('e')))
        })
    }

    fn skip_blank(&mut self) {
        while self.index < self.len() && " \n\r\t".contains(self.chars[self.index]) {
            self.index += 1;
        }
    }
}

/// `obj[key]`: JavaScript turns a key that is not a string into one.
fn property_key(key: &Value) -> String {
    match key {
        Value::String(key) => key.clone(),
        Value::Number(number) => number
            .as_f64()
            .map_or_else(|| number.to_string(), pi_js::number_to_string),
        other => other.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn partial_parse_matches_the_partial_json_package() {
        // Expected values from partial-json 0.1.7's parse in Node, through JSON.stringify.
        let cases = [
            (r#"{"a":[1,2,{"b":"c"#, json!({ "a": [1, 2, { "b": "c" }] })),
            (r#"{"a":tr"#, json!({ "a": true })),
            (r#"{"a":12"#, json!({ "a": 12 })),
            (r#"{"a":-"#, json!({})),
            (r#"{"a""#, json!({})),
            ("[1, 2", json!([1, 2])),
            ("{\"a\":\"line\nbreak", json!({})),
            (r#"{"a":1.5e"#, json!({ "a": 1.5 })),
            (r#"{"a":"x\"#, json!({ "a": "x" })),
            (r#"{"k":"v","n":-Inf"#, json!({ "k": "v", "n": null })),
        ];
        for (input, expected) in cases {
            assert_eq!(partial_parse(input).ok(), Some(expected), "{input}");
        }
        assert_eq!(parse_streaming_json(None), json!({}));
        assert_eq!(parse_streaming_json(Some("null")), Value::Null);
    }

    #[test]
    fn arguments_errors_carry_v8s_message_for_the_text_parsed_last() {
        // `parseToolCallArguments` at the pin in Node 24.
        let cases = [
            (
                r#"{"kind":"seek","clipId":"clip-fl"#,
                "Unterminated string in JSON at position 32 (line 1 column 33)",
            ),
            // The raw newline makes the text invalid; the error is the one of the repaired text, which is longer.
            (
                "{\"a\":\"line\nbreak\" x}",
                "Expected ',' or '}' after property value in JSON at position 19 (line 1 column 20)",
            ),
            (
                r#"{"a":"\q" x}"#,
                "Expected ',' or '}' after property value in JSON at position 11 (line 1 column 12)",
            ),
            (
                "[1,2",
                "Expected ',' or ']' after array element in JSON at position 4 (line 1 column 5)",
            ),
            ("undefined", r#""undefined" is not valid JSON"#),
        ];
        for (input, message) in cases {
            assert_eq!(
                parse_tool_call_arguments(Some(input)),
                ParsedToolCallArguments {
                    arguments: Map::new(),
                    arguments_error: Some(format!("{message}\n\nReceived arguments:\n{input}")),
                },
                "{input:?}"
            );
        }
    }

    #[test]
    fn blank_and_trimmed_text_follows_javascript_trim() {
        // `parseToolCallArguments` and `parseStreamingJson` at the pin in Node 24. `String.prototype.trim` strips
        // U+FEFF and keeps U+0085, unlike `str::trim`.
        for blank in ["\u{feff}", " \u{feff} "] {
            assert_eq!(
                parse_tool_call_arguments(Some(blank)),
                ParsedToolCallArguments::default(),
                "{blank:?}"
            );
            assert_eq!(parse_streaming_json(Some(blank)), json!({}), "{blank:?}");
        }
        let cases = [
            (
                "\u{85}",
                "Unexpected token '\u{85}', \"\u{85}\" is not valid JSON",
                json!({}),
            ),
            (
                "\u{feff}{\"a\":1",
                "Unexpected token '\u{feff}', \"\u{feff}{\"a\":1\" is not valid JSON",
                json!({ "a": 1 }),
            ),
            (
                "\u{feff}[1, 2\u{feff}",
                "Unexpected token '\u{feff}', \"\u{feff}[1, 2\u{feff}\" is not valid JSON",
                json!([1, 2]),
            ),
            (
                "\u{85}{\"a\":1",
                "Unexpected token '\u{85}', \"\u{85}{\"a\":1\" is not valid JSON",
                json!({}),
            ),
        ];
        for (input, message, streamed) in cases {
            assert_eq!(
                parse_tool_call_arguments(Some(input)),
                ParsedToolCallArguments {
                    arguments: Map::new(),
                    arguments_error: Some(format!("{message}\n\nReceived arguments:\n{input}")),
                },
                "{input:?}"
            );
            assert_eq!(parse_streaming_json(Some(input)), streamed, "{input:?}");
        }
    }
}
