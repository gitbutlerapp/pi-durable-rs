//! Port of packages/ai/src/utils/json-parse.ts at upstream 0b251093e.
//!
//! Deviations:
//! - Parsed values are `serde_json::Value`s; upstream's type parameter is an unchecked cast.
//! - `JSON.parse` is `json_parse` below: `serde_json::from_str` builds the value, and on an error a scanner that
//!   follows V8's `JsonParser` (Node 24) writes V8's `SyntaxError` message, which `argumentsError` stores. Two
//!   differences remain. V8 accepts unpaired surrogate escapes (`"\ud800"`) and any nesting depth, serde_json
//!   rejects them (and more than 128 levels) and its own message is used. An unexpected character that is half of a
//!   surrogate pair, or a context excerpt that cuts one, shows U+FFFD where V8 shows the lone half.
//! - The `partial-json` package (0.1.7, `parse` with `Allow.ALL`) is ported below as `partial_parse`. `Infinity`,
//!   `-Infinity` and `NaN`, which it accepts and JSON can't hold, become `null`, as `JSON.stringify` writes them.

use serde_json::{Map, Value};
use thiserror::Error;

use crate::types::JsonObject;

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
    let Some(json) = json.filter(|json| !json.trim().is_empty()) else {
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
    let Some(partial_json) = partial_json.filter(|json| !json.trim().is_empty()) else {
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
    if json_string.trim().is_empty() {
        return Err(PartialParseError);
    }
    let chars: Vec<char> = json_string.trim().chars().collect();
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
        serde_json::from_str(text).map_err(|_| PartialParseError)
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

/// The `SyntaxError` `JSON.parse` throws, with V8's message.
#[derive(Clone, Debug, PartialEq, Eq, Error)]
#[error("{message}")]
pub struct JsonSyntaxError {
    pub message: String,
}

/// `JSON.parse(text)`.
pub fn json_parse(text: &str) -> Result<Value, JsonSyntaxError> {
    serde_json::from_str(text).map_err(|error| JsonSyntaxError {
        message: v8_json_parse_error(text).unwrap_or_else(|| error.to_string()),
    })
}

/// The message of the `SyntaxError` V8's `JSON.parse` throws for `text`, or `None` when V8 accepts it. Follows
/// `JsonParser` in V8's src/json/json-parser.cc as Node 24 ships it; positions are UTF-16 offsets.
fn v8_json_parse_error(text: &str) -> Option<String> {
    let units: Vec<u16> = text.encode_utf16().collect();
    let mut parser = V8JsonParser {
        units: &units,
        cursor: 0,
    };
    let failure = parser.parse_json().err()?;
    Some(failure.message(text, &units))
}

/// What V8 reports: a message template, or the token at the cursor, whose message V8 looks up
/// (`LookUpErrorMessageForJsonToken`).
#[derive(Clone, Copy, Debug)]
enum V8JsonFailureKind {
    Template(&'static str),
    UnexpectedEndOfInput,
    UnexpectedNumber,
    UnexpectedString,
    UnexpectedToken,
}

#[derive(Clone, Copy, Debug)]
struct V8JsonFailure {
    kind: V8JsonFailureKind,
    /// The cursor's UTF-16 offset.
    position: usize,
}

/// `kMaxContextCharacters`: the characters around the error that an unexpected token's message quotes.
const V8_MAX_CONTEXT_CHARACTERS: usize = 10;
/// `kMinOriginalSourceLengthForContext`: shorter sources are quoted whole.
const V8_MIN_ORIGINAL_SOURCE_LENGTH_FOR_CONTEXT: usize = V8_MAX_CONTEXT_CHARACTERS * 2 + 1;

impl V8JsonFailure {
    fn message(self, text: &str, units: &[u16]) -> String {
        let position = self.position;
        let at = || {
            let (line, column) = v8_file_location(units, position);
            format!("at position {position} (line {line} column {column})")
        };
        match self.kind {
            V8JsonFailureKind::Template(template) => format!("{template} {}", at()),
            V8JsonFailureKind::UnexpectedEndOfInput => "Unexpected end of JSON input".to_owned(),
            V8JsonFailureKind::UnexpectedNumber => format!("Unexpected number in JSON {}", at()),
            V8JsonFailureKind::UnexpectedString => format!("Unexpected string in JSON {}", at()),
            V8JsonFailureKind::UnexpectedToken => {
                if matches!(text, "[object Object]" | "undefined" | "Infinity" | "NaN") {
                    return format!("\"{text}\" is not valid JSON");
                }
                let token = String::from_utf16_lossy(&units[position..=position]);
                let length = units.len();
                if length < V8_MIN_ORIGINAL_SOURCE_LENGTH_FOR_CONTEXT {
                    return format!("Unexpected token '{token}', \"{text}\" is not valid JSON");
                }
                let context =
                    |start: usize, end: usize| pi_js::utf16_substring(text, start, Some(end));
                if position < V8_MAX_CONTEXT_CHARACTERS {
                    let context = context(0, position + V8_MAX_CONTEXT_CHARACTERS);
                    format!("Unexpected token '{token}', \"{context}\"... is not valid JSON")
                } else if position < length - V8_MAX_CONTEXT_CHARACTERS {
                    let context = context(
                        position - V8_MAX_CONTEXT_CHARACTERS,
                        position + V8_MAX_CONTEXT_CHARACTERS,
                    );
                    format!("Unexpected token '{token}', ...\"{context}\"... is not valid JSON")
                } else {
                    let context = context(position - V8_MAX_CONTEXT_CHARACTERS, length);
                    format!("Unexpected token '{token}', ...\"{context}\" is not valid JSON")
                }
            }
        }
    }
}

/// `CalculateFileLocation`: the 1-based line and column of `position`. Lines end at `\n`, `\r` or `\r\n`.
fn v8_file_location(units: &[u16], position: usize) -> (usize, usize) {
    let mut line = 1;
    let mut last_line_break = 0;
    let mut cursor = 0;
    while cursor < position {
        if units[cursor] == u16::from(b'\r')
            && cursor + 1 < position
            && units[cursor + 1] == u16::from(b'\n')
        {
            cursor += 1;
        }
        if units[cursor] == u16::from(b'\r') || units[cursor] == u16::from(b'\n') {
            line += 1;
            last_line_break = cursor + 1;
        }
        cursor += 1;
    }
    (line, 1 + cursor - last_line_break)
}

/// A container `JsonParser` is inside: its continuation stack.
enum V8JsonContinuation {
    ObjectProperty,
    ArrayElement,
}

struct V8JsonParser<'a> {
    units: &'a [u16],
    cursor: usize,
}

impl V8JsonParser<'_> {
    fn peek(&self) -> Option<u16> {
        self.units.get(self.cursor).copied()
    }

    fn peek_is(&self, char: u8) -> bool {
        self.peek() == Some(u16::from(char))
    }

    fn skip_whitespace(&mut self) {
        while matches!(self.peek(), Some(0x20 | 0x09 | 0x0a | 0x0d)) {
            self.cursor += 1;
        }
    }

    fn fail<T>(&self, kind: V8JsonFailureKind) -> Result<T, V8JsonFailure> {
        Err(V8JsonFailure {
            kind,
            position: self.cursor,
        })
    }

    fn fail_template<T>(&self, template: &'static str) -> Result<T, V8JsonFailure> {
        self.fail(V8JsonFailureKind::Template(template))
    }

    /// `ReportUnexpectedCharacter`: the message of the token the character at the cursor starts.
    fn fail_unexpected_character<T>(&self) -> Result<T, V8JsonFailure> {
        self.fail(match self.peek() {
            None => V8JsonFailureKind::UnexpectedEndOfInput,
            Some(char) if char == u16::from(b'"') => V8JsonFailureKind::UnexpectedString,
            Some(char) if char == u16::from(b'-') || (0x30..=0x39).contains(&char) => {
                V8JsonFailureKind::UnexpectedNumber
            }
            Some(_) => V8JsonFailureKind::UnexpectedToken,
        })
    }

    /// `ExpectNext(token, message)`: skips whitespace, then consumes `char` or fails with `template`.
    fn expect_next(&mut self, char: u8, template: &'static str) -> Result<(), V8JsonFailure> {
        self.skip_whitespace();
        if self.peek_is(char) {
            self.cursor += 1;
            Ok(())
        } else {
            self.fail_template(template)
        }
    }

    /// `Check(token)`: skips whitespace, then consumes `char` when it is next.
    fn check(&mut self, char: u8) -> bool {
        self.skip_whitespace();
        if self.peek_is(char) {
            self.cursor += 1;
            true
        } else {
            false
        }
    }

    fn parse_json(&mut self) -> Result<(), V8JsonFailure> {
        self.parse_json_value()?;
        self.skip_whitespace();
        if self.peek().is_some() {
            return self.fail_template("Unexpected non-whitespace character after JSON");
        }
        Ok(())
    }

    /// `ParseJsonValue`: iterative, with a continuation stack, so nesting depth has no limit.
    fn parse_json_value(&mut self) -> Result<(), V8JsonFailure> {
        let mut stack = Vec::new();
        loop {
            // Produce a JSON value.
            loop {
                self.skip_whitespace();
                match self.peek().map(|char| u8::try_from(char).unwrap_or(0)) {
                    Some(b'"') => {
                        self.cursor += 1;
                        self.scan_json_string()?;
                    }
                    Some(b'-' | b'0'..=b'9') => self.parse_json_number()?,
                    Some(b'{') => {
                        self.cursor += 1;
                        if self.check(b'}') {
                            break;
                        }
                        stack.push(V8JsonContinuation::ObjectProperty);
                        self.expect_next(b'"', "Expected property name or '}' in JSON")?;
                        self.scan_json_string()?;
                        self.expect_next(b':', "Expected ':' after property name in JSON")?;
                        continue;
                    }
                    Some(b'[') => {
                        self.cursor += 1;
                        if self.check(b']') {
                            break;
                        }
                        stack.push(V8JsonContinuation::ArrayElement);
                        continue;
                    }
                    Some(b't') => self.scan_literal("true")?,
                    Some(b'f') => self.scan_literal("false")?,
                    Some(b'n') => self.scan_literal("null")?,
                    _ => return self.fail_unexpected_character(),
                }
                break;
            }

            // Consume a produced JSON value.
            loop {
                match stack.last() {
                    None => return Ok(()),
                    Some(V8JsonContinuation::ObjectProperty) => {
                        if self.check(b',') {
                            self.expect_next(b'"', "Expected double-quoted property name in JSON")?;
                            self.scan_json_string()?;
                            self.expect_next(b':', "Expected ':' after property name in JSON")?;
                            break;
                        }
                        if !self.peek_is(b'}') {
                            return self
                                .fail_template("Expected ',' or '}' after property value in JSON");
                        }
                        self.cursor += 1;
                        stack.pop();
                    }
                    Some(V8JsonContinuation::ArrayElement) => {
                        if self.check(b',') {
                            break;
                        }
                        if !self.peek_is(b']') {
                            return self
                                .fail_template("Expected ',' or ']' after array element in JSON");
                        }
                        self.cursor += 1;
                        stack.pop();
                    }
                }
            }
        }
    }

    /// `ScanLiteral`: the cursor is on the literal's first character.
    fn scan_literal(&mut self, literal: &str) -> Result<(), V8JsonFailure> {
        for char in literal.bytes() {
            if !self.peek_is(char) {
                return self.fail_unexpected_character();
            }
            self.cursor += 1;
        }
        Ok(())
    }

    fn is_digit(&self) -> bool {
        matches!(self.peek(), Some(0x30..=0x39))
    }

    fn advance_to_non_decimal(&mut self) {
        while self.is_digit() {
            self.cursor += 1;
        }
    }

    /// `ParseJsonNumber`.
    fn parse_json_number(&mut self) -> Result<(), V8JsonFailure> {
        if self.peek_is(b'-') {
            self.cursor += 1;
            if self.peek().is_none() {
                return self.fail_template("No number after minus sign in JSON");
            }
        }
        if self.peek_is(b'0') {
            // A leading zero is only allowed as the only digit before a decimal point or exponent.
            self.cursor += 1;
            if self.is_digit() {
                return self.fail(V8JsonFailureKind::UnexpectedNumber);
            }
        } else {
            if !self.is_digit() {
                return self.fail_template("No number after minus sign in JSON");
            }
            self.advance_to_non_decimal();
        }
        if self.peek_is(b'.') {
            self.cursor += 1;
            if !self.is_digit() {
                return self.fail_template("Unterminated fractional number in JSON");
            }
            self.advance_to_non_decimal();
        }
        if self.peek_is(b'e') || self.peek_is(b'E') {
            self.cursor += 1;
            if self.peek_is(b'-') || self.peek_is(b'+') {
                self.cursor += 1;
            }
            if !self.is_digit() {
                return self.fail_template("Exponent part is missing a number in JSON");
            }
            self.advance_to_non_decimal();
        }
        Ok(())
    }

    /// `ScanJsonString`: the cursor is past the opening quote.
    fn scan_json_string(&mut self) -> Result<(), V8JsonFailure> {
        loop {
            let Some(char) = self.peek() else {
                return self.fail_template("Unterminated string in JSON");
            };
            match char {
                0x22 => {
                    self.cursor += 1;
                    return Ok(());
                }
                0x5c => {
                    self.cursor += 1;
                    let Some(escape) = self.peek() else {
                        return self.fail(V8JsonFailureKind::UnexpectedEndOfInput);
                    };
                    match u8::try_from(escape).unwrap_or(0) {
                        b'"' | b'\\' | b'/' | b'b' | b'f' | b'n' | b'r' | b't' => self.cursor += 1,
                        b'u' => {
                            for _ in 0..4 {
                                self.cursor += 1;
                                if !matches!(self.peek(), Some(digit) if u8::try_from(digit).is_ok_and(|digit| digit.is_ascii_hexdigit()))
                                {
                                    return self.fail_template("Bad Unicode escape in JSON");
                                }
                            }
                            self.cursor += 1;
                        }
                        _ => return self.fail_template("Bad escaped character in JSON"),
                    }
                }
                0x00..=0x1f => {
                    return self.fail_template("Bad control character in string literal in JSON");
                }
                _ => self.cursor += 1,
            }
        }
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
    fn json_parse_errors_carry_v8s_messages() {
        // Messages of `JSON.parse` in Node 24.
        let cases = [
            ("", "Unexpected end of JSON input"),
            (" ", "Unexpected end of JSON input"),
            (
                "{",
                "Expected property name or '}' in JSON at position 1 (line 1 column 2)",
            ),
            (
                r#"{"a":}"#,
                r#"Unexpected token '}', "{"a":}" is not valid JSON"#,
            ),
            (
                r#"{"a":1,}"#,
                "Expected double-quoted property name in JSON at position 7 (line 1 column 8)",
            ),
            ("[1,]", r#"Unexpected token ']', "[1,]" is not valid JSON"#),
            (
                r#"{"a" 1}"#,
                "Expected ':' after property name in JSON at position 5 (line 1 column 6)",
            ),
            (
                "{a:1}",
                "Expected property name or '}' in JSON at position 1 (line 1 column 2)",
            ),
            (
                r#"{"a":1 "b":2}"#,
                "Expected ',' or '}' after property value in JSON at position 7 (line 1 column 8)",
            ),
            (
                "[1 2]",
                "Expected ',' or ']' after array element in JSON at position 3 (line 1 column 4)",
            ),
            (
                "1 2",
                "Unexpected non-whitespace character after JSON at position 2 (line 1 column 3)",
            ),
            (
                "\"abc",
                "Unterminated string in JSON at position 4 (line 1 column 5)",
            ),
            (
                "\"a\nb\"",
                "Bad control character in string literal in JSON at position 2 (line 1 column 3)",
            ),
            (
                r#""\x""#,
                "Bad escaped character in JSON at position 2 (line 1 column 3)",
            ),
            (
                r#""\u12g4""#,
                "Bad Unicode escape in JSON at position 5 (line 1 column 6)",
            ),
            (
                r#""\u12"#,
                "Bad Unicode escape in JSON at position 5 (line 1 column 6)",
            ),
            (r#""\"#, "Unexpected end of JSON input"),
            (
                "-",
                "No number after minus sign in JSON at position 1 (line 1 column 2)",
            ),
            (
                "[- 1]",
                "No number after minus sign in JSON at position 2 (line 1 column 3)",
            ),
            (
                "1.a",
                "Unterminated fractional number in JSON at position 2 (line 1 column 3)",
            ),
            (
                "1e+",
                "Exponent part is missing a number in JSON at position 3 (line 1 column 4)",
            ),
            (
                "-01",
                "Unexpected number in JSON at position 2 (line 1 column 3)",
            ),
            ("tru", "Unexpected end of JSON input"),
            ("trux", r#"Unexpected token 'x', "trux" is not valid JSON"#),
            ("undefined", r#""undefined" is not valid JSON"#),
            ("NaN", r#""NaN" is not valid JSON"#),
            ("Infinity", r#""Infinity" is not valid JSON"#),
            ("[object Object]", r#""[object Object]" is not valid JSON"#),
            (
                r#"{"action":"apply","actions":[{"kind":"seek","time":.5}]}"#,
                r#"Unexpected token '.', ..."k","time":.5}]}" is not valid JSON"#,
            ),
            (
                "abcdefghijklmnopqrstuvwxyz",
                r#"Unexpected token 'a', "abcdefghij"... is not valid JSON"#,
            ),
            (
                "x2345678901234567890",
                r#"Unexpected token 'x', "x2345678901234567890" is not valid JSON"#,
            ),
            (
                "x23456789012345678901",
                r#"Unexpected token 'x', "x234567890"... is not valid JSON"#,
            ),
            (
                r#"{"aaaaaaaaaaaaaaaaaaaa": x}"#,
                r#"Unexpected token 'x', ..."aaaaaaa": x}" is not valid JSON"#,
            ),
            (
                r#"{"a":1,"bbbbbbbbbbbbbbbb":x,"cccccccccccccccccc":1}"#,
                r#"Unexpected token 'x', ..."bbbbbbbb":x,"ccccccc"... is not valid JSON"#,
            ),
            (
                r#"{"😀😀😀😀😀😀😀😀😀😀😀":x}"#,
                r#"Unexpected token 'x', ..."😀😀😀😀":x}" is not valid JSON"#,
            ),
            (
                "\u{a0}{}",
                "Unexpected token '\u{a0}', \"\u{a0}{}\" is not valid JSON",
            ),
            (
                "{\r\n\"a\":1\r\n x",
                "Expected ',' or '}' after property value in JSON at position 11 (line 3 column 2)",
            ),
            (
                "{\r\"a\":1\r x",
                "Expected ',' or '}' after property value in JSON at position 9 (line 3 column 2)",
            ),
            (
                "{\"a\":1}\n\n  x",
                "Unexpected non-whitespace character after JSON at position 11 (line 3 column 3)",
            ),
        ];
        for (input, expected) in cases {
            assert_eq!(
                json_parse(input).unwrap_err().message,
                expected,
                "{input:?}"
            );
        }
        assert_eq!(
            json_parse(r#"{"a":[1e5,-0.5E-2]}"#).unwrap(),
            json!({ "a": [1e5, -0.005] })
        );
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
}
