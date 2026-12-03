//! `JSON.parse` with the messages of the `SyntaxError` V8 throws.
//!
//! serde_json builds the value, and on an error a scanner that follows V8's `JsonParser` (Node 24) writes V8's
//! message. V8's parser keeps its own stack and reads any nesting depth, so serde_json runs here without its
//! recursion limit (128 levels) and on a stack that grows as the nesting deepens (serde_stacker): a text nested
//! 100,000 levels deep parses as it does upstream. Where upstream later walks such a value recursively
//! (`JSON.stringify`, `structuredClone`, `copyJson`) and throws, the Rust walk refuses it with
//! [`crate::StackOverflow`] (`depth.rs`). A value that may nest that deeply is dropped with [`crate::drop_deep`],
//! since `Value`'s own drop recurses.
//!
//! Two differences remain. V8 accepts unpaired surrogate escapes (`"\ud800"`), serde_json rejects them and its own
//! message is used. An unexpected character that is half of a surrogate pair, or a context excerpt that cuts one,
//! shows U+FFFD where V8 shows the lone half. And a number beyond f64's range, such as `1e400`, fails with serde_json's
//! "number out of range at line 1 column 5", where V8 reads it as `Infinity`, which a `Value` cannot hold (David's
//! decision of 2026-12-03, PORTING.md "Deviations").

use std::fmt;

use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::Value;

/// The `SyntaxError` `JSON.parse` throws, with V8's message.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JsonSyntaxError {
    pub message: String,
}

impl fmt::Display for JsonSyntaxError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for JsonSyntaxError {}

/// `JSON.parse(text)`, at any nesting depth.
pub fn json_parse(text: &str) -> Result<Value, JsonSyntaxError> {
    let mut deserializer = serde_json::Deserializer::from_str(text);
    deserializer.disable_recursion_limit();
    let parsed = ParsedValue::deserialize(serde_stacker::Deserializer::new(&mut deserializer))
        .and_then(|ParsedValue(value)| match deserializer.end() {
            Ok(()) => Ok(value),
            Err(error) => {
                crate::drop_deep(value);
                Err(error)
            }
        });
    parsed.map_err(|error| JsonSyntaxError {
        message: v8_json_parse_error(text).unwrap_or_else(|| error.to_string()),
    })
}

/// `JSON.parse(text)` read as a `T`, where upstream casts what `JSON.parse` returns: `serde_json::from_str` without
/// the recursion limit, so it reads any depth [`json_parse`] reads. A text that nests deeper than a few levels is
/// read on a stack sized for its depth (`depth::on_stack_for`): `T`'s visitors recurse once per level, and on a
/// syntax or type error after a deeply nested member they drop that member recursively, so neither may overflow the
/// thread's stack. A `T` that keeps such a member is the caller's to drop with [`crate::drop_deep`].
pub fn from_str<T: DeserializeOwned>(text: &str) -> serde_json::Result<T> {
    from_slice(text.as_bytes())
}

/// [`from_str`] of UTF-8 bytes, as `JSON.parse` of a decoded response body.
///
/// A text nested more than [`crate::depth::MAX_READ_DEPTH`] levels deep fails with "Maximum call stack size
/// exceeded".
pub fn from_slice<T: DeserializeOwned>(bytes: &[u8]) -> serde_json::Result<T> {
    crate::depth::on_stack_for(text_depth(bytes), || {
        let mut deserializer = serde_json::Deserializer::from_slice(bytes);
        deserializer.disable_recursion_limit();
        let value = T::deserialize(&mut deserializer)?;
        deserializer.end()?;
        Ok(value)
    })
    .unwrap_or_else(|overflow| Err(serde::de::Error::custom(overflow)))
}

/// How many arrays and objects a JSON text opens inside one another at most, found without parsing it: brackets
/// inside strings do not count. For a malformed text it bounds what a parse of it reaches.
fn text_depth(bytes: &[u8]) -> usize {
    let (mut depth, mut deepest) = (0usize, 0usize);
    let (mut in_string, mut escaped) = (false, false);
    for &byte in bytes {
        if in_string {
            match byte {
                _ if escaped => escaped = false,
                b'\\' => escaped = true,
                b'"' => in_string = false,
                _ => {}
            }
            continue;
        }
        match byte {
            b'"' => in_string = true,
            b'[' | b'{' => {
                depth += 1;
                deepest = deepest.max(depth);
            }
            b']' | b'}' => depth = depth.saturating_sub(1),
            _ => {}
        }
    }
    deepest
}

/// A `Value` read as `Value`'s own `Deserialize` reads it, except that when the text turns out malformed the members
/// read so far are dropped with [`crate::drop_deep`]: `Value`'s visitor drops them recursively, which overflows the
/// stack for a member nested thousands of levels deep, as `[[[...]]] x` has. A member that a later duplicate key
/// replaces is dropped the same way.
struct ParsedValue(Value);

impl<'de> serde::Deserialize<'de> for ParsedValue {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer
            .deserialize_any(ParsedValueVisitor)
            .map(ParsedValue)
    }
}

struct ParsedValueVisitor;

impl<'de> serde::de::Visitor<'de> for ParsedValueVisitor {
    type Value = Value;

    fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter.write_str("any valid JSON value")
    }

    fn visit_bool<E>(self, value: bool) -> Result<Value, E> {
        Ok(Value::Bool(value))
    }

    fn visit_i64<E>(self, value: i64) -> Result<Value, E> {
        Ok(Value::Number(value.into()))
    }

    fn visit_u64<E>(self, value: u64) -> Result<Value, E> {
        Ok(Value::Number(value.into()))
    }

    fn visit_f64<E>(self, value: f64) -> Result<Value, E> {
        Ok(serde_json::Number::from_f64(value).map_or(Value::Null, Value::Number))
    }

    fn visit_str<E>(self, value: &str) -> Result<Value, E> {
        Ok(Value::String(value.to_owned()))
    }

    fn visit_string<E>(self, value: String) -> Result<Value, E> {
        Ok(Value::String(value))
    }

    fn visit_none<E>(self) -> Result<Value, E> {
        Ok(Value::Null)
    }

    fn visit_unit<E>(self) -> Result<Value, E> {
        Ok(Value::Null)
    }

    fn visit_seq<A: serde::de::SeqAccess<'de>>(self, mut seq: A) -> Result<Value, A::Error> {
        let mut items = Vec::new();
        loop {
            match seq.next_element::<ParsedValue>() {
                Ok(Some(ParsedValue(item))) => items.push(item),
                Ok(None) => return Ok(Value::Array(items)),
                Err(error) => {
                    crate::drop_deep(Value::Array(items));
                    return Err(error);
                }
            }
        }
    }

    fn visit_map<A: serde::de::MapAccess<'de>>(self, mut map: A) -> Result<Value, A::Error> {
        let mut members = serde_json::Map::new();
        loop {
            match map.next_entry::<String, ParsedValue>() {
                Ok(Some((key, ParsedValue(member)))) => {
                    if let Some(replaced) = members.insert(key, member) {
                        crate::drop_deep(replaced);
                    }
                }
                Ok(None) => return Ok(Value::Object(members)),
                Err(error) => {
                    crate::drop_deep(Value::Object(members));
                    return Err(error);
                }
            }
        }
    }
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
                    |start: usize, end: usize| crate::utf16_substring(text, start, Some(end));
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
    use serde_json::json;

    use super::*;

    /// `depth` arrays inside one another, as JSON text.
    fn nested_arrays(depth: usize) -> String {
        format!("{}{}", "[".repeat(depth), "]".repeat(depth))
    }

    /// `depth` objects inside one another, each holding the next as `"a"`, as JSON text.
    fn nested_objects(depth: usize) -> String {
        format!(
            "{}{{}}{}",
            r#"{"a":"#.repeat(depth - 1),
            "}".repeat(depth - 1)
        )
    }

    /// How many arrays and objects `value` nests inside one another, found without recursion.
    fn depth_of(value: &Value) -> usize {
        let mut deepest = 0;
        let mut stack = vec![(value, 1)];
        while let Some((value, level)) = stack.pop() {
            let children: Vec<&Value> = match value {
                Value::Array(items) => items.iter().collect(),
                Value::Object(members) => members.values().collect(),
                _ => continue,
            };
            deepest = deepest.max(level);
            stack.extend(children.into_iter().map(|child| (child, level + 1)));
        }
        deepest
    }

    /// What `json_parse` gives for `text`, in the form of `parse` in oracle/adapters/json-depth.mjs: the depth of the
    /// value and `JSON.stringify` of it, or the `SyntaxError`.
    fn parse_report(text: &str) -> Value {
        match json_parse(text) {
            Ok(value) => {
                let stringify = match crate::try_stringify(&value) {
                    Ok(text) => json!({ "text": text }),
                    Err(overflow) => {
                        json!({ "error": { "name": overflow.name(), "message": overflow.to_string() } })
                    }
                };
                let report = json!({ "depth": depth_of(&value), "stringify": stringify });
                crate::drop_deep(value);
                report
            }
            Err(error) => json!({ "error": { "name": "SyntaxError", "message": error.message } }),
        }
    }

    fn upstream_parse_report(text: &str) -> Value {
        pi_oracle::Oracle::shared()
            .call("./adapters/json-depth.mjs", "parse", &[json!(text)])
            .unwrap()
    }

    #[test]
    fn json_parse_reads_texts_nested_1_000_and_100_000_levels_deep_as_upstream() {
        // Between MAX_DEPTH and V8's stack (about 6,000 levels) Rust refuses to stringify where upstream does not, as
        // depth.rs says, so the depths compared sit on either side of that range.
        for depth in [129, 1_000, 100_000] {
            for text in [nested_arrays(depth), nested_objects(depth)] {
                let report = parse_report(&text);
                assert_eq!(report["depth"], json!(depth), "{depth}");
                assert_eq!(report, upstream_parse_report(&text), "{depth}");
            }
        }
    }

    #[test]
    fn json_parse_errors_in_deep_texts_carry_v8s_messages() {
        for text in [
            "[".repeat(100_000),
            format!("{}1,]{}", "[".repeat(100_000), "]".repeat(99_999)),
            format!("{}x", r#"{"a":"#.repeat(100_000)),
            "[[]".to_owned(),
            format!("[{}{}", "[".repeat(99_999), "]".repeat(99_999)),
        ] {
            assert_eq!(parse_report(&text), upstream_parse_report(&text));
        }
    }

    #[test]
    fn from_str_reads_any_depth_into_a_type() {
        #[derive(serde::Deserialize)]
        struct Message {
            kind: String,
            payload: Value,
        }
        let deep = nested_arrays(100_000);
        let text = format!(r#"{{"kind":"deep","ignored":{deep},"payload":{deep}}}"#);
        let message: Message = from_str(&text).unwrap();
        assert_eq!(message.kind, "deep");
        assert_eq!(depth_of(&message.payload), 100_000);
        crate::drop_deep(message.payload);
        let message: Message = from_slice(text.as_bytes()).unwrap();
        crate::drop_deep(message.payload);
        assert!(serde_json::from_str::<Message>(&text).is_err());
    }

    /// Runs `f` on a thread with a 2 MiB stack, the size Rust gives a spawned thread and a test.
    fn on_2_mib_stack(f: impl FnOnce() + Send + 'static) {
        std::thread::Builder::new()
            .stack_size(2 * 1024 * 1024)
            .spawn(f)
            .unwrap()
            .join()
            .unwrap();
    }

    #[test]
    fn from_str_errors_after_members_nested_100_000_levels_deep_fail_as_upstream_on_a_2_mib_stack()
    {
        #[derive(Debug, serde::Deserialize)]
        #[allow(dead_code)]
        struct Message {
            kind: String,
            payload: Value,
        }
        let deep = nested_arrays(100_000);
        let texts = [
            // A syntax error after a kept member, after an ignored one, and inside an array of deep members.
            format!(r#"{{"payload":{deep},"kind":"deep"}} x"#),
            format!(r#"{{"ignored":{deep},"kind":"deep","payload":1,"#),
            format!(r#"{{"kind":"deep","payload":[{deep},{deep}"#),
            // A type error after a kept member, where upstream's cast reads it as is.
            format!(r#"{{"payload":{deep},"kind":5}}"#),
        ];
        let upstream: Vec<Value> = texts
            .iter()
            .map(|text| upstream_parse_report(text))
            .collect();
        on_2_mib_stack(move || {
            for (index, text) in texts.iter().enumerate() {
                let error = from_str::<Message>(text).unwrap_err();
                if index < 3 {
                    assert!(error.is_syntax() || error.is_eof(), "{index}: {error}");
                    assert_eq!(parse_report(text), upstream[index], "{index}");
                } else {
                    assert!(error.is_data(), "{error}");
                    assert_eq!(upstream[index]["depth"], json!(100_001));
                }
                assert!(from_slice::<Message>(text.as_bytes()).is_err());
                match from_str::<Value>(text) {
                    Ok(value) => {
                        assert_eq!(index, 3);
                        crate::drop_deep(value);
                    }
                    Err(error) => assert!(index < 3, "{error}"),
                }
            }
        });
    }

    #[test]
    fn from_value_reads_values_nested_100_000_levels_deep_on_a_2_mib_stack() {
        #[derive(Debug, serde::Deserialize)]
        #[serde(tag = "type")]
        enum Tagged {
            #[serde(rename = "kept")]
            Kept { payload: Value },
            #[serde(rename = "ignored")]
            Ignored { name: String },
        }
        /// An object of `members`, built without `json!`, whose `to_value` of each member recurses.
        fn object(members: Vec<(&str, Value)>) -> Value {
            Value::Object(
                members
                    .into_iter()
                    .map(|(k, v)| (k.to_owned(), v))
                    .collect(),
            )
        }
        on_2_mib_stack(|| {
            let deep = || crate::json_parse(&nested_arrays(100_000)).unwrap();
            let ignored = object(vec![
                ("type", json!("ignored")),
                ("name", json!("n")),
                ("extra", deep()),
            ]);
            let Tagged::Ignored { name } = crate::from_value(ignored).unwrap() else {
                panic!("not ignored");
            };
            assert_eq!(name, "n");
            let kept = object(vec![
                ("type", json!("kept")),
                ("payload", deep()),
                ("extra", deep()),
            ]);
            let Tagged::Kept { payload } = crate::from_value(kept).unwrap() else {
                panic!("not kept");
            };
            assert_eq!(depth_of(&payload), 100_000);
            crate::drop_deep(payload);
            let invalid = object(vec![
                ("type", json!("ignored")),
                ("extra", deep()),
                ("name", json!(5)),
            ]);
            assert!(crate::from_value::<Tagged>(invalid).is_err());
            let unknown = object(vec![("type", json!("other")), ("payload", deep())]);
            assert!(crate::from_value::<Tagged>(unknown).is_err());
            let untyped = object(vec![
                ("payload", deep()),
                ("type", json!("kept")),
                ("name", json!(5)),
            ]);
            let Tagged::Kept { payload } = crate::from_value(untyped).unwrap() else {
                panic!("not kept");
            };
            crate::drop_deep(payload);
        });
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
}
