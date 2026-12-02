//! Port of packages/codemode/src/source.ts at upstream 0b251093e.
//!
//! Codemode source format: JavaScript, optionally preceded by one options line.
//!
//! ```js
//! // @options: {"max_output_tokens": 2000, "timeout_ms": 30000}
//! const text = await tools.read({ path: "package.json" });
//! text(JSON.parse(text).name);
//! ```

use pi_js::is_js_whitespace;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

pub const CODEMODE_OPTIONS_PREFIX: &str = "// @options:";

const SUPPORTED_FIELDS: [&str; 2] = ["max_output_tokens", "timeout_ms"];
const SUPPORTED_FIELDS_TEXT: &str = "`max_output_tokens` and `timeout_ms`";
/// Largest delay `setTimeout` supports, which bounds `timeout_ms`.
const MAX_TIMEOUT_MS: u64 = 2_147_483_647;
/// `Number.MAX_SAFE_INTEGER`.
const MAX_SAFE_INTEGER: f64 = 9_007_199_254_740_991.0;

/// Lark grammar for providers with grammar-constrained tool input. It only fixes the shape of the
/// options line; the options JSON and the code are checked by `parse_codemode_source`.
pub const CODEMODE_SOURCE_GRAMMAR: &str = r"
start: options_source | plain_source
options_source: OPTIONS_LINE NEWLINE SOURCE
plain_source: SOURCE

OPTIONS_LINE: /[ \t]*\/\/ @options:[^\r\n]*/
NEWLINE: /\r?\n/
SOURCE: /[\s\S]+/
";

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CodemodeSourceOptions {
    /// Token budget for the script's output.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_output_tokens: Option<u64>,
    /// Hard deadline for the whole script in milliseconds, including tool calls.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_ms: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ParsedCodemodeSource {
    /// The script with the options line replaced by an empty line, so line numbers are unchanged.
    pub code: String,
    pub options: CodemodeSourceOptions,
}

/// `CodemodeSourceError`: the message says what is wrong with the source.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
pub struct CodemodeSourceError(pub String);

impl CodemodeSourceError {
    /// The error's `name`.
    pub const NAME: &'static str = "CodemodeSourceError";

    fn new(message: impl Into<String>) -> CodemodeSourceError {
        CodemodeSourceError(message.into())
    }

    pub fn message(&self) -> &str {
        &self.0
    }
}

/// A non-negative safe integer, as a JavaScript number is one: `1.0` counts, `1.5` does not.
fn is_safe_integer(value: &Value) -> Option<u64> {
    let number = value.as_f64()?;
    if number.fract() == 0.0 && number.abs() <= MAX_SAFE_INTEGER && number >= 0.0 {
        #[expect(
            clippy::cast_possible_truncation,
            clippy::cast_sign_loss,
            reason = "a whole number from 0 to 2^53 - 1"
        )]
        return Some(number as u64);
    }
    None
}

/// `Object.keys(object)`: keys that are array indices first in ascending order, then the others in insertion order.
fn object_keys(object: &Map<String, Value>) -> Vec<&str> {
    let mut indices: Vec<(u64, &str)> = Vec::new();
    let mut others = Vec::new();
    for key in object.keys() {
        match array_index(key) {
            Some(index) => indices.push((index, key)),
            None => others.push(key.as_str()),
        }
    }
    indices.sort_by_key(|(index, _)| *index);
    indices
        .into_iter()
        .map(|(_, key)| key)
        .chain(others)
        .collect()
}

/// The array index a key names: canonical decimal below 2^32 - 1.
fn array_index(key: &str) -> Option<u64> {
    if key.is_empty()
        || !key.bytes().all(|byte| byte.is_ascii_digit())
        || (key.len() > 1 && key.starts_with('0'))
    {
        return None;
    }
    key.parse::<u64>()
        .ok()
        .filter(|index| *index < u64::from(u32::MAX))
}

fn parse_options(directive: &str) -> Result<CodemodeSourceOptions, CodemodeSourceError> {
    if directive.is_empty() {
        return Err(CodemodeSourceError::new(format!(
            "@options must be a JSON object with supported fields {SUPPORTED_FIELDS_TEXT}"
        )));
    }
    let value = pi_js::json_parse(directive).map_err(|error| {
        CodemodeSourceError::new(format!(
            "@options must be valid JSON with supported fields {SUPPORTED_FIELDS_TEXT}: {error}"
        ))
    })?;
    let Value::Object(fields) = value else {
        return Err(CodemodeSourceError::new(format!(
            "@options must be a JSON object with supported fields {SUPPORTED_FIELDS_TEXT}"
        )));
    };
    for key in object_keys(&fields) {
        if !SUPPORTED_FIELDS.contains(&key) {
            return Err(CodemodeSourceError::new(format!(
                "@options only supports {SUPPORTED_FIELDS_TEXT}; got `{key}`"
            )));
        }
    }
    let mut options = CodemodeSourceOptions::default();
    if let Some(max_output_tokens) = fields.get("max_output_tokens") {
        let Some(max_output_tokens) = is_safe_integer(max_output_tokens) else {
            return Err(CodemodeSourceError::new(
                "@options field `max_output_tokens` must be a non-negative safe integer",
            ));
        };
        options.max_output_tokens = Some(max_output_tokens);
    }
    if let Some(timeout_ms) = fields.get("timeout_ms") {
        match is_safe_integer(timeout_ms) {
            Some(timeout_ms) if timeout_ms != 0 && timeout_ms <= MAX_TIMEOUT_MS => {
                options.timeout_ms = Some(timeout_ms);
            }
            Some(_) | None => {
                return Err(CodemodeSourceError::new(format!(
                    "@options field `timeout_ms` must be a positive integer up to {MAX_TIMEOUT_MS}"
                )));
            }
        }
    }
    Ok(options)
}

/// Split an optional first-line `// @options: {...}` from the script. Fails with
/// `CodemodeSourceError` for empty input, invalid options, and an options line that is not the
/// first line, which would otherwise be ignored without notice.
pub fn parse_codemode_source(input: &str) -> Result<ParsedCodemodeSource, CodemodeSourceError> {
    if input.trim_matches(is_js_whitespace).is_empty() {
        return Err(CodemodeSourceError::new(
            "Expected JavaScript source text (non-empty). Provide JS only, optionally with a first line `// @options: {\"max_output_tokens\": 1000}`.",
        ));
    }
    let lines: Vec<&str> = input.split('\n').collect();
    let misplaced = lines.iter().enumerate().position(|(index, line)| {
        index > 0
            && line
                .trim_start_matches(is_js_whitespace)
                .starts_with(CODEMODE_OPTIONS_PREFIX)
    });
    if let Some(misplaced) = misplaced {
        return Err(CodemodeSourceError::new(format!(
            "The {CODEMODE_OPTIONS_PREFIX} line must be the first line of the input; found one on line {}",
            misplaced + 1
        )));
    }
    let newline = input.find('\n');
    let first_line = lines[0].strip_suffix('\r').unwrap_or(lines[0]);
    let trimmed = first_line.trim_start_matches(is_js_whitespace);
    let Some(directive) = trimmed.strip_prefix(CODEMODE_OPTIONS_PREFIX) else {
        return Ok(ParsedCodemodeSource {
            code: input.to_owned(),
            options: CodemodeSourceOptions::default(),
        });
    };
    let code = newline.map_or("", |newline| &input[newline..]);
    if code.trim_matches(is_js_whitespace).is_empty() {
        return Err(CodemodeSourceError::new(
            "The @options line must be followed by JavaScript source on subsequent lines",
        ));
    }
    Ok(ParsedCodemodeSource {
        code: code.to_owned(),
        options: parse_options(directive.trim_matches(is_js_whitespace))?,
    })
}

#[cfg(test)]
mod tests {
    use super::{CodemodeSourceOptions, parse_codemode_source};

    #[test]
    fn reports_the_first_unsupported_key_in_javascript_key_order() {
        let error =
            parse_codemode_source("// @options: {\"yield\": 1, \"7\": 2}\ntext(1)").unwrap_err();
        assert_eq!(
            error.message(),
            "@options only supports `max_output_tokens` and `timeout_ms`; got `7`"
        );
    }

    #[test]
    fn reports_v8s_message_for_invalid_options_json() {
        // `parseCodemodeSource` at the pin in Node 24.
        let cases = [
            (
                "// @options: {timeout_ms: 1}\ntext(1)",
                "Expected property name or '}' in JSON at position 1 (line 1 column 2)",
            ),
            (
                "// @options: {\"timeout_ms\": 1,}\ntext(1)",
                "Expected double-quoted property name in JSON at position 17 (line 1 column 18)",
            ),
        ];
        for (input, detail) in cases {
            assert_eq!(
                parse_codemode_source(input).unwrap_err().message(),
                format!(
                    "@options must be valid JSON with supported fields `max_output_tokens` and `timeout_ms`: {detail}"
                ),
                "{input:?}"
            );
        }
    }

    #[test]
    fn accepts_whole_numbers_written_with_a_fraction() {
        let parsed = parse_codemode_source("// @options: {\"timeout_ms\": 1.0}\ntext(1)").unwrap();
        assert_eq!(
            parsed.options,
            CodemodeSourceOptions {
                max_output_tokens: None,
                timeout_ms: Some(1)
            }
        );
    }
}
