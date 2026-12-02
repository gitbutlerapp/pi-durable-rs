//! Port of packages/coding-agent/src/utils/frontmatter.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - `parseFrontmatter<T>` casts the parsed YAML to `T` without checking it. Here the frontmatter is the parsed
//!   [`serde_json::Value`], an object unless the YAML holds another value at the top, and callers read its fields.
//! - The `yaml` package (2.9.0) is not ported. [`parse`] reads YAML with `granit-parser` and resolves scalars as
//!   `yaml`'s default core schema does: `null`, `~` and empty as null, `true`/`false`, decimal, `0o` octal and `0x`
//!   hex integers, floats, `.inf` and `.nan` (which JSON values hold as null), every other scalar as a string. Map
//!   keys become strings as JavaScript object keys do, and a repeated key throws "Map keys must be unique".
//! - A parse error has `yaml`'s format, `<message> at line <l>, column <c>:` followed by the source line and a
//!   pointer, made by a port of `yaml`'s `prettifyError`. Lines and columns count UTF-16 code units, as `yaml`'s do.
//!   An unclosed flow collection or quoted scalar gets `yaml`'s message and position (the end of the input). Other
//!   syntax errors keep granit-parser's message and position, so they differ from `yaml`'s: for `a: b: c` this
//!   gives `Mapping values are not allowed in this context at line 1, column 5` where `yaml` gives `Nested mappings
//!   are not allowed in compact mappings at line 1, column 4`.

use std::collections::HashMap;

use granit_parser::{ErrorKind, Event, Marker, Parser, ScalarStyle, ScanError, Tag};
use serde_json::{Map, Value};

use super::text::strip_bom;

#[derive(Debug, Clone, PartialEq)]
pub struct ParsedFrontmatter {
    pub frontmatter: Value,
    pub body: String,
}

/// `YAMLParseError` from the `yaml` package: the message ends with the line, column and source excerpt.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{message}")]
pub struct YamlParseError {
    pub message: String,
}

fn normalize_newlines(value: &str) -> String {
    value.replace("\r\n", "\n").replace('\r', "\n")
}

struct ExtractedFrontmatter {
    yaml_string: Option<String>,
    body: String,
}

fn extract_frontmatter(content: &str) -> ExtractedFrontmatter {
    let normalized = normalize_newlines(strip_bom(content));

    if !normalized.starts_with("---") {
        return ExtractedFrontmatter {
            yaml_string: None,
            body: normalized,
        };
    }

    let Some(end_index) = normalized[3..].find("\n---").map(|index| index + 3) else {
        return ExtractedFrontmatter {
            yaml_string: None,
            body: normalized,
        };
    };

    // `normalized.slice(4, endIndex)`: past "---" and the one character after it, empty when that is the newline
    // that starts "\n---".
    let yaml_start = normalized[3..]
        .chars()
        .next()
        .map_or(3, |c| 3 + c.len_utf8());
    let yaml_string = normalized
        .get(yaml_start..end_index)
        .unwrap_or("")
        .to_owned();
    ExtractedFrontmatter {
        yaml_string: Some(yaml_string),
        body: pi_js::trim(&normalized[end_index + 4..]).to_owned(),
    }
}

pub fn parse_frontmatter(content: &str) -> Result<ParsedFrontmatter, YamlParseError> {
    let ExtractedFrontmatter { yaml_string, body } = extract_frontmatter(content);
    let Some(yaml_string) = yaml_string.filter(|yaml_string| !yaml_string.is_empty()) else {
        return Ok(ParsedFrontmatter {
            frontmatter: Value::Object(Map::new()),
            body,
        });
    };
    let parsed = parse(&yaml_string)?;
    Ok(ParsedFrontmatter {
        frontmatter: if parsed.is_null() {
            Value::Object(Map::new())
        } else {
            parsed
        },
        body,
    })
}

pub fn strip_frontmatter(content: &str) -> Result<String, YamlParseError> {
    Ok(parse_frontmatter(content)?.body)
}

// ---------------------------------------------------------------------------------------------------------------
// `parse` from the `yaml` package, as far as frontmatter uses it.
// ---------------------------------------------------------------------------------------------------------------

/// A node of the document while its collection is open.
enum Frame {
    Sequence {
        items: Vec<Value>,
        anchor: usize,
    },
    Mapping {
        entries: Map<String, Value>,
        /// The keys as parsed, before they became strings, to find repeated keys as `yaml` compares them.
        keys: Vec<Value>,
        pending_key: Option<String>,
        anchor: usize,
    },
}

/// `YAML.parse(src)`: the first document as a JSON value, null for an empty document.
fn parse(src: &str) -> Result<Value, YamlParseError> {
    let options = granit_parser::options! { emit_comments: false };
    let mut parser = Parser::new_from_str_with_options(src, options);
    let mut stack: Vec<Frame> = Vec::new();
    let mut anchors: HashMap<usize, Value> = HashMap::new();
    let mut documents = 0;
    let mut result = Value::Null;

    while let Some(next) = parser.next_event() {
        let (event, span) = next.map_err(|error| scan_error(src, &error))?;
        let value = match event {
            Event::DocumentStart(..) => {
                documents += 1;
                if documents > 1 {
                    return Err(yaml_error(
                        src,
                        &span.start,
                        "Source contains multiple documents; please use YAML.parseAllDocuments()",
                    ));
                }
                continue;
            }
            Event::SequenceStart(_, anchor, _) => {
                stack.push(Frame::Sequence {
                    items: Vec::new(),
                    anchor,
                });
                continue;
            }
            Event::MappingStart(_, anchor, _) => {
                stack.push(Frame::Mapping {
                    entries: Map::new(),
                    keys: Vec::new(),
                    pending_key: None,
                    anchor,
                });
                continue;
            }
            Event::SequenceEnd | Event::MappingEnd => {
                let (value, anchor) = match stack.pop() {
                    Some(Frame::Sequence { items, anchor }) => (Value::Array(items), anchor),
                    Some(Frame::Mapping {
                        entries, anchor, ..
                    }) => (Value::Object(entries), anchor),
                    None => continue,
                };
                if anchor != 0 {
                    anchors.insert(anchor, value.clone());
                }
                value
            }
            Event::Alias(id) => match anchors.get(&id) {
                Some(value) => value.clone(),
                None => {
                    return Err(yaml_error(src, &span.start, "Unresolved alias"));
                }
            },
            Event::Scalar(text, style, anchor, tag) => {
                let value = resolve_scalar(&text, style, tag.as_deref());
                if anchor != 0 {
                    anchors.insert(anchor, value.clone());
                }
                value
            }
            // Stream start and end, document end and comments.
            _ => continue,
        };

        match stack.last_mut() {
            None => result = value,
            Some(Frame::Sequence { items, .. }) => items.push(value),
            Some(Frame::Mapping {
                entries,
                keys,
                pending_key,
                ..
            }) => match pending_key.take() {
                Some(key) => {
                    entries.insert(key, value);
                }
                None => {
                    if keys.contains(&value) {
                        return Err(yaml_error(src, &span.start, "Map keys must be unique"));
                    }
                    *pending_key = Some(key_to_string(&value));
                    keys.push(value);
                }
            },
        }
    }

    Ok(result)
}

/// A parse error of granit-parser as `yaml` reports it. Where `yaml` has its own message and position for the same
/// mistake, the error takes them: an unclosed flow collection or quote is reported at the end of the input with
/// `yaml`'s text. Other errors keep granit-parser's message and position.
fn scan_error(src: &str, error: &ScanError) -> YamlParseError {
    let end = || pi_js::utf16_len(src);
    match error.kind() {
        ErrorKind::UnclosedFlowCollection { open: '[' } => yaml_error_at(
            src,
            end(),
            "Flow sequence in block collection must be sufficiently indented and end with a ]",
        ),
        ErrorKind::UnclosedFlowCollection { open: '{' } => yaml_error_at(
            src,
            end(),
            "Flow map in block collection must be sufficiently indented and end with a }",
        ),
        ErrorKind::UnclosedQuotedScalar => {
            let quote = src
                .chars()
                .nth(error.marker().index())
                .filter(|c| *c == '\'')
                .unwrap_or('"');
            yaml_error_at(src, end(), &format!("Missing closing {quote}quote"))
        }
        _ => yaml_error(src, error.marker(), &capitalize(&error.info())),
    }
}

fn capitalize(message: &str) -> String {
    let mut chars = message.chars();
    match chars.next() {
        Some(first) => first.to_uppercase().chain(chars).collect(),
        None => String::new(),
    }
}

const YAML_TAG_PREFIX: &str = "tag:yaml.org,2002:";

/// A scalar's value by the core schema. Quoted and block scalars are strings; a `!!str` tag makes a string too.
fn resolve_scalar(text: &str, style: ScalarStyle, tag: Option<&Tag>) -> Value {
    let tag = tag
        .filter(|tag| tag.handle() == YAML_TAG_PREFIX)
        .map(Tag::suffix);
    if style != ScalarStyle::Plain || tag == Some("str") {
        return Value::String(text.to_owned());
    }
    resolve_plain_scalar(text)
}

fn resolve_plain_scalar(text: &str) -> Value {
    match text {
        "" | "~" | "null" | "Null" | "NULL" => return Value::Null,
        "true" | "True" | "TRUE" => return Value::Bool(true),
        "false" | "False" | "FALSE" => return Value::Bool(false),
        _ => {}
    }
    if let Some(digits) = text.strip_prefix("0o")
        && !digits.is_empty()
        && digits.bytes().all(|b| matches!(b, b'0'..=b'7'))
    {
        return number_value(radix_value(digits, 8));
    }
    if let Some(digits) = text.strip_prefix("0x")
        && !digits.is_empty()
        && digits.bytes().all(|b| b.is_ascii_hexdigit())
    {
        return number_value(radix_value(digits, 16));
    }
    let unsigned = text.strip_prefix(['-', '+']).unwrap_or(text);
    if matches!(unsigned, ".inf" | ".Inf" | ".INF") || matches!(text, ".nan" | ".NaN" | ".NAN") {
        // `Infinity` and `NaN` have no JSON value.
        return Value::Null;
    }
    if is_core_number(unsigned) {
        return number_value(pi_js::string_to_number(text));
    }
    Value::String(text.to_owned())
}

fn radix_value(digits: &str, radix: u32) -> f64 {
    digits.chars().fold(0.0, |value, digit| {
        value * f64::from(radix) + f64::from(digit.to_digit(radix).unwrap_or(0))
    })
}

/// `[0-9]+`, `\.[0-9]+` or `[0-9]+\.[0-9]*`, then an optional exponent `[eE][-+]?[0-9]+`, after the sign.
fn is_core_number(text: &str) -> bool {
    let (mantissa, exponent) = match text.find(['e', 'E']) {
        Some(index) => (&text[..index], Some(&text[index + 1..])),
        None => (text, None),
    };
    let digits = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
    let mantissa_ok = match mantissa.split_once('.') {
        None => digits(mantissa),
        Some(("", fraction)) => digits(fraction),
        Some((integer, fraction)) => digits(integer) && (fraction.is_empty() || digits(fraction)),
    };
    let exponent_ok = exponent
        .is_none_or(|exponent| digits(exponent.strip_prefix(['-', '+']).unwrap_or(exponent)));
    mantissa_ok && exponent_ok
}

/// A JavaScript number as a JSON value: an integer when it is one JavaScript holds exactly.
fn number_value(n: f64) -> Value {
    const MAX_SAFE_INTEGER: f64 = 9_007_199_254_740_991.0;
    if n.fract() == 0.0 && n.abs() <= MAX_SAFE_INTEGER {
        // Exact: the value is an integer within 2^53. `-0` becomes `0`, as JSON.stringify writes it.
        #[allow(clippy::cast_possible_truncation)]
        return Value::from(n as i64);
    }
    serde_json::Number::from_f64(n).map_or(Value::Null, Value::Number)
}

/// The string a value becomes as a JavaScript object key: `String(value)` for scalars, `null` as the empty string
/// (`yaml` turns a null key into `""`), collections as `yaml` writes them in flow style.
fn key_to_string(value: &Value) -> String {
    match value {
        Value::Null => String::new(),
        Value::String(text) => text.clone(),
        other => flow_string(other),
    }
}

fn flow_string(value: &Value) -> String {
    match value {
        Value::Null => "null".to_owned(),
        Value::Bool(b) => b.to_string(),
        Value::Number(n) => pi_js::number_to_string(n.as_f64().unwrap_or(f64::NAN)),
        Value::String(text) => text.clone(),
        Value::Array(items) if items.is_empty() => "[]".to_owned(),
        Value::Array(items) => format!(
            "[ {} ]",
            items.iter().map(flow_string).collect::<Vec<_>>().join(", ")
        ),
        Value::Object(entries) if entries.is_empty() => "{}".to_owned(),
        Value::Object(entries) => format!(
            "{{ {} }}",
            entries
                .iter()
                .map(|(key, value)| format!("{key}: {}", flow_string(value)))
                .collect::<Vec<_>>()
                .join(", ")
        ),
    }
}

/// A `YAMLParseError` at `marker`, with the message `prettifyError` makes.
fn yaml_error(src: &str, marker: &Marker, message: &str) -> YamlParseError {
    let byte = char_to_byte_offset(src, marker.index());
    yaml_error_at(src, pi_js::byte_to_utf16_offset(src, byte), message)
}

/// A `YAMLParseError` at UTF-16 offset `pos`.
fn yaml_error_at(src: &str, pos: usize, message: &str) -> YamlParseError {
    YamlParseError {
        message: prettify_error(src, pos, message),
    }
}

fn char_to_byte_offset(src: &str, index: usize) -> usize {
    src.char_indices()
        .nth(index)
        .map_or(src.len(), |(byte, _)| byte)
}

/// `prettifyError` from `yaml`'s errors.js, for an error at UTF-16 offset `pos` that spans one character.
fn prettify_error(src: &str, pos: usize, message: &str) -> String {
    // `LineCounter.lineStarts`: 0, then the offset after every "\n".
    let src16: Vec<u16> = src.encode_utf16().collect();
    let mut line_starts = vec![0];
    line_starts.extend(
        src16
            .iter()
            .enumerate()
            .filter(|(_, unit)| **unit == u16::from(b'\n'))
            .map(|(index, _)| index + 1),
    );
    // `linePos`: the last line starting at or before `pos`.
    let line = line_starts.partition_point(|start| *start <= pos).max(1);
    let col = pos - line_starts[line - 1] + 1;
    let mut message = format!("{message} at line {line}, column {col}");

    let substring = |start: usize, end: usize| {
        String::from_utf16_lossy(&src16[start.min(src16.len())..end.min(src16.len())])
    };
    let mut ci = col - 1;
    let line_end = line_starts.get(line).copied().unwrap_or(src16.len());
    let mut line_str = substring(line_starts[line - 1], line_end)
        .trim_end_matches(['\n', '\r'])
        .to_owned();
    // Trim to max 80 chars, keeping col position near the middle
    let line_len = pi_js::utf16_len(&line_str);
    if ci >= 60 && line_len > 80 {
        let trim_start = (ci - 39).min(line_len - 79);
        line_str = format!("…{}", pi_js::utf16_substring(&line_str, trim_start, None));
        ci -= trim_start - 1;
    }
    if pi_js::utf16_len(&line_str) > 80 {
        line_str = format!("{}…", pi_js::utf16_substring(&line_str, 0, Some(79)));
    }
    // Include previous line in context if pointing at line start
    if line > 1
        && pi_js::utf16_substring(&line_str, 0, Some(ci))
            .chars()
            .all(|c| c == ' ')
    {
        let mut prev = substring(line_starts[line - 2], line_starts[line - 1]);
        if pi_js::utf16_len(&prev) > 80 {
            prev = format!("{}…\n", pi_js::utf16_substring(&prev, 0, Some(79)));
        }
        line_str = prev + &line_str;
    }
    if line_str.chars().any(|c| c != ' ') {
        let pointer = format!("{}^", " ".repeat(ci));
        message.push_str(&format!(":\n\n{line_str}\n{pointer}\n"));
    }
    message
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn resolves_scalars_as_the_core_schema() {
        let parsed = parse(
            "foo: 0x1F\nbar: yes\nbaz: ~\nq: 1e3\nd: 2001-12-14\nn: .inf\no: 0o17\nk: 012\ns: '1'\nt: !!str 2\nf: 1.5",
        )
        .unwrap();
        assert_eq!(
            parsed,
            json!({"foo":31,"bar":"yes","baz":null,"q":1000,"d":"2001-12-14","n":null,"o":15,"k":12,"s":"1","t":"2","f":1.5})
        );
        assert_eq!(
            parse("123: x\ntrue: y\nnull: z").unwrap(),
            json!({"123":"x","true":"y","":"z"})
        );
        assert_eq!(parse("a: &x 1\nb: *x").unwrap(), json!({"a":1,"b":1}));
        assert_eq!(parse("").unwrap(), Value::Null);
    }

    #[test]
    fn errors_have_yaml_s_format() {
        assert_eq!(
            parse("name: a\nname: b").unwrap_err().message,
            "Map keys must be unique at line 2, column 1:\n\nname: a\nname: b\n^\n"
        );
        for (src, message) in [
            (
                "foo: [bar",
                "Flow sequence in block collection must be sufficiently indented and end with a ] at line 1, column 10:\n\nfoo: [bar\n         ^\n",
            ),
            (
                "foo: [bar, \n  baz",
                "Flow sequence in block collection must be sufficiently indented and end with a ] at line 2, column 6:\n\n  baz\n     ^\n",
            ),
            (
                "x: {a: 1",
                "Flow map in block collection must be sufficiently indented and end with a } at line 1, column 9:\n\nx: {a: 1\n        ^\n",
            ),
            (
                "description: \"unterminated",
                "Missing closing \"quote at line 1, column 27:\n\ndescription: \"unterminated\n                          ^\n",
            ),
        ] {
            assert_eq!(parse(src).unwrap_err().message, message);
        }
    }
}
