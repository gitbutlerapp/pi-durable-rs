//! Port of packages/mcp/src/protocol/http-headers.ts at upstream 0b251093e.
//!
//! HTTP headers that MCP 2026-07-28 mirrors from the request body: `Mcp-Method`, `Mcp-Name`, and
//! `Mcp-Param-*` for tool arguments a tool's input schema marks with `x-mcp-header`.
//!
//! Deviations:
//! - Header records are `IndexMap<String, String>` in insertion order, as a JavaScript object keeps them.
//! - `toolHeaderBindings`'s `visit` closure and its state are the `BindingCollector` struct.

use std::collections::HashSet;

use base64::Engine;
use indexmap::IndexMap;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::protocol::jsonrpc::is_object;

/// One tool argument mirrored into a header: the `properties` path to it and the header name part.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolHeaderBinding {
    pub path: Vec<String>,
    pub header: String,
}

/// A tool's header bindings, or why its `x-mcp-header` annotations are invalid.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "lowercase")]
pub enum ToolHeaderBindings {
    Valid { bindings: Vec<ToolHeaderBinding> },
    Invalid { reason: String },
}

const HEADER_ANNOTATION: &str = "x-mcp-header";
const PRIMITIVE_TYPES: [&str; 3] = ["string", "integer", "boolean"];
// Input schemas come from the server; deeper nesting is not worth walking.
const MAX_SCHEMA_DEPTH: usize = 64;
// Keywords whose values are instance data, not schemas, so an `x-mcp-header` key in them is no annotation.
const DATA_KEYWORDS: [&str; 4] = ["const", "default", "enum", "examples"];

/// `/^=\?base64\?.*\?=$/s`.
fn is_base64_sentinel(value: &str) -> bool {
    value.len() >= "=?base64??=".len() && value.starts_with("=?base64?") && value.ends_with("?=")
}

/// `/^[!#$%&'*+\-.^_`|~0-9A-Za-z]+$/`: RFC 9110 token characters.
fn is_header_token(value: &str) -> bool {
    !value.is_empty()
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&byte))
}

/// A header value for `value`: as is when it is plain ASCII without leading or trailing whitespace,
/// otherwise Base64 of its UTF-8 in the `=?base64?…?=` form. Values that look like that form are
/// encoded too, so they are not mistaken for it.
pub fn encode_header_value(value: &str) -> String {
    let plain = value == pi_js::trim(value)
        && !is_base64_sentinel(value)
        && value.chars().all(|c| ('\u{20}'..='\u{7e}').contains(&c));
    if plain {
        value.to_string()
    } else {
        format!(
            "=?base64?{}?=",
            base64::engine::general_purpose::STANDARD.encode(value.as_bytes())
        )
    }
}

/// `Mcp-Method`, and `Mcp-Name` for the methods that name a tool, prompt, or resource.
pub fn standard_request_headers(method: &str, params: Option<&Value>) -> IndexMap<String, String> {
    let mut headers = IndexMap::from([("Mcp-Method".to_string(), method.to_string())]);
    let params = params.and_then(is_object);
    let name = match method {
        "resources/read" => params.and_then(|params| params.get("uri")),
        "tools/call" | "prompts/get" => params.and_then(|params| params.get("name")),
        _ => None,
    };
    if let Some(Value::String(name)) = name {
        headers.insert("Mcp-Name".to_string(), encode_header_value(name));
    }
    headers
}

/// What `toolHeaderBindings` collects while it walks a schema.
#[derive(Default)]
struct BindingCollector {
    bindings: Vec<ToolHeaderBinding>,
    seen: HashSet<String>,
    problem: Option<String>,
}

impl BindingCollector {
    fn visit(&mut self, schema: &Value, path: Option<Vec<String>>, depth: usize) {
        if self.problem.is_some() || depth > MAX_SCHEMA_DEPTH {
            return;
        }
        if let Value::Array(items) = schema {
            for item in items {
                self.visit(item, None, depth + 1);
            }
            return;
        }
        let Some(schema) = is_object(schema) else {
            return;
        };
        if schema.contains_key(HEADER_ANNOTATION) {
            let Some(path) = &path else {
                self.problem = Some(format!("{HEADER_ANNOTATION} outside of nested properties"));
                return;
            };
            match read_annotation(schema, &self.seen) {
                Annotation::Invalid(reason) => {
                    self.problem = Some(reason);
                    return;
                }
                Annotation::Valid(header) => {
                    self.seen.insert(header.to_ascii_lowercase());
                    self.bindings.push(ToolHeaderBinding {
                        path: path.clone(),
                        header,
                    });
                }
            }
        }
        for (key, value) in schema {
            match (key.as_str(), &path, is_object(value)) {
                ("properties", Some(path), Some(properties)) => {
                    for (name, property) in properties {
                        let mut nested = path.clone();
                        nested.push(name.clone());
                        self.visit(property, Some(nested), depth + 1);
                    }
                }
                (key, _, _) => {
                    if key != HEADER_ANNOTATION && !DATA_KEYWORDS.contains(&key) {
                        self.visit(value, None, depth + 1);
                    }
                }
            }
        }
    }
}

/// The arguments a tool mirrors into headers (wire input). Annotations are valid only on `string`,
/// `integer`, and `boolean` properties reached from the schema root through `properties` alone, with
/// non-empty token names that are unique ignoring case. Clients on HTTP exclude tools with an invalid
/// annotation.
pub fn tool_header_bindings(input_schema: &Map<String, Value>) -> ToolHeaderBindings {
    let mut collector = BindingCollector::default();
    if let Some(properties) = input_schema.get("properties").and_then(is_object) {
        for (name, property) in properties {
            collector.visit(property, Some(Vec::from([name.clone()])), 1);
        }
    }
    for (key, value) in input_schema {
        if key == HEADER_ANNOTATION {
            collector
                .problem
                .get_or_insert_with(|| format!("{HEADER_ANNOTATION} on the schema root"));
        } else if key != "properties" && !DATA_KEYWORDS.contains(&key.as_str()) {
            collector.visit(value, None, 1);
        }
    }
    match collector.problem {
        Some(reason) => ToolHeaderBindings::Invalid { reason },
        None => ToolHeaderBindings::Valid {
            bindings: collector.bindings,
        },
    }
}

/// The header name of a property's annotation, or why the annotation is invalid.
enum Annotation {
    Valid(String),
    Invalid(String),
}

fn invalid_annotation(reason: String) -> Annotation {
    Annotation::Invalid(format!("{HEADER_ANNOTATION} {reason}"))
}

fn read_annotation(schema: &Map<String, Value>, seen: &HashSet<String>) -> Annotation {
    let header = match schema.get(HEADER_ANNOTATION) {
        Some(Value::String(header)) if !header.is_empty() => header,
        Some(_) | None => return invalid_annotation("must be a non-empty string".to_string()),
    };
    if !is_header_token(header) {
        return invalid_annotation(format!("\"{header}\" is not a valid header name"));
    }
    if seen.contains(&header.to_ascii_lowercase()) {
        return invalid_annotation(format!("\"{header}\" is not unique"));
    }
    let types: Vec<Option<&Value>> = match schema.get("type") {
        Some(Value::Array(types)) => types
            .iter()
            .filter(|kind| kind.as_str() != Some("null"))
            .map(Some)
            .collect(),
        kind => Vec::from([kind]),
    };
    let primitive = match types.as_slice() {
        [Some(Value::String(kind))] => PRIMITIVE_TYPES.contains(&kind.as_str()),
        _ => false,
    };
    if !primitive {
        return invalid_annotation(format!(
            "\"{header}\" must be on a string, integer, or boolean property"
        ));
    }
    Annotation::Valid(header.clone())
}

/// `Mcp-Param-*` headers for a tool call. Arguments that are absent, null, or not primitive get no header.
pub fn tool_param_headers(
    bindings: &[ToolHeaderBinding],
    args: Option<&Map<String, Value>>,
) -> IndexMap<String, String> {
    let mut headers = IndexMap::new();
    for ToolHeaderBinding { path, header } in bindings {
        // An empty path names the arguments object, which is not primitive either.
        let mut object = args;
        let mut value = None;
        for key in path {
            value = object.and_then(|object| object.get(key));
            object = value.and_then(is_object);
        }
        if let Some(encoded) = param_header_value(value) {
            headers.insert(format!("Mcp-Param-{header}"), encoded);
        }
    }
    headers
}

fn param_header_value(value: Option<&Value>) -> Option<String> {
    match value? {
        Value::String(text) => Some(encode_header_value(text)),
        Value::Bool(flag) => Some(flag.to_string()),
        Value::Number(number) => {
            let number = number.as_f64()?;
            (number.is_finite() && number.fract() == 0.0).then(|| pi_js::number_to_string(number))
        }
        Value::Null | Value::Array(_) | Value::Object(_) => None,
    }
}

#[cfg(test)]
mod tests {
    use super::{encode_header_value, is_base64_sentinel};

    #[test]
    fn sentinel_needs_both_ends() {
        assert!(is_base64_sentinel("=?base64??="));
        assert!(!is_base64_sentinel("=?base64?="));
        assert_eq!(encode_header_value("plain"), "plain");
    }
}
