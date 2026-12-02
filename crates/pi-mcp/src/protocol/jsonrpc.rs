//! Port of packages/mcp/src/protocol/jsonrpc.ts at upstream 0b251093e.
//!
//! Deviations:
//! - Messages are typed values built from wire JSON by the type guards (`is_json_rpc_request` and the others
//!   take a `serde_json::Value`), and `parse_json_rpc_message` returns the typed message.
//! - `params?: unknown` is `Option<Value>`: `None` is a missing field, `Some(Value::Null)` is `null`.
//! - Error codes are `i64`: JSON-RPC requires integers. A response guard still accepts any number, as upstream
//!   does, and a fractional code is truncated when the typed error is built.
//! - The error classes are structs with `thiserror` messages; `name()` returns upstream's `error.name`.
//! - `toError` is not ported: Rust errors are typed values, so there is no thrown `unknown` to convert.
//!   `js_string` is `String(value)` for wire JSON, which upstream's callers of `String` need.

use pi_js::DropDeep;
use serde::de::Deserializer;
use serde::{Deserialize, Serialize, Serializer};
use serde_json::{Map, Value};

/// A request id: a string or a finite number.
#[derive(Clone, Debug, PartialEq)]
pub enum JsonRpcId {
    String(String),
    Number(f64),
}

impl JsonRpcId {
    /// The id as wire JSON. Integral numbers are JSON integers, as JavaScript writes them.
    pub fn to_value(&self) -> Value {
        match self {
            JsonRpcId::String(id) => Value::String(id.clone()),
            JsonRpcId::Number(id) => number_value(*id),
        }
    }

    /// The id of a wire value that `is_json_rpc_id` accepts.
    pub fn from_value(value: &Value) -> Option<JsonRpcId> {
        match value {
            Value::String(id) => Some(JsonRpcId::String(id.clone())),
            Value::Number(id) => id
                .as_f64()
                .filter(|id| id.is_finite())
                .map(JsonRpcId::Number),
            Value::Null | Value::Bool(_) | Value::Array(_) | Value::Object(_) => None,
        }
    }
}

impl From<i64> for JsonRpcId {
    fn from(id: i64) -> JsonRpcId {
        JsonRpcId::Number(id as f64)
    }
}

impl From<&str> for JsonRpcId {
    fn from(id: &str) -> JsonRpcId {
        JsonRpcId::String(id.to_string())
    }
}

impl Serialize for JsonRpcId {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.to_value().serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for JsonRpcId {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<JsonRpcId, D::Error> {
        let value = Value::deserialize(deserializer)?;
        JsonRpcId::from_value(&value).ok_or_else(|| {
            serde::de::Error::custom("a JSON-RPC id must be a string or a finite number")
        })
    }
}

/// A number as `JSON.stringify` writes it: integers without a fraction.
pub(crate) fn number_value(number: f64) -> Value {
    const SAFE: f64 = 9_007_199_254_740_991.0;
    if number.fract() == 0.0 && number.abs() <= SAFE {
        Value::from(number as i64)
    } else {
        serde_json::Number::from_f64(number).map_or(Value::Null, Value::Number)
    }
}

/// The client's request IDs and progress tokens are integers. Some servers echo them back as strings
/// ("1" for 1); map those to the integer so they match, like other MCP clients do.
pub fn normalize_own_request_id(id: JsonRpcId) -> JsonRpcId {
    match id {
        JsonRpcId::String(text) if is_decimal_integer(&text) => {
            JsonRpcId::Number(pi_js::string_to_number(&text))
        }
        JsonRpcId::String(_) | JsonRpcId::Number(_) => id,
    }
}

/// `/^(0|[1-9]\d*)$/`.
fn is_decimal_integer(text: &str) -> bool {
    let bytes = text.as_bytes();
    match bytes {
        [b'0'] => true,
        [b'1'..=b'9', rest @ ..] => rest.iter().all(u8::is_ascii_digit),
        _ => false,
    }
}

// The members a message carries come from the wire and nest as deep as `JSON.parse` reads, deeper than `Value`'s
// recursive drop, clone, comparison and `Debug` fit on the stack, so they are held in a `pi_js::DropDeep`, which does
// each without recursion and formats a depth-limited form.

#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct JsonRpcRequest {
    pub jsonrpc: JsonRpcVersion,
    pub id: JsonRpcId,
    pub method: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub params: Option<DropDeep>,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct JsonRpcNotification {
    pub jsonrpc: JsonRpcVersion,
    pub method: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub params: Option<DropDeep>,
}

/// The `jsonrpc: "2.0"` member.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum JsonRpcVersion {
    #[default]
    #[serde(rename = "2.0")]
    V2,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct JsonRpcErrorObject {
    pub code: i64,
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub data: Option<DropDeep>,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct JsonRpcSuccessResponse {
    pub jsonrpc: JsonRpcVersion,
    pub id: JsonRpcId,
    pub result: DropDeep,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct JsonRpcErrorResponse {
    pub jsonrpc: JsonRpcVersion,
    pub id: JsonRpcId,
    pub error: JsonRpcErrorObject,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(untagged)]
pub enum JsonRpcResponse {
    Success(JsonRpcSuccessResponse),
    Error(JsonRpcErrorResponse),
}

#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(untagged)]
pub enum JsonRpcMessage {
    Request(JsonRpcRequest),
    Notification(JsonRpcNotification),
    Response(JsonRpcResponse),
}

/// `JSON_RPC_ERROR_CODES`.
pub struct JsonRpcErrorCodes {
    pub parse_error: i64,
    pub invalid_request: i64,
    pub method_not_found: i64,
    pub invalid_params: i64,
    pub internal_error: i64,
}

pub const JSON_RPC_ERROR_CODES: JsonRpcErrorCodes = JsonRpcErrorCodes {
    parse_error: -32700,
    invalid_request: -32600,
    method_not_found: -32601,
    invalid_params: -32602,
    internal_error: -32603,
};

/// `data` is what the server sent, which nests as deep as `JSON.parse` reads, so it is held in a `DropDeep`.
#[derive(Clone, Debug, PartialEq, thiserror::Error)]
#[error("{message}")]
pub struct McpError {
    pub code: i64,
    pub message: String,
    pub data: Option<pi_js::DropDeep>,
}

impl McpError {
    pub fn new(code: i64, message: impl Into<String>, data: Option<Value>) -> McpError {
        McpError {
            code,
            message: message.into(),
            data: data.map(pi_js::DropDeep),
        }
    }

    pub fn name(&self) -> &'static str {
        "McpError"
    }
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("{message}")]
pub struct McpConnectionClosedError {
    pub message: String,
}

impl McpConnectionClosedError {
    pub fn new(message: Option<String>) -> McpConnectionClosedError {
        McpConnectionClosedError {
            message: message.unwrap_or_else(|| "MCP connection closed".to_string()),
        }
    }

    pub fn name(&self) -> &'static str {
        "McpConnectionClosedError"
    }
}

impl Default for McpConnectionClosedError {
    fn default() -> McpConnectionClosedError {
        McpConnectionClosedError::new(None)
    }
}

#[derive(Clone, Debug, PartialEq, thiserror::Error)]
#[error("MCP request timed out after {}ms", pi_js::number_to_string(*.timeout_ms))]
pub struct McpTimeoutError {
    pub timeout_ms: f64,
}

impl McpTimeoutError {
    pub fn new(timeout_ms: f64) -> McpTimeoutError {
        McpTimeoutError { timeout_ms }
    }

    pub fn name(&self) -> &'static str {
        "McpTimeoutError"
    }
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("{message}")]
pub struct McpAbortError {
    pub message: String,
}

impl McpAbortError {
    pub fn new(message: Option<String>) -> McpAbortError {
        McpAbortError {
            message: message.unwrap_or_else(|| "MCP request aborted".to_string()),
        }
    }

    pub fn name(&self) -> &'static str {
        "AbortError"
    }
}

impl Default for McpAbortError {
    fn default() -> McpAbortError {
        McpAbortError::new(None)
    }
}

/// The object a value is, when it is a plain object (not `null`, not an array).
pub fn is_object(value: &Value) -> Option<&Map<String, Value>> {
    value.as_object()
}

/// `String(value)` for a JSON value, where upstream formats wire input of any type.
pub fn js_string(value: &Value) -> String {
    match value {
        Value::Null => "null".to_string(),
        Value::Bool(flag) => flag.to_string(),
        Value::Number(number) => pi_js::number_to_string(number.as_f64().unwrap_or(f64::NAN)),
        Value::String(text) => text.clone(),
        Value::Array(items) => items
            .iter()
            .map(|item| match item {
                Value::Null => String::new(),
                Value::Bool(_)
                | Value::Number(_)
                | Value::String(_)
                | Value::Array(_)
                | Value::Object(_) => js_string(item),
            })
            .collect::<Vec<_>>()
            .join(","),
        Value::Object(_) => "[object Object]".to_string(),
    }
}

pub fn is_json_rpc_id(value: &Value) -> bool {
    match value {
        Value::String(_) => true,
        Value::Number(number) => number.as_f64().is_some_and(f64::is_finite),
        Value::Null | Value::Bool(_) | Value::Array(_) | Value::Object(_) => false,
    }
}

fn is_version(message: &Map<String, Value>) -> bool {
    message.get("jsonrpc").and_then(Value::as_str) == Some("2.0")
}

pub fn is_json_rpc_request(message: &Value) -> bool {
    is_object(message).is_some_and(|message| {
        is_version(message)
            && message.get("id").is_some_and(is_json_rpc_id)
            && message.get("method").is_some_and(Value::is_string)
    })
}

pub fn is_json_rpc_notification(message: &Value) -> bool {
    is_object(message).is_some_and(|message| {
        is_version(message)
            && !message.contains_key("id")
            && message.get("method").is_some_and(Value::is_string)
    })
}

pub fn is_json_rpc_response(message: &Value) -> bool {
    let Some(message) = is_object(message) else {
        return false;
    };
    if !is_version(message) || !message.get("id").is_some_and(is_json_rpc_id) {
        return false;
    }
    if message.contains_key("result") {
        return !message.contains_key("error");
    }
    let Some(error) = message.get("error").and_then(is_object) else {
        return false;
    };
    error.get("code").is_some_and(Value::is_number)
        && error.get("message").is_some_and(Value::is_string)
}

/// `parseJsonRpcMessage`. Upstream returns the parsed value itself; this copies its parts with
/// `pi_js::depth::clone_value`, which adds stack as it nests, so a message nested as deep as `JSON.parse` reads is
/// copied without overflowing the thread's stack.
pub fn parse_json_rpc_message(value: &Value) -> Result<JsonRpcMessage, McpError> {
    match (value, is_object(value)) {
        (value, Some(message)) if is_json_rpc_request(value) => {
            Ok(JsonRpcMessage::Request(JsonRpcRequest {
                jsonrpc: JsonRpcVersion::V2,
                id: message_id(message)?,
                method: message_method(message),
                params: message
                    .get("params")
                    .map(|params| DropDeep(pi_js::depth::clone_value(params))),
            }))
        }
        (value, Some(message)) if is_json_rpc_notification(value) => {
            Ok(JsonRpcMessage::Notification(JsonRpcNotification {
                jsonrpc: JsonRpcVersion::V2,
                method: message_method(message),
                params: message
                    .get("params")
                    .map(|params| DropDeep(pi_js::depth::clone_value(params))),
            }))
        }
        (value, Some(message)) if is_json_rpc_response(value) => {
            let id = message_id(message)?;
            if let Some(result) = message.get("result") {
                return Ok(JsonRpcMessage::Response(JsonRpcResponse::Success(
                    JsonRpcSuccessResponse {
                        jsonrpc: JsonRpcVersion::V2,
                        id,
                        result: DropDeep(pi_js::depth::clone_value(result)),
                    },
                )));
            }
            let error = message
                .get("error")
                .and_then(is_object)
                .ok_or_else(invalid_message)?;
            Ok(JsonRpcMessage::Response(JsonRpcResponse::Error(
                JsonRpcErrorResponse {
                    jsonrpc: JsonRpcVersion::V2,
                    id,
                    error: JsonRpcErrorObject {
                        code: error
                            .get("code")
                            .and_then(Value::as_f64)
                            .unwrap_or_default() as i64,
                        message: error
                            .get("message")
                            .and_then(Value::as_str)
                            .unwrap_or_default()
                            .to_string(),
                        data: error
                            .get("data")
                            .map(|data| DropDeep(pi_js::depth::clone_value(data))),
                    },
                },
            )))
        }
        (_, Some(_) | None) => Err(invalid_message()),
    }
}

fn invalid_message() -> McpError {
    McpError::new(
        JSON_RPC_ERROR_CODES.invalid_request,
        "Invalid JSON-RPC message",
        None,
    )
}

fn message_id(message: &Map<String, Value>) -> Result<JsonRpcId, McpError> {
    message
        .get("id")
        .and_then(JsonRpcId::from_value)
        .ok_or_else(invalid_message)
}

fn message_method(message: &Map<String, Value>) -> String {
    message
        .get("method")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string()
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::{
        JsonRpcId, JsonRpcMessage, JsonRpcResponse, McpError, normalize_own_request_id,
        parse_json_rpc_message,
    };

    /// Messages and an error whose members nest 100,000 levels deep, as `JSON.parse` reads them from the wire, on a
    /// thread with a 2 MiB stack: they are copied, compared, formatted and dropped without overflowing the stack.
    #[test]
    fn messages_and_errors_nested_100_000_levels_deep_compare_format_and_drop() {
        std::thread::Builder::new()
            .stack_size(2 * 1024 * 1024)
            .spawn(|| {
                let deep = format!("{}{}", "[".repeat(100_000), "]".repeat(100_000));
                let texts = [
                    format!(r#"{{"jsonrpc":"2.0","id":1,"method":"m","params":{{"x":{deep}}}}}"#),
                    format!(r#"{{"jsonrpc":"2.0","method":"m","params":{{"x":{deep}}}}}"#),
                    format!(r#"{{"jsonrpc":"2.0","id":1,"result":{{"x":{deep}}}}}"#),
                    format!(
                        r#"{{"jsonrpc":"2.0","id":1,"error":{{"code":1,"message":"no","data":{deep}}}}}"#
                    ),
                ];
                for text in texts {
                    let value = pi_js::json_parse(&text).unwrap();
                    let message = parse_json_rpc_message(&value).unwrap();
                    pi_js::drop_deep(value);
                    let copy = message.clone();
                    assert_eq!(copy, message);
                    assert!(format!("{message:?}").contains("[..]"));
                    if let JsonRpcMessage::Response(JsonRpcResponse::Error(response)) = &message {
                        let error = McpError::new(
                            response.error.code,
                            response.error.message.clone(),
                            response.error.data.as_deref().map(pi_js::depth::clone_value),
                        );
                        assert_eq!(error.clone(), error);
                        assert!(format!("{error:?}").contains("[..]"));
                    }
                }
            })
            .unwrap()
            .join()
            .unwrap();
    }

    #[test]
    fn normalizes_decimal_string_ids() {
        assert_eq!(
            normalize_own_request_id(JsonRpcId::from("12")),
            JsonRpcId::Number(12.0)
        );
        assert_eq!(
            normalize_own_request_id(JsonRpcId::from("012")),
            JsonRpcId::from("012")
        );
        assert_eq!(
            normalize_own_request_id(JsonRpcId::from("0")),
            JsonRpcId::Number(0.0)
        );
    }

    #[test]
    fn parses_messages_by_shape() {
        let request =
            parse_json_rpc_message(&json!({ "jsonrpc": "2.0", "id": 1, "method": "ping" }))
                .unwrap();
        assert!(matches!(request, JsonRpcMessage::Request(_)));
        assert_eq!(
            serde_json::to_value(&request).unwrap(),
            json!({ "jsonrpc": "2.0", "id": 1, "method": "ping" })
        );
        let error = parse_json_rpc_message(
            &json!({ "jsonrpc": "2.0", "id": "a", "error": { "code": -1, "message": "x" } }),
        );
        assert!(matches!(
            error,
            Ok(JsonRpcMessage::Response(JsonRpcResponse::Error(_)))
        ));
        assert_eq!(
            parse_json_rpc_message(&json!({ "jsonrpc": "2.0", "id": 1 }))
                .unwrap_err()
                .message,
            "Invalid JSON-RPC message"
        );
    }
}
