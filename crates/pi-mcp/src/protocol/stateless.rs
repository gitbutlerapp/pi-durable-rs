//! Port of packages/mcp/src/protocol/stateless.ts at upstream 0b251093e.
//!
//! Wire rules of the stateless MCP revision (2026-07-28): request metadata, result types, and the
//! `server/discover` result.
//!
//! Deviations:
//! - Functions that throw return `Result<_, McpError>`.
//! - `validateDiscoverResult` returns `ValidatedDiscoverResult`. Upstream casts the checked object to
//!   `DiscoverResult`; Rust builds it from the members upstream checks and keeps the unchecked ones (`capabilities`
//!   members, `_meta`) as the JSON they are, so it accepts every result upstream accepts.
//! - `subscriptionIdOf` returns `None` for `undefined`.

use indexmap::IndexMap;
use serde_json::{Map, Value};

use crate::protocol::jsonrpc::{JSON_RPC_ERROR_CODES, McpError, is_object, js_string};
use crate::protocol::types::{
    ClientCapabilities, DiscoverResult, Implementation, InputRequest, LoggingLevel,
    ServerCapabilities, SubscriptionFilter,
};

/// Error code of a request whose `Mcp-*` headers do not match its body (MCP 2026-07-28).
pub const HEADER_MISMATCH_ERROR_CODE: i64 = -32020;

/// Error codes MCP 2026-07-28 reserves: header mismatch, missing required client capability, and
/// unsupported protocol version. Only servers of that revision send them.
pub const STATELESS_ERROR_CODES: [i64; 3] = [HEADER_MISMATCH_ERROR_CODE, -32021, -32022];

/// What every stateless request declares about the client in its `_meta`.
#[derive(Clone, Debug, PartialEq)]
pub struct StatelessRequestMeta {
    /// `STATELESS_PROTOCOL_VERSION`.
    pub protocol_version: String,
    pub client_info: Implementation,
    pub client_capabilities: ClientCapabilities,
    pub log_level: Option<LoggingLevel>,
}

/// `params` with the stateless request metadata added to its `_meta`, keeping the `_meta` keys it has.
pub fn with_stateless_meta(
    params: Option<&Map<String, Value>>,
    meta: &StatelessRequestMeta,
) -> Map<String, Value> {
    let mut result = params.cloned().unwrap_or_default();
    let mut request_meta = params
        .and_then(|params| params.get("_meta"))
        .and_then(is_object)
        .cloned()
        .unwrap_or_default();
    request_meta.insert(
        "io.modelcontextprotocol/protocolVersion".to_string(),
        Value::String(meta.protocol_version.clone()),
    );
    request_meta.insert(
        "io.modelcontextprotocol/clientInfo".to_string(),
        to_value(&meta.client_info),
    );
    request_meta.insert(
        "io.modelcontextprotocol/clientCapabilities".to_string(),
        to_value(&meta.client_capabilities),
    );
    if let Some(log_level) = meta.log_level {
        request_meta.insert(
            "io.modelcontextprotocol/logLevel".to_string(),
            to_value(&log_level),
        );
    }
    result.insert("_meta".to_string(), Value::Object(request_meta));
    result
}

fn to_value(value: &impl serde::Serialize) -> Value {
    // These types serialize to JSON without fail: string keys, no non-finite numbers.
    serde_json::to_value(value).unwrap_or(Value::Null)
}

/// A result of a stateless request, by `resultType`. The results are the server's, which nest as deep as
/// `JSON.parse` reads, so they are held in a `DropDeep`.
#[derive(Clone, Debug, PartialEq)]
pub enum StatelessResult {
    Complete {
        result: pi_js::DropDeep,
    },
    InputRequired {
        input_requests: IndexMap<String, InputRequest>,
        request_state: Option<String>,
    },
    /// A result type an MCP extension defines (`upload_required`, say); the whole result, unchecked.
    Extension {
        result_type: String,
        result: pi_js::DropDeep<Map<String, Value>>,
    },
}

/// Read the `resultType` of a stateless result (wire input). A result without one is complete; other
/// result types than the base protocol's are left to the caller, which knows the extensions it supports.
pub fn read_stateless_result(method: &str, value: &Value) -> Result<StatelessResult, McpError> {
    let Some(object) = is_object(value) else {
        return Err(invalid(format!("Invalid MCP {method} result")));
    };
    let result_type = object.get("resultType");
    let input_requests = object.get("inputRequests");
    let request_state = object.get("requestState");
    let result_type = match result_type {
        None => {
            return Ok(StatelessResult::Complete {
                result: pi_js::DropDeep(pi_js::depth::clone_value(value)),
            });
        }
        Some(Value::String(result_type)) if result_type == "complete" => {
            return Ok(StatelessResult::Complete {
                result: pi_js::DropDeep(pi_js::depth::clone_value(value)),
            });
        }
        Some(Value::String(result_type)) => result_type,
        Some(other) => {
            return Err(invalid(format!(
                "Unsupported MCP {method} result type: {}",
                js_string(other)
            )));
        }
    };
    if result_type != "input_required" {
        return Ok(StatelessResult::Extension {
            result_type: result_type.clone(),
            result: pi_js::DropDeep(pi_js::depth::clone_object(object)),
        });
    }
    let input_requests = match input_requests {
        None => None,
        Some(input_requests) => match read_input_requests(input_requests) {
            Some(input_requests) => Some(input_requests),
            None => {
                return Err(invalid(format!(
                    "Invalid input requests in MCP {method} result"
                )));
            }
        },
    };
    let request_state = match request_state {
        None => None,
        Some(Value::String(request_state)) => Some(request_state.clone()),
        Some(_) => {
            return Err(invalid(format!(
                "Invalid request state in MCP {method} result"
            )));
        }
    };
    if input_requests.is_none() && request_state.is_none() {
        return Err(invalid(format!(
            "MCP {method} result requires input but names neither input requests nor request state"
        )));
    }
    Ok(StatelessResult::InputRequired {
        input_requests: input_requests.unwrap_or_default(),
        request_state,
    })
}

/// The input requests, when `value` is a record of them (upstream's `isInputRequests`).
fn read_input_requests(value: &Value) -> Option<IndexMap<String, InputRequest>> {
    let mut requests = IndexMap::new();
    for (key, request) in is_object(value)? {
        let request = is_object(request)?;
        let method = request.get("method")?.as_str()?.to_string();
        let params = match request.get("params") {
            None => None,
            Some(params) => Some(pi_js::DropDeep(pi_js::depth::clone_object(is_object(
                params,
            )?))),
        };
        requests.insert(key.clone(), InputRequest { method, params });
    }
    Some(requests)
}

/// A validated `server/discover` result, with the server's name and version from its `_meta`.
#[derive(Clone, Debug, PartialEq)]
pub struct ValidatedDiscoverResult {
    pub result: DiscoverResult,
    pub server_info: Option<Implementation>,
}

/// Validate a `server/discover` result (wire input), with the server's name and version from its `_meta`.
pub fn validate_discover_result(value: &Value) -> Result<ValidatedDiscoverResult, McpError> {
    let invalid_result = || invalid("Invalid MCP server/discover result".to_string());
    let Some(object) = is_object(value) else {
        return Err(invalid_result());
    };
    let versions = object
        .get("supportedVersions")
        .and_then(Value::as_array)
        .and_then(|versions| {
            versions
                .iter()
                .map(|version| version.as_str().map(str::to_string))
                .collect::<Option<Vec<String>>>()
        });
    let capabilities = object.get("capabilities").and_then(is_object);
    let instructions = match object.get("instructions") {
        None => Some(None),
        Some(Value::String(instructions)) => Some(Some(instructions.clone())),
        Some(_) => None,
    };
    let (Some(supported_versions), Some(capabilities), Some(instructions)) =
        (versions, capabilities, instructions)
    else {
        return Err(invalid_result());
    };
    let result = DiscoverResult {
        supported_versions,
        capabilities: ServerCapabilities(pi_js::DropDeep(pi_js::depth::clone_object(capabilities))),
        instructions,
        meta: object
            .get("_meta")
            .map(|meta| pi_js::DropDeep(pi_js::depth::clone_value(meta))),
    };
    // Servers SHOULD name themselves, but need not.
    let info = object
        .get("_meta")
        .and_then(is_object)
        .and_then(|meta| meta.get("io.modelcontextprotocol/serverInfo"))
        .and_then(is_object);
    let Some(info) = info else {
        return Ok(ValidatedDiscoverResult {
            result,
            server_info: None,
        });
    };
    let (Some(Value::String(name)), Some(Value::String(version))) =
        (info.get("name"), info.get("version"))
    else {
        return Ok(ValidatedDiscoverResult {
            result,
            server_info: None,
        });
    };
    let server_info = Implementation::new(
        name.clone(),
        version.clone(),
        info.get("title")
            .and_then(Value::as_str)
            .map(str::to_string),
    );
    Ok(ValidatedDiscoverResult {
        result,
        server_info: Some(server_info),
    })
}

/// The subscription a notification belongs to (`_meta`), by the id of its `subscriptions/listen` request.
pub fn subscription_id_of(params: Option<&Value>) -> Option<&Value> {
    params
        .and_then(is_object)
        .and_then(|params| params.get("_meta"))
        .and_then(is_object)
        .and_then(|meta| meta.get("io.modelcontextprotocol/subscriptionId"))
}

/// The notification types a `notifications/subscriptions/acknowledged` agrees to (wire input); others are left out.
pub fn read_subscription_filter(params: Option<&Value>) -> SubscriptionFilter {
    let Some(value) = params
        .and_then(is_object)
        .and_then(|params| params.get("notifications"))
        .and_then(is_object)
    else {
        return SubscriptionFilter::default();
    };
    let flag = |key: &str| value.get(key).and_then(Value::as_bool);
    let uris = value
        .get("resourceSubscriptions")
        .and_then(Value::as_array)
        .and_then(|uris| {
            uris.iter()
                .map(|uri| uri.as_str().map(str::to_string))
                .collect::<Option<Vec<String>>>()
        });
    SubscriptionFilter {
        tools_list_changed: flag("toolsListChanged"),
        prompts_list_changed: flag("promptsListChanged"),
        resources_list_changed: flag("resourcesListChanged"),
        resource_subscriptions: uris,
    }
}

fn invalid(message: String) -> McpError {
    McpError::new(JSON_RPC_ERROR_CODES.invalid_request, message, None)
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::{
        StatelessRequestMeta, StatelessResult, read_stateless_result, with_stateless_meta,
    };
    use crate::protocol::types::{ClientCapabilities, Implementation, STATELESS_PROTOCOL_VERSION};

    #[test]
    fn adds_meta_and_reads_result_types() {
        let meta = StatelessRequestMeta {
            protocol_version: STATELESS_PROTOCOL_VERSION.to_string(),
            client_info: Implementation::new("pi", "1", None),
            client_capabilities: ClientCapabilities::default(),
            log_level: None,
        };
        let params = json!({ "name": "t", "_meta": { "progressToken": 1 } });
        let params = with_stateless_meta(params.as_object(), &meta);
        assert_eq!(
            serde_json::Value::Object(params),
            json!({ "name": "t", "_meta": {
                "progressToken": 1,
                "io.modelcontextprotocol/protocolVersion": "2026-07-28",
                "io.modelcontextprotocol/clientInfo": { "name": "pi", "version": "1" },
                "io.modelcontextprotocol/clientCapabilities": {},
            } })
        );
        assert!(matches!(
            read_stateless_result("tools/call", &json!({ "content": [] })),
            Ok(StatelessResult::Complete { .. })
        ));
        assert_eq!(
            read_stateless_result("tools/call", &json!({ "resultType": 5 }))
                .unwrap_err()
                .message,
            "Unsupported MCP tools/call result type: 5"
        );
        assert_eq!(
            read_stateless_result("tools/call", &json!({ "resultType": "input_required" }))
                .unwrap_err()
                .message,
            "MCP tools/call result requires input but names neither input requests nor request state"
        );
    }
}
