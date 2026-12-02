//! Port of packages/mcp/src/protocol/types.ts at upstream 0b251093e.
//!
//! Deviations:
//! - The interfaces are serde structs with upstream's field names; `Record<string, unknown>` is a
//!   `serde_json::Map`. Closed string unions are enums.
//! - `ServerCapabilities` keeps the JSON the server sent, which upstream casts unchecked (see its docs).
//! - The results the client returns as the server sent them, which upstream checks in part and casts
//!   (`Implementation`, `InitializeResult`, `ProgressNotification`, `Tool`, `Resource`, `ResourceTemplate`,
//!   `ReadResourceResult`), keep the server's JSON object with every member in its order (`json_object!`).
//!   Constructing one checks what upstream's client checks; the accessors read the other members leniently,
//!   `None` when a member does not have its declared type, and never drop one.
//! - `SupportedProtocolVersion` is `&'static str`, one of `SUPPORTED_PROTOCOL_VERSIONS`.

use indexmap::IndexMap;
use pi_js::DropDeep;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::protocol::content::{ContentAnnotations, ResourceContents};
use crate::protocol::jsonrpc::{JsonRpcId, is_json_rpc_id};

/// A wire object failed the checks of the type it was read as (see `json_object!`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("invalid {0}")]
pub struct InvalidObject(pub &'static str);

/// Defines a type that keeps a wire object as it was sent: `$check` decides which objects are one, as
/// upstream's checks before its casts do. Serializing writes the object back unchanged.
///
/// The object may nest as deep as `JSON.parse` reads, deeper than `Value`'s recursive clone, drop, comparison and
/// `Debug` fit on the stack, so the type copies it with `pi_js::depth::clone_object`, drops it with
/// `pi_js::drop_deep`, as does `try_from` an object that fails `$check`, compares it with `pi_js::depth::eq_object`
/// and formats it with `pi_js::depth::DebugObject`.
macro_rules! json_object {
    ($(#[$attr:meta])* $name:ident, $check:expr) => {
        $(#[$attr])*
        #[derive(serde::Serialize, serde::Deserialize)]
        #[serde(
            try_from = "serde_json::Map<String, serde_json::Value>",
            into = "serde_json::Map<String, serde_json::Value>"
        )]
        pub struct $name(serde_json::Map<String, serde_json::Value>);

        impl $name {
            /// The object as it was sent.
            pub fn as_json(&self) -> &serde_json::Map<String, serde_json::Value> {
                &self.0
            }

            pub fn into_json(mut self) -> serde_json::Map<String, serde_json::Value> {
                std::mem::take(&mut self.0)
            }
        }

        impl Clone for $name {
            fn clone(&self) -> $name {
                $name(pi_js::depth::clone_object(&self.0))
            }
        }

        impl PartialEq for $name {
            fn eq(&self, other: &$name) -> bool {
                pi_js::depth::eq_object(&self.0, &other.0)
            }
        }

        impl std::fmt::Debug for $name {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.debug_tuple(stringify!($name))
                    .field(&pi_js::depth::DebugObject(&self.0))
                    .finish()
            }
        }

        impl Drop for $name {
            fn drop(&mut self) {
                pi_js::drop_deep(serde_json::Value::Object(std::mem::take(&mut self.0)));
            }
        }

        impl TryFrom<serde_json::Map<String, serde_json::Value>> for $name {
            type Error = $crate::protocol::types::InvalidObject;

            fn try_from(
                mut object: serde_json::Map<String, serde_json::Value>,
            ) -> Result<$name, $crate::protocol::types::InvalidObject> {
                let check: fn(&mut serde_json::Map<String, serde_json::Value>) -> bool = $check;
                if check(&mut object) {
                    Ok($name(object))
                } else {
                    pi_js::drop_deep(serde_json::Value::Object(object));
                    Err($crate::protocol::types::InvalidObject(stringify!($name)))
                }
            }
        }

        impl TryFrom<serde_json::Value> for $name {
            type Error = $crate::protocol::types::InvalidObject;

            fn try_from(
                value: serde_json::Value,
            ) -> Result<$name, $crate::protocol::types::InvalidObject> {
                match value {
                    serde_json::Value::Object(object) => $name::try_from(object),
                    other => {
                        pi_js::drop_deep(other);
                        Err($crate::protocol::types::InvalidObject(stringify!($name)))
                    }
                }
            }
        }

        impl From<$name> for serde_json::Map<String, serde_json::Value> {
            fn from(value: $name) -> serde_json::Map<String, serde_json::Value> {
                value.into_json()
            }
        }

        impl From<$name> for serde_json::Value {
            fn from(value: $name) -> serde_json::Value {
                serde_json::Value::Object(value.into_json())
            }
        }
    };
}
pub(crate) use json_object;

/// The member as a string, `None` when it is missing or another type.
pub(crate) fn str_member<'a>(object: &'a Map<String, Value>, key: &str) -> Option<&'a str> {
    object.get(key).and_then(Value::as_str)
}

pub(crate) fn f64_member(object: &Map<String, Value>, key: &str) -> Option<f64> {
    object.get(key).and_then(Value::as_f64)
}

pub(crate) fn bool_member(object: &Map<String, Value>, key: &str) -> Option<bool> {
    object.get(key).and_then(Value::as_bool)
}

pub(crate) fn object_member<'a>(
    object: &'a Map<String, Value>,
    key: &str,
) -> Option<&'a Map<String, Value>> {
    object.get(key).and_then(Value::as_object)
}

/// Whether JavaScript treats the value as true in a condition: not `false`, `null`, `0`, `NaN` or `""`.
pub fn js_truthy(value: &Value) -> bool {
    match value {
        Value::Null => false,
        Value::Bool(flag) => *flag,
        Value::Number(number) => number.as_f64().is_some_and(|number| number != 0.0),
        Value::String(text) => !text.is_empty(),
        Value::Array(_) | Value::Object(_) => true,
    }
}

/// `typeof value === "string"` for a member, or the member is missing.
fn is_optional_string(object: &Map<String, Value>, key: &str) -> bool {
    object.get(key).is_none_or(Value::is_string)
}

pub const LATEST_PROTOCOL_VERSION: &str = "2025-11-25";
/// Versions the client accepts from a server. Servers that do not support the requested version answer
/// with their own latest one, so older versions stay accepted for servers built on older SDKs.
pub const SUPPORTED_PROTOCOL_VERSIONS: [&str; 4] = [
    LATEST_PROTOCOL_VERSION,
    "2025-06-18",
    "2025-03-26",
    "2024-11-05",
];
pub type SupportedProtocolVersion = &'static str;

/// The stateless protocol revision: no `initialize` handshake and no session; every request carries the
/// protocol version and the client's info and capabilities in `_meta`.
pub const STATELESS_PROTOCOL_VERSION: &str = "2026-07-28";

/// How a client picks the protocol. `auto`: `initialize` first, as servers of every earlier revision
/// expect; only when the server rejects it, `server/discover` for the stateless revision. A version
/// (`2026-07-28`) speaks only that revision.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum McpProtocolMode {
    #[default]
    #[serde(rename = "auto")]
    Auto,
    #[serde(rename = "2026-07-28")]
    Stateless,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum LoggingLevel {
    Debug,
    Info,
    Notice,
    Warning,
    Error,
    Critical,
    Alert,
    Emergency,
}

json_object!(
    /// `{ name: string; version: string; title?: string }`: the client's, or the server's as it sent it.
    Implementation,
    |object| str_member(object, "name").is_some() && str_member(object, "version").is_some()
);

impl Implementation {
    pub fn new(
        name: impl Into<String>,
        version: impl Into<String>,
        title: Option<String>,
    ) -> Implementation {
        let mut object = Map::new();
        object.insert("name".to_string(), Value::String(name.into()));
        object.insert("version".to_string(), Value::String(version.into()));
        if let Some(title) = title {
            object.insert("title".to_string(), Value::String(title));
        }
        Implementation(object)
    }

    pub fn name(&self) -> &str {
        str_member(&self.0, "name").unwrap_or_default()
    }

    pub fn version(&self) -> &str {
        str_member(&self.0, "version").unwrap_or_default()
    }

    pub fn title(&self) -> Option<&str> {
        str_member(&self.0, "title")
    }
}

/// `{ name: "", version: "" }`, what upstream reports for a stateless server that does not name itself.
impl Default for Implementation {
    fn default() -> Implementation {
        Implementation::new("", "", None)
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Root {
    pub uri: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
}

/// `{ listChanged?: boolean }`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ListChangedCapability {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub list_changed: Option<bool>,
}

/// `{ subscribe?: boolean; listChanged?: boolean }`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ResourcesCapability {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subscribe: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub list_changed: Option<bool>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct ClientCapabilities {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub experimental: Option<Map<String, Value>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub extensions: Option<IndexMap<String, Map<String, Value>>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub roots: Option<ListChangedCapability>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sampling: Option<Map<String, Value>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub elicitation: Option<Map<String, Value>>,
}

/// What a server offers, as the server sent it. Upstream checks only that it is an object and casts it, so the
/// members keep whatever JSON they have; the accessors name upstream's fields: `experimental`, `extensions`,
/// `logging`, `prompts` (`{ listChanged?: boolean }`), `resources` (`{ subscribe?: boolean; listChanged?:
/// boolean }`), `tools` (`{ listChanged?: boolean }`) and `completions`.
///
/// The object may nest as deep as `JSON.parse` reads, so it is held in a `DropDeep`, which drops, copies, compares
/// and formats it without recursion.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ServerCapabilities(pub DropDeep<Map<String, Value>>);

impl ServerCapabilities {
    pub fn experimental(&self) -> Option<&Value> {
        self.0.get("experimental")
    }

    pub fn extensions(&self) -> Option<&Value> {
        self.0.get("extensions")
    }

    pub fn logging(&self) -> Option<&Value> {
        self.0.get("logging")
    }

    pub fn prompts(&self) -> Option<&Value> {
        self.0.get("prompts")
    }

    pub fn resources(&self) -> Option<&Value> {
        self.0.get("resources")
    }

    pub fn tools(&self) -> Option<&Value> {
        self.0.get("tools")
    }

    pub fn completions(&self) -> Option<&Value> {
        self.0.get("completions")
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InitializeParams {
    pub protocol_version: String,
    pub capabilities: ClientCapabilities,
    pub client_info: Implementation,
}

json_object!(
    /// The `initialize` result as the server sent it, which `validateInitializeResult` checks.
    InitializeResult,
    |object| {
        str_member(object, "protocolVersion").is_some()
            && object_member(object, "capabilities").is_some()
            && object.get("serverInfo").is_some_and(|info| {
                Implementation::try_from(pi_js::depth::clone_value(info)).is_ok()
            })
            && is_optional_string(object, "instructions")
    }
);

impl InitializeResult {
    /// The result `connect` builds for a server on the stateless revision.
    pub fn new(
        protocol_version: impl Into<String>,
        capabilities: ServerCapabilities,
        server_info: Implementation,
        instructions: Option<String>,
    ) -> InitializeResult {
        let mut object = Map::new();
        object.insert(
            "protocolVersion".to_string(),
            Value::String(protocol_version.into()),
        );
        object.insert(
            "capabilities".to_string(),
            Value::Object(capabilities.0.into_inner()),
        );
        object.insert("serverInfo".to_string(), server_info.into());
        if let Some(instructions) = instructions {
            object.insert("instructions".to_string(), Value::String(instructions));
        }
        InitializeResult(object)
    }

    pub fn protocol_version(&self) -> &str {
        str_member(&self.0, "protocolVersion").unwrap_or_default()
    }

    pub fn capabilities(&self) -> ServerCapabilities {
        ServerCapabilities(DropDeep(
            object_member(&self.0, "capabilities")
                .map(pi_js::depth::clone_object)
                .unwrap_or_default(),
        ))
    }

    pub fn server_info(&self) -> Implementation {
        self.0
            .get("serverInfo")
            .and_then(|info| Implementation::try_from(pi_js::depth::clone_value(info)).ok())
            .unwrap_or_default()
    }

    pub fn instructions(&self) -> Option<&str> {
        str_member(&self.0, "instructions")
    }

    pub fn meta(&self) -> Option<&Map<String, Value>> {
        object_member(&self.0, "_meta")
    }
}

/// The answer to `server/discover` (MCP 2026-07-28).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiscoverResult {
    pub supported_versions: Vec<String>,
    pub capabilities: ServerCapabilities,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instructions: Option<String>,
    /// Unchecked, as upstream leaves it.
    #[serde(rename = "_meta", default, skip_serializing_if = "Option::is_none")]
    pub meta: Option<DropDeep>,
}

/// Notification types a `subscriptions/listen` stream delivers (MCP 2026-07-28).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SubscriptionFilter {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tools_list_changed: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prompts_list_changed: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resources_list_changed: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resource_subscriptions: Option<Vec<String>>,
}

/// A request the server needs answered before it can complete a request (MCP 2026-07-28).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct InputRequest {
    pub method: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub params: Option<DropDeep<Map<String, Value>>>,
}

json_object!(
    /// The params of `notifications/progress` as the server sent them, which `handleProgress` checks.
    ProgressNotification,
    |object| {
        object.get("progressToken").is_some_and(is_json_rpc_id)
            && object.get("progress").is_some_and(Value::is_number)
    }
);

impl ProgressNotification {
    pub fn progress_token(&self) -> JsonRpcId {
        self.0
            .get("progressToken")
            .and_then(JsonRpcId::from_value)
            .unwrap_or(JsonRpcId::Number(0.0))
    }

    pub fn progress(&self) -> f64 {
        f64_member(&self.0, "progress").unwrap_or_default()
    }

    pub fn total(&self) -> Option<f64> {
        f64_member(&self.0, "total")
    }

    pub fn message(&self) -> Option<&str> {
        str_member(&self.0, "message")
    }

    pub fn meta(&self) -> Option<&Map<String, Value>> {
        object_member(&self.0, "_meta")
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CancelledNotification {
    pub request_id: JsonRpcId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

/// A typed view of a tool's `annotations`; [`Tool::annotations`] reads it member by member.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ToolAnnotations {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub read_only_hint: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub destructive_hint: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idempotent_hint: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub open_world_hint: Option<bool>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ToolTaskSupport {
    Forbidden,
    Optional,
    Required,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ToolExecution {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_support: Option<ToolTaskSupport>,
}

impl ToolAnnotations {
    /// Each member that has its declared type; the others are `None`.
    pub fn read(object: &Map<String, Value>) -> ToolAnnotations {
        ToolAnnotations {
            title: str_member(object, "title").map(str::to_string),
            read_only_hint: bool_member(object, "readOnlyHint"),
            destructive_hint: bool_member(object, "destructiveHint"),
            idempotent_hint: bool_member(object, "idempotentHint"),
            open_world_hint: bool_member(object, "openWorldHint"),
        }
    }
}

impl ToolExecution {
    /// `taskSupport` when it is one of the known values, else `None`.
    pub fn read(object: &Map<String, Value>) -> ToolExecution {
        ToolExecution {
            task_support: object
                .get("taskSupport")
                .and_then(|value| pi_js::from_value(pi_js::depth::clone_value(value)).ok()),
        }
    }
}

json_object!(
    /// A tool as the server listed it; `isTool` checks `name` and `inputSchema`.
    Tool,
    |object| str_member(object, "name").is_some() && object_member(object, "inputSchema").is_some()
);

impl Tool {
    pub fn name(&self) -> &str {
        str_member(&self.0, "name").unwrap_or_default()
    }

    pub fn title(&self) -> Option<&str> {
        str_member(&self.0, "title")
    }

    pub fn description(&self) -> Option<&str> {
        str_member(&self.0, "description")
    }

    pub fn input_schema(&self) -> &Map<String, Value> {
        static EMPTY: std::sync::OnceLock<Map<String, Value>> = std::sync::OnceLock::new();
        object_member(&self.0, "inputSchema").unwrap_or_else(|| EMPTY.get_or_init(Map::new))
    }

    pub fn output_schema(&self) -> Option<&Map<String, Value>> {
        object_member(&self.0, "outputSchema")
    }

    /// The annotations when they are an object, each member read on its own.
    pub fn annotations(&self) -> Option<ToolAnnotations> {
        object_member(&self.0, "annotations").map(ToolAnnotations::read)
    }

    pub fn execution(&self) -> Option<ToolExecution> {
        object_member(&self.0, "execution").map(ToolExecution::read)
    }

    pub fn meta(&self) -> Option<&Map<String, Value>> {
        object_member(&self.0, "_meta")
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ListToolsResult {
    pub tools: Vec<Tool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
    #[serde(rename = "_meta", default, skip_serializing_if = "Option::is_none")]
    pub meta: Option<DropDeep<Map<String, Value>>>,
}

json_object!(
    /// A resource a server lists in `resources/list`, with `name` filled in from `uri` when it was missing
    /// (`toResource`).
    Resource,
    |object| {
        if str_member(object, "uri").is_none() || !is_optional_string(object, "name") {
            return false;
        }
        if !object.contains_key("name")
            && let Some(uri) = object.get("uri").cloned()
        {
            object.insert("name".to_string(), uri);
        }
        true
    }
);

impl Resource {
    pub fn uri(&self) -> &str {
        str_member(&self.0, "uri").unwrap_or_default()
    }

    pub fn name(&self) -> &str {
        str_member(&self.0, "name").unwrap_or_default()
    }

    pub fn title(&self) -> Option<&str> {
        str_member(&self.0, "title")
    }

    pub fn description(&self) -> Option<&str> {
        str_member(&self.0, "description")
    }

    pub fn mime_type(&self) -> Option<&str> {
        str_member(&self.0, "mimeType")
    }

    pub fn size(&self) -> Option<f64> {
        f64_member(&self.0, "size")
    }

    pub fn annotations(&self) -> Option<ContentAnnotations> {
        object_member(&self.0, "annotations").map(ContentAnnotations::read)
    }

    pub fn meta(&self) -> Option<&Map<String, Value>> {
        object_member(&self.0, "_meta")
    }
}

json_object!(
    /// A family of resources, addressed by an RFC 6570 URI template, from `resources/templates/list`, with
    /// `name` filled in from `uriTemplate` when it was missing (`toResourceTemplate`).
    ResourceTemplate,
    |object| {
        if str_member(object, "uriTemplate").is_none() || !is_optional_string(object, "name") {
            return false;
        }
        if !object.contains_key("name")
            && let Some(uri_template) = object.get("uriTemplate").cloned()
        {
            object.insert("name".to_string(), uri_template);
        }
        true
    }
);

impl ResourceTemplate {
    pub fn uri_template(&self) -> &str {
        str_member(&self.0, "uriTemplate").unwrap_or_default()
    }

    pub fn name(&self) -> &str {
        str_member(&self.0, "name").unwrap_or_default()
    }

    pub fn title(&self) -> Option<&str> {
        str_member(&self.0, "title")
    }

    pub fn description(&self) -> Option<&str> {
        str_member(&self.0, "description")
    }

    pub fn mime_type(&self) -> Option<&str> {
        str_member(&self.0, "mimeType")
    }

    pub fn annotations(&self) -> Option<ContentAnnotations> {
        object_member(&self.0, "annotations").map(ContentAnnotations::read)
    }

    pub fn meta(&self) -> Option<&Map<String, Value>> {
        object_member(&self.0, "_meta")
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ListResourcesResult {
    pub resources: Vec<Resource>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
    #[serde(rename = "_meta", default, skip_serializing_if = "Option::is_none")]
    pub meta: Option<DropDeep<Map<String, Value>>>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ListResourceTemplatesResult {
    pub resource_templates: Vec<ResourceTemplate>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
    #[serde(rename = "_meta", default, skip_serializing_if = "Option::is_none")]
    pub meta: Option<DropDeep<Map<String, Value>>>,
}

json_object!(
    /// A `resources/read` result as the server sent it; `validateReadResourceResult` checks that every
    /// entry of `contents` has a string `uri` and a string `text` or `blob`.
    ReadResourceResult,
    |object| {
        object
            .get("contents")
            .and_then(Value::as_array)
            .is_some_and(|contents| {
                contents.iter().all(|contents| {
                    contents.as_object().is_some_and(|contents| {
                        str_member(contents, "uri").is_some()
                            && (str_member(contents, "text").is_some()
                                || str_member(contents, "blob").is_some())
                    })
                })
            })
    }
);

impl ReadResourceResult {
    /// Each entry of `contents` read as a text or a blob resource (see [`ResourceContents::read`]).
    pub fn contents(&self) -> Vec<ResourceContents> {
        self.0
            .get("contents")
            .and_then(Value::as_array)
            .map(|contents| {
                contents
                    .iter()
                    .filter_map(Value::as_object)
                    .filter_map(ResourceContents::read)
                    .collect()
            })
            .unwrap_or_default()
    }

    pub fn meta(&self) -> Option<&Map<String, Value>> {
        object_member(&self.0, "_meta")
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::{McpProtocolMode, Tool};

    #[test]
    fn reads_tools_and_modes_from_wire_json() {
        let tool: Tool =
            pi_js::from_value(json!({ "name": "t", "inputSchema": { "type": "object" } })).unwrap();
        assert_eq!(tool.name(), "t");
        assert_eq!(
            serde_json::to_value(&tool).unwrap(),
            json!({ "name": "t", "inputSchema": { "type": "object" } })
        );
        let mode: McpProtocolMode = pi_js::from_value(json!("2026-07-28")).unwrap();
        assert_eq!(mode, McpProtocolMode::Stateless);
    }
}
