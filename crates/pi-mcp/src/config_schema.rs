//! Port of packages/mcp/src/config-schema.ts at upstream 0b251093e.
//!
//! The shared `mcpServers` shape as a JSON Schema (pi-schema builders): the source of this package's
//! configuration types (`Static`), and the parts an application composes into a published schema for
//! its own config file, as pi does for `mcp.json`.
//!
//! `validate_mcp_server_config` in `config.rs` stays the trust boundary: it keeps unknown fields for the
//! application and enforces the cross-field rules a schema cannot express (transport selection, port
//! agreement, `cimd` restrictions). The assembled entry schemas are closed, which published schemas
//! want so editors flag mistyped keys; an application that adds fields of its own appends the
//! property lists to its own objects.
//!
//! Deviations:
//! - The property maps and schemas are `LazyLock` statics built with pi-schema's builders; their JSON equals
//!   upstream's. A property map is a `Properties` list in upstream's key order.
//! - The `Static` types are structs written out after the schemas. They also carry upstream's
//!   `& Record<string, unknown>` from `config.ts`: the fields the schemas do not name, in `extra`, which the
//!   validator keeps for the application. Closed string unions are enums.
//! - Numbers are `f64` and serialize as JSON integers when they have no fraction, as JavaScript writes them.

use std::sync::LazyLock;

use indexmap::IndexMap;
use pi_schema::builders::{
    Properties, Property, Schema, arr, bool, int, lit, map, num, obj, opt, str, union,
};
use serde::{Deserialize, Serialize, Serializer};
use serde_json::{Map, Value, json};

use crate::protocol::jsonrpc::number_value;
use crate::protocol::types::{McpProtocolMode, STATELESS_PROTOCOL_VERSION};

const LOOPBACK_URL: &str = "(localhost|127\\.0\\.0\\.1|\\[::1\\])";

fn property(name: &str, property: impl Into<Property>) -> (String, Property) {
    (name.to_string(), property.into())
}

/// Fields every server entry may have.
pub static MCP_SERVER_BASE_PROPERTIES: LazyLock<Properties> = LazyLock::new(|| {
    Vec::from([
        property("description", opt(str().description("What the server offers, in a sentence."))),
        property(
            "enabled",
            opt(bool().description("Set to false to keep the entry without connecting.").default(true)),
        ),
        property("timeout", opt(num().exclusive_minimum(0.0).description("Per-request timeout in seconds."))),
        property(
            "protocol",
            opt(union([
                lit("auto")
                    .description("initialize, and the stateless revision only for servers that reject it (default).")
                    .into(),
                lit(STATELESS_PROTOCOL_VERSION)
                    .description("Only the stateless revision, also for servers that speak both.")
                    .into(),
            ])
            .description("MCP protocol revision to use.")
            .default(json!("auto"))),
        ),
    ])
});

/// OAuth client settings for servers that do not support dynamic client registration.
pub static MCP_OAUTH_PROPERTIES: LazyLock<Properties> = LazyLock::new(|| {
    Vec::from([
        property(
            "clientId",
            opt(str().description(concat!(
                "Pre-registered client id. Without it, the application registers a client with the authorization ",
                "server."
            ))),
        ),
        property(
            "clientSecret",
            opt(str().description("As configured; the application decides whether it may reference variables.")),
        ),
        property(
            "callbackPort",
            opt(int().minimum(1.0).maximum(65535.0).description(concat!(
                "Port of the loopback callback server, for clients registered with a fixed redirect URI. Without ",
                "callbackUrl, the redirect URI is http://127.0.0.1:<port>/callback."
            ))),
        ),
        property(
            "callbackUrl",
            opt(str().pattern(format!("^http://{LOOPBACK_URL}(:[0-9]+)?(/[^?#]*)?$")).description(concat!(
                "Redirect URI registered for clientId: an http URI on localhost, 127.0.0.1, or [::1] without ",
                "query or fragment. Without a port, the callback server listens on callbackPort or a free port, ",
                "which is added to the URI; when both name a port, they must match."
            ))),
        ),
        property(
            "scope",
            opt(str().description("Scopes to request, separated by spaces. Default: the scopes the server advertises.")),
        ),
        property(
            "clientName",
            opt(str()
                .pattern("\\S")
                .description("client_name sent with dynamic client registration. Default: the application's name.")),
        ),
        property(
            "clientRegistration",
            opt(union([
                lit("auto")
                    .description(concat!(
                        "The application's Client ID Metadata Document when the authorization server supports them ",
                        "for public clients, otherwise dynamic client registration (default)."
                    ))
                    .into(),
                lit("dcr").description("Always dynamic client registration.").into(),
                lit("cimd")
                    .description(concat!(
                        "Always the Client ID Metadata Document; sign-in fails without support. Cannot be combined ",
                        "with clientId or clientName."
                    ))
                    .into(),
            ])
            .description("How the application identifies itself without clientId.")),
        ),
        property(
            "authServerMetadataUrl",
            opt(str().pattern(format!("^(https://\\S|http://{LOOPBACK_URL}([:/]|$))")).description(concat!(
                "Authorization server metadata document (RFC 8414 or OpenID Connect discovery) to use instead of ",
                "discovery through the server, for servers that advertise a wrong authorization server or none. ",
                "The document is trusted as configured. Must use https, except on loopback hosts."
            ))),
        ),
    ])
});

pub static MCP_OAUTH_SCHEMA: LazyLock<Schema<McpOAuthConfig>> = LazyLock::new(|| {
    obj(MCP_OAUTH_PROPERTIES.clone())
        .description(
            "OAuth client settings for servers that do not support dynamic client registration.",
        )
        .typed()
});

/// Fields of a server started as a local program that speaks MCP over stdin and stdout.
pub static MCP_STDIO_SERVER_PROPERTIES: LazyLock<Properties> = LazyLock::new(|| {
    Vec::from([
        property("type", opt(lit("stdio"))),
        property("command", str().description("One executable, not a shell command string; its arguments go in args.")),
        property("args", opt(arr(str()).description("Arguments passed to command."))),
        property(
            "env",
            opt(map(str()).description(concat!(
                "Added to the environment. The application decides whether values may reference variables ",
                "(${NAME})."
            ))),
        ),
        property("cwd", opt(str().description("The application decides what relative paths resolve against."))),
    ])
});

/// Fields of a server reached over Streamable HTTP.
pub static MCP_HTTP_SERVER_PROPERTIES: LazyLock<Properties> = LazyLock::new(|| {
    Vec::from([
        property("type", opt(union([lit("http").into(), lit("streamable-http").into()]))),
        property(
            "url",
            str()
                .pattern("^https?://\\S")
                .description("Streamable HTTP endpoint. The legacy SSE transport is not supported."),
        ),
        property(
            "headers",
            opt(map(str())
                .description("Sent with every request. The application decides whether values may reference variables.")),
        ),
        property("oauth", opt(MCP_OAUTH_SCHEMA.clone())),
    ])
});

pub static MCP_STDIO_SERVER_SCHEMA: LazyLock<Schema<McpStdioServerConfig>> = LazyLock::new(|| {
    obj(MCP_STDIO_SERVER_PROPERTIES
        .iter()
        .chain(MCP_SERVER_BASE_PROPERTIES.iter())
        .cloned())
    .description("A server started as a local program that speaks MCP over stdin and stdout.")
    .typed()
});

pub static MCP_HTTP_SERVER_SCHEMA: LazyLock<Schema<McpHttpServerConfig>> = LazyLock::new(|| {
    obj(MCP_HTTP_SERVER_PROPERTIES
        .iter()
        .chain(MCP_SERVER_BASE_PROPERTIES.iter())
        .cloned())
    .description("A server reached over Streamable HTTP.")
    .typed()
});

/// `callbackPort`, `timeout`: a JavaScript number as `JSON.stringify` writes it.
fn serialize_number<S: Serializer>(value: &Option<f64>, serializer: S) -> Result<S::Ok, S::Error> {
    value.map(number_value).serialize(serializer)
}

/// `clientRegistration`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum McpClientRegistration {
    Auto,
    Dcr,
    Cimd,
}

/// `type` of a stdio server.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum McpStdioServerType {
    Stdio,
}

/// `type` of a Streamable HTTP server.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum McpHttpServerType {
    Http,
    StreamableHttp,
}

/// OAuth client settings for servers that do not support dynamic client registration.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct McpOAuthConfig {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_secret: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        serialize_with = "serialize_number"
    )]
    pub callback_port: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub callback_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_registration: Option<McpClientRegistration>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auth_server_metadata_url: Option<String>,
    /// Fields the schema does not name, kept for the application.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

/// A server started as a local program that speaks MCP over stdin and stdout.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct McpStdioServerConfig {
    #[serde(rename = "type", default, skip_serializing_if = "Option::is_none")]
    pub r#type: Option<McpStdioServerType>,
    pub command: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub args: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub env: Option<IndexMap<String, String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enabled: Option<bool>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        serialize_with = "serialize_number"
    )]
    pub timeout: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub protocol: Option<McpProtocolMode>,
    /// Fields the schema does not name, kept for the application.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

/// A server reached over Streamable HTTP.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct McpHttpServerConfig {
    #[serde(rename = "type", default, skip_serializing_if = "Option::is_none")]
    pub r#type: Option<McpHttpServerType>,
    pub url: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub headers: Option<IndexMap<String, String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub oauth: Option<McpOAuthConfig>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enabled: Option<bool>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        serialize_with = "serialize_number"
    )]
    pub timeout: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub protocol: Option<McpProtocolMode>,
    /// Fields the schema does not name, kept for the application.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

/// One entry of the `mcpServers` shape: a stdio or a Streamable HTTP server.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum McpServerConfig {
    Stdio(McpStdioServerConfig),
    Http(McpHttpServerConfig),
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::MCP_STDIO_SERVER_SCHEMA;

    #[test]
    fn builds_the_stdio_schema_in_upstream_order() {
        let schema = MCP_STDIO_SERVER_SCHEMA.as_value();
        let keys: Vec<&String> = schema["properties"].as_object().unwrap().keys().collect();
        assert_eq!(
            keys,
            [
                "type",
                "command",
                "args",
                "env",
                "cwd",
                "description",
                "enabled",
                "timeout",
                "protocol"
            ]
        );
        assert_eq!(schema["required"], json!(["command"]));
        assert_eq!(schema["additionalProperties"], json!(false));
    }
}
