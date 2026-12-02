//! Port of packages/mcp/src/config.ts at upstream 0b251093e.
//!
//! The `mcpServers` configuration shape that MCP clients share, so configurations can be copied between
//! them: stdio servers (`command`, `args`, `env`, `cwd`), Streamable HTTP servers (`url`, `headers`,
//! `oauth`), and `enabled`, `description`, `timeout` and `protocol` for both.
//!
//! ```json
//! {
//!   "mcpServers": {
//!     "filesystem": { "command": "npx", "args": ["-y", "@modelcontextprotocol/server-filesystem", "."] },
//!     "docs": { "url": "https://example.com/mcp", "headers": { "Authorization": "Bearer ${DOCS_TOKEN}" } }
//!   }
//! }
//! ```
//!
//! Applications add fields of their own: `validate_mcp_server_config` keeps fields it does not know
//! for the caller to check afterwards.
//!
//! The shape itself lives in `config_schema.rs`: a JSON Schema the configuration types derive from,
//! whose parts applications compose into published schemas for their config files.
//!
//! Deviations:
//! - A valid entry's config is the typed struct read from the entry; the fields it does not name are in its
//!   `extra` map (upstream's `& Record<string, unknown>`), so the entry is kept as given except for key order.
//! - `URL.canParse` and `new URL(...)` are the `url` crate's WHATWG parser.

use std::sync::Arc;

use serde::Serialize;
use serde_json::{Map, Value};

pub use crate::config_schema::{
    McpHttpServerConfig, McpOAuthConfig, McpServerConfig, McpStdioServerConfig,
};
use crate::protocol::types::STATELESS_PROTOCOL_VERSION;

/// A validated server entry, tagged with its transport, or why it is invalid. The config is the entry
/// as given: fields the validator does not know are kept, unchecked, for the caller to check.
#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(tag = "kind", rename_all = "lowercase")]
pub enum McpServerConfigResult {
    Stdio { config: McpStdioServerConfig },
    Http { config: McpHttpServerConfig },
    Invalid { error: String },
}

impl McpServerConfigResult {
    /// The `kind` tag: `stdio`, `http` or `invalid`.
    pub fn kind(&self) -> &'static str {
        match self {
            McpServerConfigResult::Stdio { .. } => "stdio",
            McpServerConfigResult::Http { .. } => "http",
            McpServerConfigResult::Invalid { .. } => "invalid",
        }
    }
}

/// Checks the `oauth.callbackUrl` (`None`: none configured) of an entry with
/// `oauth.clientRegistration: "cimd"`; returns an error message.
pub type CheckMetadataDocumentCallback = Arc<dyn Fn(Option<&str>) -> Option<String> + Send + Sync>;

/// What the application adds to the validation of server entries.
#[derive(Clone, Default)]
pub struct McpServerConfigOptions {
    /// Checks the `oauth.callbackUrl` (`None`: none configured) of an entry with
    /// `oauth.clientRegistration: "cimd"`: the application's Client ID Metadata Documents must list it.
    /// Returns an error message. Without this check, `"cimd"` is refused.
    pub check_metadata_document_callback: Option<CheckMetadataDocumentCallback>,
}

/// `/^[A-Za-z0-9_-]+$/`.
fn is_server_name(name: &str) -> bool {
    !name.is_empty()
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-')
}

/// Validate one entry of the `mcpServers` shape (configuration files are a trust boundary). Server
/// names are letters, digits, `_` and `-`, which tool names and namespaces are built from.
pub fn validate_mcp_server_config(
    name: &str,
    raw: &Value,
    options: &McpServerConfigOptions,
) -> McpServerConfigResult {
    let invalid = |error: String| McpServerConfigResult::Invalid { error };
    if !is_server_name(name) {
        return invalid(format!(
            "invalid server name \"{name}\" (use letters, digits, \"_\" and \"-\")"
        ));
    }
    let Some(entry) = raw.as_object() else {
        return invalid(format!("server \"{name}\" must be an object"));
    };
    if let Some(error) = validate_base_fields(entry) {
        return invalid(format!("server \"{name}\": {error}"));
    }
    let kind = entry.get("type");
    if kind.and_then(Value::as_str) == Some("sse") {
        return invalid(format!(
            "server \"{name}\": legacy SSE transport is not supported; use the streamable HTTP URL"
        ));
    }
    let kind = match kind {
        None => Some(""),
        Some(Value::String(kind)) => Some(kind.as_str()),
        Some(_) => None,
    };
    // `""` stands for a missing type; `None` for one that is not a string.
    if let Some(Value::String(url)) = entry.get("url")
        && matches!(kind, Some("" | "http" | "streamable-http"))
    {
        if let Some(error) = validate_http_fields(entry, url, options) {
            return invalid(format!("server \"{name}\": {error}"));
        }
        // The fields were checked one by one, so the entry reads as the typed config.
        return match serde_json::from_value(raw.clone()) {
            Ok(config) => McpServerConfigResult::Http { config },
            Err(error) => invalid(format!("server \"{name}\": {error}")),
        };
    }
    if entry.get("command").is_some_and(Value::is_string) && matches!(kind, Some("" | "stdio")) {
        if let Some(error) = validate_stdio_fields(entry) {
            return invalid(format!("server \"{name}\": {error}"));
        }
        return match serde_json::from_value(raw.clone()) {
            Ok(config) => McpServerConfigResult::Stdio { config },
            Err(error) => invalid(format!("server \"{name}\": {error}")),
        };
    }
    invalid(format!(
        "server \"{name}\" needs either \"command\" (stdio) or \"url\" (streamable HTTP)"
    ))
}

fn validate_base_fields(entry: &Map<String, Value>) -> Option<String> {
    if entry
        .get("enabled")
        .is_some_and(|enabled| !enabled.is_boolean())
    {
        return Some("enabled must be a boolean".to_string());
    }
    if let Some(protocol) = entry.get("protocol")
        && protocol.as_str() != Some("auto")
        && protocol.as_str() != Some(STATELESS_PROTOCOL_VERSION)
    {
        return Some(format!(
            "protocol must be \"auto\" or \"{STATELESS_PROTOCOL_VERSION}\""
        ));
    }
    if entry
        .get("description")
        .is_some_and(|description| !description.is_string())
    {
        return Some("description must be a string".to_string());
    }
    if entry
        .get("timeout")
        .is_some_and(|timeout| !timeout.as_f64().is_some_and(|timeout| timeout > 0.0))
    {
        return Some("timeout must be a positive number of seconds".to_string());
    }
    None
}

fn validate_http_fields(
    entry: &Map<String, Value>,
    url: &str,
    options: &McpServerConfigOptions,
) -> Option<String> {
    if !url::Url::parse(url).is_ok_and(|url| matches!(url.scheme(), "http" | "https")) {
        return Some("url must be an http or https URL".to_string());
    }
    if entry
        .get("headers")
        .is_some_and(|headers| !is_string_record(headers))
    {
        return Some("headers must map names to strings".to_string());
    }
    validate_oauth(entry.get("oauth"), options)
}

fn validate_stdio_fields(entry: &Map<String, Value>) -> Option<String> {
    if entry.get("args").is_some_and(|args| {
        !args
            .as_array()
            .is_some_and(|args| args.iter().all(Value::is_string))
    }) {
        return Some("args must be an array of strings".to_string());
    }
    if entry.get("env").is_some_and(|env| !is_string_record(env)) {
        return Some("env must map names to strings".to_string());
    }
    if entry.get("cwd").is_some_and(|cwd| !cwd.is_string()) {
        return Some("cwd must be a string".to_string());
    }
    None
}

fn is_string_record(value: &Value) -> bool {
    value
        .as_object()
        .is_some_and(|record| record.values().all(Value::is_string))
}

const LOOPBACK_HOSTS: [&str; 3] = ["localhost", "127.0.0.1", "[::1]"];

/// Whether `value` is present and not a string (`value !== undefined && typeof value !== "string"`).
fn is_present_non_string(value: Option<&Value>) -> bool {
    value.is_some_and(|value| !value.is_string())
}

fn validate_oauth(value: Option<&Value>, options: &McpServerConfigOptions) -> Option<String> {
    let value = value?;
    let Some(oauth) = value.as_object() else {
        return Some("oauth must be an object".to_string());
    };
    if is_present_non_string(oauth.get("clientId")) {
        return Some("oauth.clientId must be a string".to_string());
    }
    if is_present_non_string(oauth.get("clientSecret")) {
        return Some("oauth.clientSecret must be a string".to_string());
    }
    let port = oauth.get("callbackPort");
    if let Some(port) = port
        && !port
            .as_f64()
            .is_some_and(|port| port.fract() == 0.0 && (1.0..=65535.0).contains(&port))
    {
        return Some("oauth.callbackPort must be a port number".to_string());
    }
    let port = port.and_then(Value::as_f64);
    if let Some(callback_url) = oauth.get("callbackUrl") {
        let Some(callback_url) = callback_url
            .as_str()
            .filter(|url| is_loopback_redirect_uri(url))
        else {
            return Some(
                "oauth.callbackUrl must be an http URI on localhost, 127.0.0.1, or [::1] without query or fragment"
                    .to_string(),
            );
        };
        let url_port = url::Url::parse(callback_url)
            .ok()
            .and_then(|url| url.port());
        if let (Some(url_port), Some(port)) = (url_port, port)
            && f64::from(url_port) != port
        {
            return Some(
                "oauth.callbackUrl and oauth.callbackPort name different ports".to_string(),
            );
        }
    }
    if is_present_non_string(oauth.get("scope")) {
        return Some("oauth.scope must be a string".to_string());
    }
    if oauth.get("clientName").is_some_and(|name| {
        !name
            .as_str()
            .is_some_and(|name| !pi_js::trim(name).is_empty())
    }) {
        return Some("oauth.clientName must be a non-empty string".to_string());
    }
    if let Some(registration) = oauth.get("clientRegistration")
        && registration.as_str() != Some("auto")
        && registration.as_str() != Some("dcr")
    {
        if registration.as_str() != Some("cimd") {
            return Some(
                "oauth.clientRegistration must be \"auto\", \"dcr\", or \"cimd\"".to_string(),
            );
        }
        if oauth.contains_key("clientId") || oauth.contains_key("clientName") {
            return Some(
                "oauth.clientRegistration \"cimd\" cannot be combined with oauth.clientId or oauth.clientName"
                    .to_string(),
            );
        }
        let Some(check) = &options.check_metadata_document_callback else {
            return Some(
                "oauth.clientRegistration \"cimd\" is not supported: there are no Client ID Metadata Documents"
                    .to_string(),
            );
        };
        if let Some(callback_error) = check(oauth.get("callbackUrl").and_then(Value::as_str))
            && !callback_error.is_empty()
        {
            return Some(callback_error);
        }
    }
    if let Some(metadata_url) = oauth.get("authServerMetadataUrl") {
        let url = metadata_url
            .as_str()
            .and_then(|url| url::Url::parse(url).ok());
        let allowed = url.is_some_and(|url| {
            url.scheme() == "https"
                || (url.scheme() == "http"
                    && url
                        .host_str()
                        .is_some_and(|host| LOOPBACK_HOSTS.contains(&host)))
        });
        if !allowed {
            return Some(
                "oauth.authServerMetadataUrl must be an https URL, or http on localhost, 127.0.0.1, or [::1]"
                    .to_string(),
            );
        }
    }
    None
}

/// Whether a redirect URI can be served by a loopback callback server.
fn is_loopback_redirect_uri(value: &str) -> bool {
    let Ok(url) = url::Url::parse(value) else {
        return false;
    };
    // WHATWG `search` and `hash` are empty for an absent or empty query or fragment.
    url.scheme() == "http"
        && url
            .host_str()
            .is_some_and(|host| LOOPBACK_HOSTS.contains(&host))
        && url.query().is_none_or(str::is_empty)
        && url.fragment().is_none_or(str::is_empty)
}

/// Whether an entry overrides a server defined elsewhere instead of defining one: it has no `command`,
/// `url` or `type`. Applications let a less trusted file (a project's) override a few fields, such as
/// `enabled`, of a server a trusted file defines; which fields is theirs to decide.
pub fn is_mcp_server_override(entry: &Map<String, Value>) -> bool {
    !entry.contains_key("command") && !entry.contains_key("url") && !entry.contains_key("type")
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::{McpServerConfigOptions, validate_mcp_server_config};

    #[test]
    fn rejects_a_non_string_type() {
        let result = validate_mcp_server_config(
            "s",
            &json!({ "type": 1, "url": "https://a.example" }),
            &McpServerConfigOptions::default(),
        );
        assert_eq!(result.kind(), "invalid");
    }
}
