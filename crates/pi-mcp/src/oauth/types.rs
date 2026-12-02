//! Port of packages/mcp/src/oauth/types.ts at upstream 0b251093e.
//!
//! Deviations:
//! - The interfaces are serde structs with upstream's field names. An index signature
//!   (`[key: string]: unknown`) is an `extra` map of the other keys. Known keys serialize in declaration order
//!   and the other keys after them, where upstream keeps the order of the parsed input.
//! - `OAuthClientInformationMixed` is an untagged enum (the full information boxed): a value with `redirect_uris` is the full information,
//!   as upstream tells them apart with `"redirect_uris" in client`.
//! - `parseClientInformation` copies the client metadata fields of the response without checking them, as
//!   upstream spreads them; a field of another type than `OAuthClientMetadata` declares fails the parse with
//!   "Invalid OAuth client registration response", where upstream keeps it.
//! - `null` in a field upstream copies unchecked reads as absent.

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use url::Url;

use crate::oauth::errors::McpOAuthError;
use crate::protocol::jsonrpc::is_object;

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct OAuthProtectedResourceMetadata {
    pub resource: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub authorization_servers: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scopes_supported: Option<Vec<String>>,
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct AuthorizationServerMetadata {
    pub issuer: String,
    pub authorization_endpoint: String,
    pub token_endpoint: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub registration_endpoint: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scopes_supported: Option<Vec<String>>,
    pub response_types_supported: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub grant_types_supported: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token_endpoint_auth_methods_supported: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub code_challenge_methods_supported: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_id_metadata_document_supported: Option<bool>,
    /// Whether authorization responses carry an `iss` parameter (RFC 9207).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub authorization_response_iss_parameter_supported: Option<bool>,
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct OAuthTokens {
    pub access_token: String,
    pub token_type: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_in: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub refresh_token: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id_token: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct OAuthClientMetadata {
    pub redirect_uris: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token_endpoint_auth_method: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub grant_types: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub response_types: Option<Vec<String>>,
    /// OpenID Connect client type, `native` or `web`. Dynamic client registration derives it from
    /// `redirect_uris` when absent (MCP SEP-837).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub application_type: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_uri: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub logo_uri: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub contacts: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tos_uri: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub policy_uri: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub jwks_uri: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub jwks: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub software_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub software_version: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub software_statement: Option<String>,
}

/// The keys of `OAuthClientMetadata`.
const CLIENT_METADATA_KEYS: [&str; 17] = [
    "redirect_uris",
    "token_endpoint_auth_method",
    "grant_types",
    "response_types",
    "application_type",
    "client_name",
    "client_uri",
    "logo_uri",
    "scope",
    "contacts",
    "tos_uri",
    "policy_uri",
    "jwks_uri",
    "jwks",
    "software_id",
    "software_version",
    "software_statement",
];

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct OAuthClientInformation {
    pub client_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_secret: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_id_issued_at: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_secret_expires_at: Option<f64>,
}

impl OAuthClientInformation {
    pub fn new(client_id: impl Into<String>) -> OAuthClientInformation {
        OAuthClientInformation {
            client_id: client_id.into(),
            ..OAuthClientInformation::default()
        }
    }
}

/// `OAuthClientInformation & OAuthClientMetadata`, with the other keys of a registration response.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct OAuthClientInformationFull {
    #[serde(flatten)]
    pub information: OAuthClientInformation,
    #[serde(flatten)]
    pub metadata: OAuthClientMetadata,
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum OAuthClientInformationMixed {
    Full(Box<OAuthClientInformationFull>),
    Information(OAuthClientInformation),
}

impl OAuthClientInformationMixed {
    pub fn information(&self) -> &OAuthClientInformation {
        match self {
            OAuthClientInformationMixed::Full(full) => &full.information,
            OAuthClientInformationMixed::Information(information) => information,
        }
    }

    pub fn client_id(&self) -> &str {
        &self.information().client_id
    }

    pub fn client_secret(&self) -> Option<&str> {
        self.information().client_secret.as_deref()
    }

    /// The client metadata, when this is the full information (`"redirect_uris" in client`).
    pub fn metadata(&self) -> Option<&OAuthClientMetadata> {
        match self {
            OAuthClientInformationMixed::Full(full) => Some(&full.metadata),
            OAuthClientInformationMixed::Information(_) => None,
        }
    }
}

impl Default for OAuthClientInformationMixed {
    fn default() -> OAuthClientInformationMixed {
        OAuthClientInformationMixed::Information(OAuthClientInformation::default())
    }
}

impl From<OAuthClientInformation> for OAuthClientInformationMixed {
    fn from(information: OAuthClientInformation) -> OAuthClientInformationMixed {
        OAuthClientInformationMixed::Information(information)
    }
}

impl From<OAuthClientInformationFull> for OAuthClientInformationMixed {
    fn from(full: OAuthClientInformationFull) -> OAuthClientInformationMixed {
        OAuthClientInformationMixed::Full(Box::new(full))
    }
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OAuthDiscoveryState {
    pub authorization_server_url: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub authorization_server_metadata: Option<AuthorizationServerMetadata>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resource_metadata: Option<OAuthProtectedResourceMetadata>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resource_metadata_url: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OAuthServerInfo {
    pub authorization_server_url: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub authorization_server_metadata: Option<AuthorizationServerMetadata>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resource_metadata: Option<OAuthProtectedResourceMetadata>,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct OAuthChallenge {
    pub resource_metadata_url: Option<Url>,
    pub scope: Option<String>,
    pub error: Option<String>,
    pub error_description: Option<String>,
}

fn object<'a>(value: &'a Value, name: &str) -> Result<&'a Map<String, Value>, McpOAuthError> {
    is_object(value).ok_or_else(|| McpOAuthError::message(format!("Invalid {name}")))
}

/// The keys of `input` other than `known`, for the spread of the input.
fn rest(input: &Map<String, Value>, known: &[&str]) -> Map<String, Value> {
    input
        .iter()
        .filter(|(key, _)| !known.contains(&key.as_str()))
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect()
}

fn required_string(value: Option<&Value>, name: &str) -> Result<String, McpOAuthError> {
    match value {
        Some(Value::String(text)) if !text.is_empty() => Ok(text.clone()),
        _ => Err(McpOAuthError::message(format!("Invalid {name}"))),
    }
}

/// Treats `null` and `""` as absent: servers send them for fields they have no value for, like `scope: ""`.
fn absent(value: Option<&Value>) -> bool {
    match value {
        None | Some(Value::Null) => true,
        Some(Value::String(text)) => text.is_empty(),
        Some(_) => false,
    }
}

fn optional_string(value: Option<&Value>, name: &str) -> Result<Option<String>, McpOAuthError> {
    if absent(value) {
        return Ok(None);
    }
    required_string(value, name).map(Some)
}

fn optional_strings(
    value: Option<&Value>,
    name: &str,
) -> Result<Option<Vec<String>>, McpOAuthError> {
    match value {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Array(items)) => items
            .iter()
            .map(|item| match item {
                Value::String(text) => Ok(text.clone()),
                _ => Err(McpOAuthError::message(format!("Invalid {name}"))),
            })
            .collect::<Result<Vec<_>, _>>()
            .map(Some),
        Some(_) => Err(McpOAuthError::message(format!("Invalid {name}"))),
    }
}

/// Accepts only `http:` and `https:` URLs. Servers supply these URLs, and the authorization endpoint is
/// opened with the platform URL handler, so a `file:` or custom protocol URL would launch local programs.
fn safe_url(value: Option<&Value>, name: &str) -> Result<String, McpOAuthError> {
    let text = required_string(value, name)?;
    // URL parsing throws a `TypeError`, which discovery reserves for network failures.
    match Url::parse(&text) {
        Ok(url) if is_http_url(&url) => Ok(text),
        _ => Err(McpOAuthError::message(format!("Invalid {name}"))),
    }
}

pub fn is_http_url(url: &Url) -> bool {
    url.scheme() == "http" || url.scheme() == "https"
}

fn optional_url(value: Option<&Value>, name: &str) -> Result<Option<String>, McpOAuthError> {
    if absent(value) {
        return Ok(None);
    }
    safe_url(value, name).map(Some)
}

fn optional_bool(value: Option<&Value>) -> Option<bool> {
    value.and_then(Value::as_bool)
}

pub fn parse_protected_resource_metadata(
    value: &Value,
) -> Result<OAuthProtectedResourceMetadata, McpOAuthError> {
    let input = object(value, "OAuth protected resource metadata")?;
    Ok(OAuthProtectedResourceMetadata {
        resource: safe_url(
            input.get("resource"),
            "OAuth protected resource metadata resource",
        )?,
        authorization_servers: optional_strings(
            input.get("authorization_servers"),
            "authorization_servers",
        )?
        .map(|urls| {
            urls.into_iter()
                .map(|url| safe_url(Some(&Value::String(url)), "authorization server URL"))
                .collect::<Result<Vec<_>, _>>()
        })
        .transpose()?,
        scopes_supported: optional_strings(input.get("scopes_supported"), "scopes_supported")?,
        extra: rest(
            input,
            &["resource", "authorization_servers", "scopes_supported"],
        ),
    })
}

pub fn parse_authorization_server_metadata(
    value: &Value,
) -> Result<AuthorizationServerMetadata, McpOAuthError> {
    let input = object(value, "authorization server metadata")?;
    let response_types = optional_strings(
        input.get("response_types_supported"),
        "response_types_supported",
    )?;
    let Some(response_types) = response_types else {
        return Err(McpOAuthError::message("Invalid response_types_supported"));
    };
    Ok(AuthorizationServerMetadata {
        issuer: safe_url(input.get("issuer"), "authorization server issuer")?,
        authorization_endpoint: safe_url(
            input.get("authorization_endpoint"),
            "authorization endpoint",
        )?,
        token_endpoint: safe_url(input.get("token_endpoint"), "token endpoint")?,
        registration_endpoint: optional_url(
            input.get("registration_endpoint"),
            "registration endpoint",
        )?,
        scopes_supported: optional_strings(input.get("scopes_supported"), "scopes_supported")?,
        response_types_supported: response_types,
        grant_types_supported: optional_strings(
            input.get("grant_types_supported"),
            "grant_types_supported",
        )?,
        token_endpoint_auth_methods_supported: optional_strings(
            input.get("token_endpoint_auth_methods_supported"),
            "token_endpoint_auth_methods_supported",
        )?,
        code_challenge_methods_supported: optional_strings(
            input.get("code_challenge_methods_supported"),
            "code_challenge_methods_supported",
        )?,
        client_id_metadata_document_supported: optional_bool(
            input.get("client_id_metadata_document_supported"),
        ),
        authorization_response_iss_parameter_supported: optional_bool(
            input.get("authorization_response_iss_parameter_supported"),
        ),
        extra: rest(
            input,
            &[
                "issuer",
                "authorization_endpoint",
                "token_endpoint",
                "registration_endpoint",
                "scopes_supported",
                "response_types_supported",
                "grant_types_supported",
                "token_endpoint_auth_methods_supported",
                "code_challenge_methods_supported",
                "client_id_metadata_document_supported",
                "authorization_response_iss_parameter_supported",
            ],
        ),
    })
}

/// `Number(value)` for the JSON values a token response may carry.
fn number(value: &Value) -> f64 {
    match value {
        Value::Number(number) => number.as_f64().unwrap_or(f64::NAN),
        Value::String(text) => pi_js::string_to_number(text),
        Value::Bool(flag) => f64::from(u8::from(*flag)),
        Value::Null => 0.0,
        Value::Array(items) if items.is_empty() => 0.0,
        Value::Array(items) if items.len() == 1 => number(&Value::String(
            crate::protocol::jsonrpc::js_string(&items[0]),
        )),
        Value::Array(_) | Value::Object(_) => f64::NAN,
    }
}

pub fn parse_oauth_tokens(value: &Value) -> Result<OAuthTokens, McpOAuthError> {
    let input = object(value, "OAuth token response")?;
    // `Number(null)` is 0, which would mark the token as expired at once.
    let expires = if absent(input.get("expires_in")) {
        None
    } else {
        input.get("expires_in").map(number)
    };
    if expires.is_some_and(|expires| !expires.is_finite()) {
        return Err(McpOAuthError::message("Invalid expires_in"));
    }
    Ok(OAuthTokens {
        access_token: required_string(input.get("access_token"), "access_token")?,
        token_type: required_string(input.get("token_type"), "token_type")?,
        expires_in: expires,
        scope: optional_string(input.get("scope"), "scope")?,
        refresh_token: optional_string(input.get("refresh_token"), "refresh_token")?,
        id_token: optional_string(input.get("id_token"), "id_token")?,
    })
}

pub fn parse_client_information(
    value: &Value,
) -> Result<OAuthClientInformationFull, McpOAuthError> {
    let input = object(value, "OAuth client registration response")?;
    let information = OAuthClientInformation {
        client_id: required_string(input.get("client_id"), "client_id")?,
        client_secret: optional_string(input.get("client_secret"), "client_secret")?,
        client_id_issued_at: input.get("client_id_issued_at").and_then(Value::as_f64),
        client_secret_expires_at: input
            .get("client_secret_expires_at")
            .and_then(Value::as_f64),
    };
    let redirect_uris =
        optional_strings(input.get("redirect_uris"), "redirect_uris")?.unwrap_or_default();
    let mut metadata: Map<String, Value> = input
        .iter()
        .filter(|(key, _)| CLIENT_METADATA_KEYS.contains(&key.as_str()) && *key != "redirect_uris")
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect();
    metadata.insert("redirect_uris".to_string(), Value::from(redirect_uris));
    let metadata: OAuthClientMetadata = serde_json::from_value(Value::Object(metadata))
        .map_err(|_| McpOAuthError::message("Invalid OAuth client registration response"))?;
    let mut known = CLIENT_METADATA_KEYS.to_vec();
    known.extend([
        "client_id",
        "client_secret",
        "client_id_issued_at",
        "client_secret_expires_at",
    ]);
    Ok(OAuthClientInformationFull {
        information,
        metadata,
        extra: rest(input, &known),
    })
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn client_information_reads_and_writes_back_as_upstream_stores_it() {
        let registered = json!({
            "redirect_uris": ["http://127.0.0.1/callback"],
            "client_name": "app",
            "client_id": "client-1",
            "client_secret": "",
            "registration_access_token": "x",
        });
        let full = parse_client_information(&registered).unwrap();
        assert_eq!(full.information.client_secret, None);
        assert_eq!(
            full.extra.get("registration_access_token"),
            Some(&json!("x"))
        );
        let mixed = OAuthClientInformationMixed::from(full);
        let stored = serde_json::to_value(&mixed).unwrap();
        assert_eq!(
            stored,
            json!({
                "client_id": "client-1",
                "redirect_uris": ["http://127.0.0.1/callback"],
                "client_name": "app",
                "registration_access_token": "x",
            })
        );
        assert_eq!(
            serde_json::from_value::<OAuthClientInformationMixed>(stored).unwrap(),
            mixed
        );
        let plain =
            serde_json::from_value::<OAuthClientInformationMixed>(json!({ "client_id": "c" }))
                .unwrap();
        assert_eq!(plain, OAuthClientInformation::new("c").into());
    }

    #[test]
    fn token_responses_treat_empty_and_null_fields_as_absent() {
        let tokens = parse_oauth_tokens(&json!({
            "access_token": "a",
            "token_type": "Bearer",
            "refresh_token": "",
            "expires_in": null,
            "scope": "",
        }))
        .unwrap();
        assert_eq!(
            tokens,
            OAuthTokens {
                access_token: "a".to_string(),
                token_type: "Bearer".to_string(),
                ..OAuthTokens::default()
            }
        );
        assert_eq!(
            parse_oauth_tokens(
                &json!({ "access_token": "a", "token_type": "Bearer", "expires_in": "3600" })
            )
            .unwrap()
            .expires_in,
            Some(3600.0)
        );
        assert!(
            parse_oauth_tokens(
                &json!({ "access_token": "a", "token_type": "Bearer", "expires_in": "x" })
            )
            .is_err()
        );
    }
}
