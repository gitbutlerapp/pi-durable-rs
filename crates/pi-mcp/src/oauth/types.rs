//! Port of packages/mcp/src/oauth/types.ts at upstream 0b251093e.
//!
//! Deviations:
//! - The interfaces are serde structs with upstream's field names. An index signature
//!   (`[key: string]: unknown`) is an `extra` map of the other keys. JavaScript objects keep the order their
//!   keys were added in, which the spreads that built them decide, and that order is stored. A struct has one
//!   field order, so the stored ones carry a `KeyOrder`: a value read from JSON writes its keys in the order it
//!   read them, and code that builds one sets the order upstream's spreads give. Without one, known keys
//!   serialize in declaration order and the other keys after them.
//! - `OAuthClientInformationMixed` is an untagged enum (the full information boxed): a value with `redirect_uris` is the full information,
//!   as upstream tells them apart with `"redirect_uris" in client`.
//! - `parseClientInformation` copies the client metadata fields of the response without checking them, as
//!   upstream spreads them. A field that is `null` or of another type than `OAuthClientMetadata` declares is
//!   kept in `extra`, so it is written back as read, and the typed field is `None`.

use std::sync::Arc;

use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::{Map, Value};
use url::Url;

use crate::oauth::errors::McpOAuthError;
use crate::protocol::jsonrpc::is_object;

/// The order of an object's keys where it differs from the declaration order of its struct: the keys JavaScript's
/// object had, in its order. Keys it does not list follow in declaration order, then the other keys.
#[derive(Clone, Debug, Default)]
pub struct KeyOrder(Option<Arc<[String]>>);

impl KeyOrder {
    /// The order `keys` give.
    pub fn new<'a>(keys: impl IntoIterator<Item = &'a str>) -> KeyOrder {
        KeyOrder(Some(keys.into_iter().map(str::to_owned).collect()))
    }

    /// The order of `value`'s keys as it serializes now, so later changes add keys at the end as a spread does.
    pub fn of<T: Serialize>(value: &T) -> KeyOrder {
        match serde_json::to_value(value) {
            Ok(Value::Object(object)) => KeyOrder::new(object.keys().map(String::as_str)),
            _ => KeyOrder::default(),
        }
    }

    /// The keys in order; empty without an order.
    pub fn keys(&self) -> impl Iterator<Item = &str> {
        self.0
            .iter()
            .flat_map(|keys| keys.iter().map(String::as_str))
    }

    /// `object` with its keys in this order, then the others as they are.
    pub(crate) fn arrange(&self, mut object: Map<String, Value>) -> Map<String, Value> {
        if self.0.is_none() {
            return object;
        }
        let mut arranged = Map::with_capacity(object.len());
        for key in self.keys() {
            // `shift_remove` keeps the other keys in their order; `remove` would swap the last one in.
            if let Some(value) = object.shift_remove(key) {
                arranged.insert(key.to_owned(), value);
            }
        }
        arranged.extend(object);
        arranged
    }
}

impl PartialEq for KeyOrder {
    /// Always equal: key order is not part of a value.
    fn eq(&self, _other: &KeyOrder) -> bool {
        true
    }
}

/// `Serialize` and `Deserialize` for a struct with a `key_order` field whose derives are generated as inherent
/// functions (`#[serde(remote = "Self")]`): it writes its keys in `key_order`, and a value read records the order of
/// its keys.
macro_rules! keyed_serde {
    ($ty:ty) => {
        impl Serialize for $ty {
            fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                let object = match <$ty>::serialize(self, serde_json::value::Serializer)
                    .map_err(serde::ser::Error::custom)?
                {
                    Value::Object(object) => object,
                    _ => Map::new(),
                };
                self.key_order.arrange(object).serialize(serializer)
            }
        }

        impl<'de> Deserialize<'de> for $ty {
            fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<$ty, D::Error> {
                let object = Map::<String, Value>::deserialize(deserializer)?;
                let key_order = KeyOrder::new(object.keys().map(String::as_str));
                let mut value =
                    <$ty>::deserialize(Value::Object(object)).map_err(serde::de::Error::custom)?;
                value.key_order = key_order;
                Ok(value)
            }
        }
    };
}
pub(crate) use keyed_serde;

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(remote = "Self")]
pub struct OAuthProtectedResourceMetadata {
    pub resource: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub authorization_servers: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scopes_supported: Option<Vec<String>>,
    #[serde(flatten)]
    pub extra: Map<String, Value>,
    #[serde(skip)]
    pub key_order: KeyOrder,
}

keyed_serde!(OAuthProtectedResourceMetadata);

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(remote = "Self")]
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
    #[serde(skip)]
    pub key_order: KeyOrder,
}

keyed_serde!(AuthorizationServerMetadata);

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(remote = "Self")]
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
    #[serde(skip)]
    pub key_order: KeyOrder,
}

keyed_serde!(OAuthTokens);

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(remote = "Self")]
pub struct OAuthClientMetadata {
    /// Always present in upstream's type except in `McpOAuthProviderOptions::client_metadata`, where `None`
    /// is the omitted field and `Some(vec![])` an empty list.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub redirect_uris: Option<Vec<String>>,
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
    #[serde(skip)]
    pub key_order: KeyOrder,
}

keyed_serde!(OAuthClientMetadata);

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
#[serde(remote = "Self")]
pub struct OAuthClientInformation {
    pub client_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_secret: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_id_issued_at: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_secret_expires_at: Option<f64>,
    #[serde(skip)]
    pub key_order: KeyOrder,
}

keyed_serde!(OAuthClientInformation);

impl OAuthClientInformation {
    pub fn new(client_id: impl Into<String>) -> OAuthClientInformation {
        OAuthClientInformation {
            client_id: client_id.into(),
            ..OAuthClientInformation::default()
        }
    }
}

/// `OAuthClientInformation & OAuthClientMetadata`, with the other keys of a registration response. It reads only
/// objects with `redirect_uris` (`"redirect_uris" in client`), and writes its keys in `key_order`.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct OAuthClientInformationFull {
    pub information: OAuthClientInformation,
    pub metadata: OAuthClientMetadata,
    pub extra: Map<String, Value>,
    pub key_order: KeyOrder,
}

/// The keys of `OAuthClientInformation`.
const CLIENT_INFORMATION_KEYS: [&str; 4] = [
    "client_id",
    "client_secret",
    "client_id_issued_at",
    "client_secret_expires_at",
];

/// The client metadata of a client information object, and its keys other than the client information's. A
/// metadata key whose value is `null` or of another type than `OAuthClientMetadata` declares stays in the other
/// keys, as upstream copies such values unchecked.
fn client_metadata_of(object: &Map<String, Value>) -> (OAuthClientMetadata, Map<String, Value>) {
    let mut metadata = Map::new();
    let mut extra = Map::new();
    for (key, value) in object {
        if CLIENT_INFORMATION_KEYS.contains(&key.as_str()) {
            continue;
        }
        let typed = CLIENT_METADATA_KEYS.contains(&key.as_str())
            && !value.is_null()
            && serde_json::from_value::<OAuthClientMetadata>(Value::Object(Map::from_iter([(
                key.clone(),
                value.clone(),
            )])))
            .is_ok();
        if typed {
            metadata.insert(key.clone(), value.clone());
        } else {
            extra.insert(key.clone(), value.clone());
        }
    }
    let metadata = serde_json::from_value(Value::Object(metadata)).unwrap_or_default();
    (metadata, extra)
}

impl Serialize for OAuthClientInformationFull {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut object = Map::new();
        for part in [
            serde_json::to_value(&self.information),
            serde_json::to_value(&self.metadata),
        ] {
            if let Value::Object(part) = part.map_err(serde::ser::Error::custom)? {
                object.extend(part);
            }
        }
        for (key, value) in &self.extra {
            if !object.contains_key(key) {
                object.insert(key.clone(), value.clone());
            }
        }
        self.key_order.arrange(object).serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for OAuthClientInformationFull {
    fn deserialize<D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<OAuthClientInformationFull, D::Error> {
        let object = Map::<String, Value>::deserialize(deserializer)?;
        if !object.contains_key("redirect_uris") {
            return Err(serde::de::Error::missing_field("redirect_uris"));
        }
        let part = |keys: &[&str]| {
            Value::Object(
                object
                    .iter()
                    .filter(|(key, _)| keys.contains(&key.as_str()))
                    .map(|(key, value)| (key.clone(), value.clone()))
                    .collect(),
            )
        };
        let information: OAuthClientInformation =
            serde_json::from_value(part(&CLIENT_INFORMATION_KEYS))
                .map_err(serde::de::Error::custom)?;
        let (metadata, extra) = client_metadata_of(&object);
        Ok(OAuthClientInformationFull {
            information,
            metadata,
            extra,
            key_order: KeyOrder::new(object.keys().map(String::as_str)),
        })
    }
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
        // `{ ...input, resource, ... }`: the known keys are in the input or left out.
        key_order: KeyOrder::new(input.keys().map(String::as_str)),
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
        // `{ ...input, issuer, ... }`: the known keys are in the input or left out.
        key_order: KeyOrder::new(input.keys().map(String::as_str)),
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
        key_order: KeyOrder::default(),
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
        key_order: KeyOrder::default(),
    };
    let redirect_uris =
        optional_strings(input.get("redirect_uris"), "redirect_uris")?.unwrap_or_default();
    let mut object = input.clone();
    object.insert("redirect_uris".to_string(), Value::from(redirect_uris));
    let (metadata, extra) = client_metadata_of(&object);
    Ok(OAuthClientInformationFull {
        information,
        metadata,
        extra,
        // `{ ...input, client_id, client_secret, client_id_issued_at, client_secret_expires_at, redirect_uris }`.
        key_order: KeyOrder::new(
            input
                .keys()
                .map(String::as_str)
                .chain(CLIENT_INFORMATION_KEYS)
                .chain(["redirect_uris"]),
        ),
    })
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn arranged_objects_keep_the_other_keys_in_their_order() {
        let object = match json!({ "a": 1, "b": 2, "c": 3, "d": 4, "e": 5 }) {
            Value::Object(object) => object,
            _ => unreachable!(),
        };
        let arranged = KeyOrder::new(["a", "d"]).arrange(object);
        let keys: Vec<&str> = arranged.keys().map(String::as_str).collect();
        assert_eq!(keys, ["a", "d", "b", "c", "e"]);
    }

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
            pi_js::from_value::<OAuthClientInformationMixed>(stored).unwrap(),
            mixed
        );
        let plain =
            pi_js::from_value::<OAuthClientInformationMixed>(json!({ "client_id": "c" })).unwrap();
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

    /// `JSON.stringify` of what upstream's `export` of types.ts returns for `input`, or its error message.
    fn upstream(export: &str, input: &Value) -> Result<String, String> {
        match pi_oracle::Oracle::shared().call(
            "packages/mcp/dist/oauth/types.js",
            export,
            std::slice::from_ref(input),
        ) {
            Ok(value) => Ok(pi_js::stringify(&value)),
            Err(pi_oracle::OracleError::Thrown(error)) => Err(error.message),
            Err(error) => panic!("oracle: {error}"),
        }
    }

    /// `JSON.stringify` of what Rust parses and stores, after checking that reading that JSON writes it again.
    fn rust<T: Serialize + serde::de::DeserializeOwned>(
        parse: impl Fn(&Value) -> Result<T, McpOAuthError>,
        input: &Value,
    ) -> Result<String, String> {
        let parsed = parse(input).map_err(|error| error.to_string())?;
        let text = pi_js::stringify(&serde_json::to_value(&parsed).unwrap());
        let read: T = serde_json::from_str(&text).unwrap();
        assert_eq!(
            pi_js::stringify(&serde_json::to_value(&read).unwrap()),
            text,
            "read back"
        );
        Ok(text)
    }

    #[test]
    fn parsed_values_store_the_keys_upstream_stores_in_its_order() {
        let clients = [
            json!({ "client_id": "c" }),
            json!({
                "registration_access_token": "x",
                "redirect_uris": ["http://127.0.0.1/callback"],
                "client_name": "app",
                "client_id": "client-1",
                "client_secret": "",
                "grant_types": ["authorization_code"],
            }),
            json!({
                "client_name": "app",
                "client_uri": null,
                "logo_uri": 5,
                "client_id_issued_at": "x",
                "client_secret_expires_at": 0,
                "client_secret": "s",
                "client_id": "client-2",
                "token_endpoint_auth_method": "client_secret_post",
                "jwks": { "b": 1, "a": 2 },
                "extra": [1, { "z": 1, "y": 2 }],
            }),
            json!({ "client_id": "" }),
            json!({ "client_id": "c", "redirect_uris": "x" }),
        ];
        for input in &clients {
            assert_eq!(
                rust(
                    |value| parse_client_information(value).map(OAuthClientInformationMixed::from),
                    input
                ),
                upstream("parseClientInformation", input),
                "{input}"
            );
        }
        let servers = [
            json!({
                "x-vendor": { "b": 1, "a": 2 },
                "token_endpoint": "https://a.example/token",
                "issuer": "https://a.example",
                "response_types_supported": ["code"],
                "authorization_endpoint": "https://a.example/authorize",
                "registration_endpoint": "",
                "client_id_metadata_document_supported": "yes",
                "authorization_response_iss_parameter_supported": true,
                "scopes_supported": null,
                "token_endpoint_auth_methods_supported": ["none"],
                "later": null,
            }),
            json!({
                "issuer": "https://a.example",
                "authorization_endpoint": "file:///x",
                "token_endpoint": "https://a.example/token",
                "response_types_supported": ["code"],
            }),
        ];
        for input in &servers {
            assert_eq!(
                rust(parse_authorization_server_metadata, input),
                upstream("parseAuthorizationServerMetadata", input),
                "{input}"
            );
        }
        let resources = [
            json!({
                "scopes_supported": ["a"],
                "x": 1,
                "resource": "https://mcp.example/mcp",
                "authorization_servers": ["https://a.example"],
            }),
            json!({ "resource": "https://mcp.example/mcp", "authorization_servers": null }),
        ];
        for input in &resources {
            assert_eq!(
                rust(parse_protected_resource_metadata, input),
                upstream("parseProtectedResourceMetadata", input),
                "{input}"
            );
        }
        let tokens = [
            json!({
                "id_token": "i",
                "refresh_token": "r",
                "scope": "s",
                "expires_in": "3600",
                "token_type": "Bearer",
                "access_token": "a",
                "other": 1,
            }),
            json!({ "access_token": "a", "token_type": "Bearer", "expires_in": 1.5 }),
        ];
        for input in &tokens {
            assert_eq!(
                rust(parse_oauth_tokens, input),
                upstream("parseOAuthTokens", input),
                "{input}"
            );
        }
    }
}
