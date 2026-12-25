//! - Errors are `AuthError`s, boxed errors. Callers downcast them.
//! - `OAuthCredential`'s `type: "oauth"` tag lives on `Credential`, the stored shape. A bare `OAuthCredential`
//!   serializes without it. Keys a stored entry has besides the modelled ones are in `extra`, flattened into the
//!   same JSON object; an `ApiKeyCredential` has an `extra` too.
//! - A credential keeps the order of its keys, `type` among them, in a [`CredentialKeyOrder`]: a struct has one
//!   field order, and auth.json, shared with the TypeScript app, has the key order of the object the code that
//!   built a credential wrote (OpenAI Codex writes `access` before `refresh`, Anthropic `refresh` first). A
//!   credential read from JSON keeps the order it was read in.
//! - `Credential::Unknown` holds an entry that is no valid credential of the two types (another `type`, a missing or
//!   mistyped field, no object) and hands it on unchanged. Code that switches on `type` treats it as a credential
//!   of another type, also one of type `oauth` with a missing field. `CredentialInfo.type` is a [`CredentialType`],
//!   which can hold such an entry's `type` or its absence.
//! - `ApiKeyAuth` and `OAuthAuth` are structs of shared closures. Optional methods (`login`, `check`) are `Option`s.
//! - `AuthContext` and `CredentialStore` are traits. `CredentialStore::modify` and `delete` return a boxed future
//!   instead of being `async fn`, so a store can queue the write when it is called, not when the future is first
//!   polled.

use std::error::Error;
use std::fmt;
use std::sync::Arc;

use futures::future::BoxFuture;
use indexmap::IndexMap;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use pi_durable_rs_js::abort::{AbortReason, AbortSignal};

use crate::types::{JsonObject, ProviderEnv, ProviderHeaders};
use crate::utils::abort::race_with_abort_signal;

/// A rejection from an auth operation, a store or a flow: any error, as JavaScript throws any value.
pub type AuthError = Box<dyn Error + Send + Sync + 'static>;

/// `new Error(message)`: an auth error with only a message.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
pub struct AuthMessageError(pub String);

/// An `AuthError` with only a message.
pub fn auth_error(message: impl Into<String>) -> AuthError {
    Box::new(AuthMessageError(message.into()))
}

/// `throw signal.reason`: the rejection of an operation whose signal aborted. Its text is the reason's, and its
/// `source()` is the reason when that is an error.
#[derive(Clone, Debug)]
pub struct AbortedError(pub AbortReason);

impl fmt::Display for AbortedError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.0, f)
    }
}

impl Error for AbortedError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        self.0
            .as_error()
            .map(|error| error as &(dyn Error + 'static))
    }
}

/// An `AuthError` that rejects with `reason`.
pub fn aborted_error(reason: AbortReason) -> AuthError {
    Box::new(AbortedError(reason))
}

/// `signal.throwIfAborted()` in an auth operation.
pub fn throw_if_aborted(signal: &AbortSignal) -> Result<(), AuthError> {
    signal.throw_if_aborted().map_err(aborted_error)
}

enum Raced {
    Operation(AuthError),
    Aborted(AbortReason),
}

impl From<AbortReason> for Raced {
    fn from(reason: AbortReason) -> Self {
        Raced::Aborted(reason)
    }
}

/// `raceWithAbortSignal(operation, signal)` for an auth operation.
pub async fn race_with_signal<T>(
    operation: impl std::future::Future<Output = Result<T, AuthError>>,
    signal: &AbortSignal,
) -> Result<T, AuthError> {
    race_with_abort_signal(async { operation.await.map_err(Raced::Operation) }, signal)
        .await
        .map_err(|raced| match raced {
            Raced::Operation(error) => error,
            Raced::Aborted(reason) => aborted_error(reason),
        })
}

/// Request auth for a single model request. If a value cannot be expressed as
/// `apiKey`, `headers`, or `baseUrl`, it is provider config, not auth.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelAuth {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub api_key: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub headers: Option<ProviderHeaders>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub base_url: Option<String>,
}

/// Stored api-key credential. `env` holds provider-scoped environment/config
/// values such as Cloudflare account/gateway ids.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct ApiKeyCredential {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub key: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub env: Option<ProviderEnv>,
    /// Keys a stored api-key credential has besides these.
    #[serde(flatten)]
    pub extra: CredentialExtra,
    /// The order of the stored object's keys (module docs).
    #[serde(skip)]
    pub key_order: CredentialKeyOrder,
}

/// The keys a stored credential has besides the ones its type models. Their values nest as deep as `JSON.parse`
/// reads, deeper than `Value`'s recursive clone and drop fit on the stack, so they are copied with
/// `pi_durable_rs_js::depth::clone_value` and dropped with `pi_durable_rs_js::drop_deep`.
#[derive(Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct CredentialExtra(pub IndexMap<String, Value>);

impl Clone for CredentialExtra {
    fn clone(&self) -> CredentialExtra {
        CredentialExtra(
            self.0
                .iter()
                .map(|(key, value)| (key.clone(), pi_durable_rs_js::depth::clone_value(value)))
                .collect(),
        )
    }
}

impl Drop for CredentialExtra {
    fn drop(&mut self) {
        for (_, value) in std::mem::take(&mut self.0) {
            pi_durable_rs_js::drop_deep(value);
        }
    }
}

impl std::ops::Deref for CredentialExtra {
    type Target = IndexMap<String, Value>;

    fn deref(&self) -> &IndexMap<String, Value> {
        &self.0
    }
}

impl std::ops::DerefMut for CredentialExtra {
    fn deref_mut(&mut self) -> &mut IndexMap<String, Value> {
        &mut self.0
    }
}

impl FromIterator<(String, Value)> for CredentialExtra {
    fn from_iter<I: IntoIterator<Item = (String, Value)>>(entries: I) -> CredentialExtra {
        CredentialExtra(entries.into_iter().collect())
    }
}

/// OAuth token data returned by extension compatibility flows.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct OAuthCredentials {
    pub refresh: String,
    pub access: String,
    pub expires: f64,
    /// `[key: string]: unknown`: provider-specific fields such as GitHub Copilot's `enterpriseUrl`.
    #[serde(flatten)]
    pub extra: CredentialExtra,
    /// The order of the stored object's keys (module docs).
    #[serde(skip)]
    pub key_order: CredentialKeyOrder,
}

/// Stored canonical OAuth credential.
pub type OAuthCredential = OAuthCredentials;

/// The order of a credential's keys, `type` among them, as the JavaScript object it stands for had them.
///
/// A credential writes the keys its order lists first, in that order, then the others: `type`, its fields in
/// declaration order, then `extra`. Absent optional fields are left out wherever they are listed. Equality ignores
/// the order.
#[derive(Clone, Debug, Default)]
pub struct CredentialKeyOrder(Option<Arc<[String]>>);

impl CredentialKeyOrder {
    pub fn new<'a>(keys: impl IntoIterator<Item = &'a str>) -> Self {
        Self(Some(keys.into_iter().map(str::to_owned).collect()))
    }

    /// Write `fields`, a credential's keys in their default order, in this order.
    fn order(&self, mut fields: JsonObject) -> JsonObject {
        let Some(keys) = &self.0 else {
            return fields;
        };
        let mut ordered = JsonObject::new();
        for key in keys.iter() {
            if let Some(value) = fields.shift_remove(key) {
                ordered.insert(key.clone(), value);
            }
        }
        ordered.extend(fields);
        ordered
    }
}

impl PartialEq for CredentialKeyOrder {
    /// Always equal: key order is not part of a credential's value.
    fn eq(&self, _other: &Self) -> bool {
        true
    }
}

/// One type-tagged credential per provider — the shape of today's auth.json.
#[derive(Clone, Debug, PartialEq)]
pub enum Credential {
    ApiKey(ApiKeyCredential),
    OAuth(OAuthCredential),
    /// A stored entry that is neither: another `type`, a missing field or one of another JSON type than these
    /// model, or no object at all, handed on unchanged. Code that switches on `type` sends it down the branch of a
    /// credential of another type, also when its `type` is `oauth` or `api_key`, since the typed credentials cannot
    /// hold its fields. The entry nests as deep as `JSON.parse` reads, so it is held in a `DropDeep`.
    Unknown(pi_durable_rs_js::DropDeep),
}

impl Credential {
    /// `credential.type`.
    pub fn type_(&self) -> CredentialType {
        match self {
            Credential::ApiKey(_) => CredentialType::ApiKey,
            Credential::OAuth(_) => CredentialType::OAuth,
            Credential::Unknown(value) => {
                CredentialType::from_value(value.as_object().and_then(|object| object.get("type")))
            }
        }
    }

    /// The credential an auth.json entry stands for. An object of type `api_key` or `oauth` whose fields have the
    /// JSON types these model is that credential, keeping the order of its keys and the keys it does not model.
    ///
    /// The fields move into the credential uncopied, so an entry that nests
    /// as deep as `JSON.parse` reads is neither copied nor dropped recursively here.
    pub fn from_json(value: Value) -> Credential {
        let Value::Object(object) = value else {
            return Credential::Unknown(pi_durable_rs_js::DropDeep(value));
        };
        let modelled = match object.get("type").and_then(Value::as_str) {
            Some("api_key") => {
                object.get("key").is_none_or(Value::is_string)
                    && match object.get("env") {
                        None => true,
                        Some(Value::Object(env)) => env.values().all(Value::is_string),
                        Some(_) => false,
                    }
            }
            Some("oauth") => {
                object.get("refresh").is_some_and(Value::is_string)
                    && object.get("access").is_some_and(Value::is_string)
                    && object.get("expires").is_some_and(Value::is_number)
            }
            _ => false,
        };
        if !modelled {
            return Credential::Unknown(pi_durable_rs_js::DropDeep(Value::Object(object)));
        }
        let key_order = CredentialKeyOrder::new(object.keys().map(String::as_str));
        let mut fields = object;
        let type_ = fields.shift_remove("type");
        let string = |value: Option<Value>| match value {
            Some(Value::String(text)) => Some(text),
            _ => None,
        };
        if type_.as_ref().and_then(Value::as_str) == Some("api_key") {
            let key = string(fields.shift_remove("key"));
            let env = match fields.shift_remove("env") {
                Some(Value::Object(env)) => Some(
                    env.into_iter()
                        .filter_map(|(name, value)| string(Some(value)).map(|value| (name, value)))
                        .collect(),
                ),
                _ => None,
            };
            Credential::ApiKey(ApiKeyCredential {
                key,
                env,
                extra: fields.into_iter().collect(),
                key_order,
            })
        } else {
            let refresh = string(fields.shift_remove("refresh")).unwrap_or_default();
            let access = string(fields.shift_remove("access")).unwrap_or_default();
            let expires = fields
                .shift_remove("expires")
                .and_then(|expires| expires.as_f64())
                .unwrap_or_default();
            Credential::OAuth(OAuthCredential {
                refresh,
                access,
                expires,
                extra: fields.into_iter().collect(),
                key_order,
            })
        }
    }

    /// The JSON object this credential stands for, in its key order.
    ///
    /// Built member by member, as serde's derive writes the fields, but with the members it does not model copied
    /// by `pi_durable_rs_js::depth::clone_value`: an auth.json entry nests as deep as `JSON.parse` reads, deeper than
    /// `serde_json::to_value`'s recursion fits on the stack.
    pub fn to_json(&self) -> Value {
        let tagged = |type_: &str,
                      fields: JsonObject,
                      extra: &IndexMap<String, Value>,
                      key_order: &CredentialKeyOrder| {
            let mut object = JsonObject::new();
            object.insert("type".into(), Value::String(type_.into()));
            object.extend(fields);
            for (key, value) in extra {
                object.insert(key.clone(), pi_durable_rs_js::depth::clone_value(value));
            }
            Value::Object(key_order.order(object))
        };
        match self {
            Credential::ApiKey(credential) => {
                let mut fields = JsonObject::new();
                if let Some(key) = &credential.key {
                    fields.insert("key".into(), Value::String(key.clone()));
                }
                if let Some(env) = &credential.env {
                    fields.insert("env".into(), serde_json::to_value(env).unwrap_or_default());
                }
                tagged("api_key", fields, &credential.extra, &credential.key_order)
            }
            Credential::OAuth(credential) => {
                let mut fields = JsonObject::new();
                fields.insert("refresh".into(), Value::String(credential.refresh.clone()));
                fields.insert("access".into(), Value::String(credential.access.clone()));
                fields.insert(
                    "expires".into(),
                    serde_json::to_value(credential.expires).unwrap_or_default(),
                );
                tagged("oauth", fields, &credential.extra, &credential.key_order)
            }
            Credential::Unknown(value) => pi_durable_rs_js::depth::clone_value(value),
        }
    }
}

impl Serialize for Credential {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.to_json().serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for Credential {
    /// Reads any JSON value, as `Credential::from_json` does.
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        Ok(Credential::from_json(Value::deserialize(deserializer)?))
    }
}

/// `credential.type`: one of the two types this port models, or the value of an entry of another type, `None`
/// when it has no `type` (`undefined`, which JSON leaves out).
#[derive(Clone, Debug, PartialEq)]
pub enum CredentialType {
    ApiKey,
    OAuth,
    Other(Option<Value>),
}

impl CredentialType {
    fn from_value(value: Option<&Value>) -> Self {
        match value {
            Some(Value::String(type_)) if type_ == "api_key" => CredentialType::ApiKey,
            Some(Value::String(type_)) if type_ == "oauth" => CredentialType::OAuth,
            value => CredentialType::Other(value.cloned()),
        }
    }

    /// `type === undefined`.
    pub fn is_undefined(&self) -> bool {
        matches!(self, CredentialType::Other(None))
    }
}

impl From<AuthType> for CredentialType {
    fn from(type_: AuthType) -> Self {
        match type_ {
            AuthType::ApiKey => CredentialType::ApiKey,
            AuthType::OAuth => CredentialType::OAuth,
        }
    }
}

impl Serialize for CredentialType {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            CredentialType::ApiKey => serializer.serialize_str("api_key"),
            CredentialType::OAuth => serializer.serialize_str("oauth"),
            CredentialType::Other(value) => value.serialize(serializer),
        }
    }
}

impl<'de> Deserialize<'de> for CredentialType {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        Ok(CredentialType::from_value(Some(&Value::deserialize(
            deserializer,
        )?)))
    }
}

/// Non-secret credential metadata for account/status enumeration.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CredentialInfo {
    pub provider_id: String,
    #[serde(
        rename = "type",
        default = "undefined_credential_type",
        skip_serializing_if = "CredentialType::is_undefined"
    )]
    pub type_: CredentialType,
}

fn undefined_credential_type() -> CredentialType {
    CredentialType::Other(None)
}

/// Optional cancellation for public auth and credential operations.
#[derive(Clone, Debug, Default)]
pub struct AuthOperationOptions {
    pub signal: Option<AbortSignal>,
}

/// The `fn` of `CredentialStore::modify`: sees the current credential and returns the new one, or `None` to leave
/// the entry unchanged.
pub type ModifyCredentialFn = Box<
    dyn FnOnce(Option<Credential>) -> BoxFuture<'static, Result<Option<Credential>, AuthError>>
        + Send,
>;

/// App-owned credential storage, keyed by `Provider.id`, one credential per
/// provider. `modify` is the only write path, so every mutation is a
/// serialized read-modify-write; `Models.getAuth()` runs OAuth refresh inside
/// `modify` so concurrent requests cannot double-refresh a rotated token. The
/// app persists a credential after login via
/// `modify(provider.id, async () => credential)`. Login/logout orchestration
/// is app-owned.
///
/// Error semantics: `read` resolves `undefined` for missing entries. Methods
/// reject only on storage failure; `Models` wraps such rejections in
/// `ModelsError` with code "auth". Best-effort stores that serve an in-memory
/// view and record persistence errors internally (like coding-agent's
/// AuthStorage) are valid implementations.
#[async_trait::async_trait]
pub trait CredentialStore: Send + Sync {
    /// Read the stored credential, possibly expired. Display/status use;
    /// resolved request auth comes from `Models.getAuth()`.
    async fn read(
        &self,
        provider_id: &str,
        options: AuthOperationOptions,
    ) -> Result<Option<Credential>, AuthError>;

    /// List stored credential metadata without resolving or exposing secrets.
    /// Implementations must not execute configured API-key commands while listing.
    async fn list(&self, options: AuthOperationOptions) -> Result<Vec<CredentialInfo>, AuthError>;

    /// Serialized write — the only write path. `fn` sees the current credential
    /// because correct writes (refresh, login-during-refresh) depend on it;
    /// return the new credential, or undefined to leave the entry unchanged.
    /// Mutual exclusion per provider id, cross-process too where the backing
    /// store supports it (e.g. a file lock). Resolves with the post-write
    /// credential. Rejections from `fn` propagate.
    fn modify(
        &self,
        provider_id: &str,
        f: ModifyCredentialFn,
        options: AuthOperationOptions,
    ) -> BoxFuture<'static, Result<Option<Credential>, AuthError>>;

    /// Remove a credential (logout). Implementations serialize this against `modify`.
    fn delete(
        &self,
        provider_id: &str,
        options: AuthOperationOptions,
    ) -> BoxFuture<'static, Result<(), AuthError>>;
}

/// Environment access for auth resolution. Injectable for tests and browsers.
#[async_trait::async_trait]
pub trait AuthContext: Send + Sync {
    async fn env(&self, name: &str) -> Option<String>;
    /// Check whether a file exists. Supports a leading `~`. Always false in browsers.
    async fn file_exists(&self, path: &str) -> bool;
}

/// Result of resolving auth for a model.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct AuthResult {
    pub auth: ModelAuth,
    /// Provider-scoped environment/config values resolved from credentials and ambient context.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub env: Option<ProviderEnv>,
    /// Human-readable label for status UI: "ANTHROPIC_API_KEY", "OAuth", "~/.aws/credentials".
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuthCheck {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,
    #[serde(rename = "type")]
    pub type_: AuthType,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum AuthType {
    #[serde(rename = "api_key")]
    ApiKey,
    #[serde(rename = "oauth")]
    OAuth,
}

impl AuthType {
    pub fn as_str(self) -> &'static str {
        match self {
            AuthType::ApiKey => "api_key",
            AuthType::OAuth => "oauth",
        }
    }
}

/// One option of a `select` prompt.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuthSelectOption {
    pub id: String,
    pub label: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
}

/// The prompt itself, `AuthPrompt` without its `signal`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum AuthPromptKind {
    Text {
        message: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        placeholder: Option<String>,
    },
    Secret {
        message: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        placeholder: Option<String>,
    },
    Select {
        message: String,
        options: Vec<AuthSelectOption>,
        /// The option an app may pick without asking (one of `options`' ids), e.g. a browser login over a headless
        /// one; a CLI may preselect it. Apps that ignore it ask as before.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        default: Option<String>,
    },
    ManualCode {
        message: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        placeholder: Option<String>,
    },
}

/// Prompt shown to the user during login. `signal` lets the flow cancel a
/// pending prompt when an out-of-band event resolves the step, e.g. a
/// `manual_code` prompt raced against a callback server, aborted when the
/// callback wins.
#[derive(Clone, Debug)]
pub struct AuthPrompt {
    pub signal: Option<AbortSignal>,
    pub kind: AuthPromptKind,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuthInfoLink {
    pub url: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum AuthEvent {
    Info {
        message: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        links: Option<Vec<AuthInfoLink>>,
    },
    AuthUrl {
        url: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        instructions: Option<String>,
    },
    #[serde(rename_all = "camelCase")]
    DeviceCode {
        user_code: String,
        verification_uri: String,
        /// `verification_uri` with the code filled in, for a link or a QR code, when the provider names one.
        #[serde(skip_serializing_if = "Option::is_none")]
        verification_uri_complete: Option<String>,
        /// Offer best-effort browser opening on user confirmation. Defaults to true; clients may ignore it.
        #[serde(skip_serializing_if = "Option::is_none")]
        open_browser_on_confirm: Option<bool>,
        /// Offer copying of userCode on user confirmation, replacing the clipboard. Defaults to true.
        #[serde(skip_serializing_if = "Option::is_none")]
        copy_code_on_confirm: Option<bool>,
        #[serde(skip_serializing_if = "Option::is_none")]
        interval_seconds: Option<f64>,
        #[serde(skip_serializing_if = "Option::is_none")]
        expires_in_seconds: Option<f64>,
    },
    Progress {
        message: String,
    },
}

/// Addresses a login flow can send the browser back to, as its provider accepts them.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum AuthRedirectAccepts {
    /// Only this address, e.g. `http://localhost:1455/auth/callback` registered for OpenAI Codex.
    Exact { uri: String },
    /// Any `http://localhost` or `http://127.0.0.1` address with an explicit port; with `path`, only that path.
    Loopback {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        path: Option<String>,
    },
    /// Any `https` address, or a loopback address as for `Loopback`.
    Any,
}

/// A login flow's request to the app to catch the browser's redirect for it.
#[derive(Clone, Debug)]
pub struct AuthRedirectRequest {
    /// The addresses the provider accepts to send the browser back to; the app's [`AuthRedirect::uri`] is one of
    /// them.
    pub accepts: AuthRedirectAccepts,
    /// The `state` the redirect carries; absent when the provider sends none. The app catches only a redirect with
    /// this `state`; the flow checks it again.
    pub state: Option<String>,
    /// Aborted once the flow no longer waits for the redirect (it arrived, the code was pasted, the login failed or
    /// was cancelled): stop catching.
    pub signal: AbortSignal,
}

/// `wait()` of an [`AuthRedirect`].
pub type AuthRedirectWaitFn =
    Arc<dyn Fn() -> BoxFuture<'static, Result<String, AuthError>> + Send + Sync>;

/// A redirect the app catches for a login flow.
#[derive(Clone)]
pub struct AuthRedirect {
    /// The address the flow puts into the authorization request; one of the request's `accepts`.
    pub uri: String,
    /// Resolves with the full address the browser reached (with `code` and `state`, or `error`), as a pasted
    /// redirect URL would give it. Rejects when the app can no longer catch it; the login then fails.
    pub wait: AuthRedirectWaitFn,
}

impl AuthRedirect {
    /// Wait for the redirect with the `wait` function: resolves with the full address the browser reached, or rejects
    /// when the app can no longer catch it.
    pub fn wait(&self) -> BoxFuture<'static, Result<String, AuthError>> {
        (self.wait)()
    }
}

impl fmt::Debug for AuthRedirect {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AuthRedirect")
            .field("uri", &self.uri)
            .finish_non_exhaustive()
    }
}

/// `catchRedirect()` of an interaction.
pub type AuthCatchRedirectFn = Arc<
    dyn Fn(AuthRedirectRequest) -> BoxFuture<'static, Result<Option<AuthRedirect>, AuthError>>
        + Send
        + Sync,
>;

/// `prompt()` of an interaction.
pub type AuthPromptFn =
    Arc<dyn Fn(AuthPrompt) -> BoxFuture<'static, Result<String, AuthError>> + Send + Sync>;
/// `notify()` of an interaction.
pub type AuthNotifyFn = Arc<dyn Fn(AuthEvent) + Send + Sync>;

/// Login interaction callbacks serving both api-key and OAuth flows.
///
/// `prompt()` returns the entered/selected string (`select` returns the option
/// id). Rejects on cancel/abort. `signal` aborts the whole login flow;
/// per-prompt cancellation uses `AuthPrompt.signal`.
#[derive(Clone)]
pub struct AuthInteraction {
    pub signal: Option<AbortSignal>,

    pub prompt: AuthPromptFn,
    pub notify: AuthNotifyFn,

    /// Optional: the app catches the browser's redirect for a browser sign-in itself, e.g. on its own web server
    /// when the browser cannot reach the flow's loopback listener. Answers `None` when it cannot for this request;
    /// the flow then listens itself, as without this member. Pasting the redirect URL stays possible either way.
    pub catch_redirect: Option<AuthCatchRedirectFn>,
}

/// Normalized interaction passed to provider login implementations.
#[derive(Clone)]
pub struct ProviderAuthInteraction {
    pub signal: AbortSignal,

    pub prompt: AuthPromptFn,
    pub notify: AuthNotifyFn,
    /// As [`AuthInteraction::catch_redirect`].
    pub catch_redirect: Option<AuthCatchRedirectFn>,
}

impl ProviderAuthInteraction {
    /// `interaction.prompt(prompt)`.
    pub fn prompt(&self, prompt: AuthPrompt) -> BoxFuture<'static, Result<String, AuthError>> {
        (self.prompt)(prompt)
    }

    /// `interaction.notify(event)`.
    pub fn notify(&self, event: AuthEvent) {
        (self.notify)(event)
    }
}

impl fmt::Debug for ProviderAuthInteraction {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ProviderAuthInteraction")
            .field("signal", &self.signal)
            .finish_non_exhaustive()
    }
}

/// The input of `ApiKeyAuth.check()` and `ApiKeyAuth.resolve()`.
#[derive(Clone)]
pub struct ApiKeyAuthInput {
    pub ctx: Arc<dyn AuthContext>,
    pub credential: Option<ApiKeyCredential>,
    pub signal: AbortSignal,
}

pub type ApiKeyLoginFn = Arc<
    dyn Fn(ProviderAuthInteraction) -> BoxFuture<'static, Result<ApiKeyCredential, AuthError>>
        + Send
        + Sync,
>;
pub type ApiKeyCheckFn = Arc<
    dyn Fn(ApiKeyAuthInput) -> BoxFuture<'static, Result<Option<AuthCheck>, AuthError>>
        + Send
        + Sync,
>;
pub type ApiKeyResolveFn = Arc<
    dyn Fn(ApiKeyAuthInput) -> BoxFuture<'static, Result<Option<AuthResult>, AuthError>>
        + Send
        + Sync,
>;

/// Api-key auth: stored key/provider env plus ambient sources (env vars, AWS
/// profiles, ADC files). Ambient-only providers omit `login`.
#[derive(Clone)]
pub struct ApiKeyAuth {
    /// Display name, e.g. "Anthropic API key".
    pub name: String,

    /// Interactive setup (prompt for key/provider env). Absent = ambient-only.
    pub login: Option<ApiKeyLoginFn>,

    /// Optional side-effect-free availability check. Use this when `resolve()` may
    /// execute commands or perform other request-time work. Missing means Models
    /// checks availability by resolving auth.
    pub check: Option<ApiKeyCheckFn>,

    /// Resolve auth from the stored credential and/or ambient sources, merging
    /// per field (`credential.key ?? env("...")`, `credential.env?.NAME ?? env("...")`).
    /// undefined = not configured. Resolution is provider-scoped; model-specific
    /// endpoint preparation happens after auth has been resolved.
    pub resolve: ApiKeyResolveFn,
}

impl fmt::Debug for ApiKeyAuth {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ApiKeyAuth")
            .field("name", &self.name)
            .field("login", &self.login.is_some())
            .field("check", &self.check.is_some())
            .finish_non_exhaustive()
    }
}

/// App-supplied context for `Models.login`.
#[derive(Clone, Default)]
pub struct LoginOptions {
    /// Returns the stable ID of this app installation, e.g. sent to OpenAI as its
    /// agent host ID. Called only by login flows that need it, so apps can create
    /// the ID on first use and must return the same ID on every later call.
    pub get_device_id: Option<Arc<dyn Fn() -> String + Send + Sync>>,
    /// Name this app introduces itself with during login, e.g. OpenAI's agent name hint and
    /// Codex originator. Defaults to pi's own name.
    pub agent_name: Option<String>,
}

pub type OAuthLoginFn = Arc<
    dyn Fn(
            ProviderAuthInteraction,
            Option<LoginOptions>,
        ) -> BoxFuture<'static, Result<OAuthCredential, AuthError>>
        + Send
        + Sync,
>;
pub type OAuthRefreshFn = Arc<
    dyn Fn(OAuthCredential, AbortSignal) -> BoxFuture<'static, Result<OAuthCredential, AuthError>>
        + Send
        + Sync,
>;
pub type OAuthToAuthFn =
    Arc<dyn Fn(OAuthCredential) -> BoxFuture<'static, Result<ModelAuth, AuthError>> + Send + Sync>;

/// OAuth auth. The `refresh`/`toAuth` split lets `Models` own the locked
/// refresh pattern: `refresh` produces a credential, `toAuth` derives request
/// auth from whatever credential ends up stored.
#[derive(Clone)]
pub struct OAuthAuth {
    /// Display name, e.g. "Anthropic (Claude Pro/Max)".
    pub name: String,

    /// Whether access through this auth method is backed by a provider subscription.
    pub is_subscription: Option<bool>,

    /// Selector label for the OAuth login option, e.g. "Sign in with SuperGrok or X Premium".
    pub login_label: Option<String>,

    /// Text shown after a successful sign-in, e.g. "Google AI Ultra plan connected". Default: "Logged in to <provider>".
    pub signed_in_label: Option<String>,

    pub login: OAuthLoginFn,

    /// Exchange the refresh token. Network call; throws on failure
    /// (invalid_grant etc.). `Models` runs this under the store lock.
    pub refresh: OAuthRefreshFn,

    /// Side-effect-free derivation of request auth from a valid credential.
    /// Covers per-credential baseUrl (GitHub Copilot). Async so lazy wrappers
    /// can load the implementation on first use.
    pub to_auth: OAuthToAuthFn,
}

impl OAuthAuth {
    /// `oauth.login(interaction, options)`.
    pub fn login(
        &self,
        interaction: ProviderAuthInteraction,
        options: Option<LoginOptions>,
    ) -> BoxFuture<'static, Result<OAuthCredential, AuthError>> {
        (self.login)(interaction, options)
    }

    /// `oauth.refresh(credential, signal)`.
    pub fn refresh(
        &self,
        credential: OAuthCredential,
        signal: AbortSignal,
    ) -> BoxFuture<'static, Result<OAuthCredential, AuthError>> {
        (self.refresh)(credential, signal)
    }

    /// `oauth.toAuth(credential)`.
    pub fn to_auth(
        &self,
        credential: OAuthCredential,
    ) -> BoxFuture<'static, Result<ModelAuth, AuthError>> {
        (self.to_auth)(credential)
    }
}

impl fmt::Debug for OAuthAuth {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OAuthAuth")
            .field("name", &self.name)
            .field("is_subscription", &self.is_subscription)
            .field("login_label", &self.login_label)
            .field("signed_in_label", &self.signed_in_label)
            .finish_non_exhaustive()
    }
}

/// Provider auth. At least one of `apiKey`/`oauth` must be present: even
/// ambient-credential providers and keyless local servers provide `apiKey`
/// auth whose `resolve()` reports whether the provider is configured.
#[derive(Clone, Debug, Default)]
pub struct ProviderAuth {
    pub api_key: Option<ApiKeyAuth>,
    pub oauth: Option<OAuthAuth>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn credentials_keep_the_auth_json_shape() {
        let json = serde_json::json!({
            "type": "oauth",
            "refresh": "r",
            "access": "a",
            "expires": 1.5,
            "enterpriseUrl": "company.ghe.com"
        });
        let credential: Credential = pi_durable_rs_js::from_value(json.clone()).unwrap();
        let Credential::OAuth(oauth) = &credential else {
            panic!("expected an oauth credential")
        };
        assert_eq!(oauth.extra["enterpriseUrl"], "company.ghe.com");
        assert_eq!(serde_json::to_value(&credential).unwrap(), json);

        let api_key = Credential::ApiKey(ApiKeyCredential {
            key: Some("k".into()),
            ..ApiKeyCredential::default()
        });
        assert_eq!(
            serde_json::to_value(&api_key).unwrap(),
            serde_json::json!({ "type": "api_key", "key": "k" })
        );
        assert_eq!(api_key.type_(), CredentialType::ApiKey);
    }

    #[test]
    fn credentials_write_their_keys_in_the_order_they_were_read() {
        let text = r#"{"access":"a","type":"oauth","expires":5,"refresh":"r","enterpriseUrl":"e"}"#;
        let credential: Credential = serde_json::from_str(text).unwrap();
        assert_eq!(credential.type_(), CredentialType::OAuth);
        assert_eq!(pi_durable_rs_js::stringify(&credential.to_json()), text);

        let text = r#"{"label":"L","key":"k","type":"api_key"}"#;
        let credential: Credential = serde_json::from_str(text).unwrap();
        let Credential::ApiKey(api_key) = &credential else {
            panic!("expected an api-key credential")
        };
        assert_eq!(api_key.extra["label"], "L");
        assert_eq!(pi_durable_rs_js::stringify(&credential.to_json()), text);
    }

    #[test]
    fn entries_that_are_no_valid_credential_are_kept_unchanged() {
        for (text, type_) in [
            (
                r#"{"type":"foo","x":1}"#,
                CredentialType::Other(Some("foo".into())),
            ),
            (r#"{"type":"oauth","access":"a"}"#, CredentialType::OAuth),
            (r#"{"type":"api_key","key":5}"#, CredentialType::ApiKey),
            (r#"{"x":1}"#, CredentialType::Other(None)),
            (r#""text""#, CredentialType::Other(None)),
        ] {
            let credential: Credential = serde_json::from_str(text).unwrap();
            assert!(matches!(credential, Credential::Unknown(_)), "{text}");
            assert_eq!(credential.type_(), type_, "{text}");
            assert_eq!(pi_durable_rs_js::stringify(&credential.to_json()), text);
        }
        let info = CredentialInfo {
            provider_id: "p".into(),
            type_: CredentialType::Other(None),
        };
        assert_eq!(
            pi_durable_rs_js::stringify(&serde_json::to_value(&info).unwrap()),
            r#"{"providerId":"p"}"#
        );
    }

    #[test]
    fn a_device_code_event_can_give_the_address_with_the_code_filled_in() {
        let event = AuthEvent::DeviceCode {
            user_code: "ABCD".into(),
            verification_uri: "https://example.com/pair".into(),
            verification_uri_complete: Some("https://example.com/pair?code=ABCD".into()),
            open_browser_on_confirm: None,
            copy_code_on_confirm: None,
            interval_seconds: None,
            expires_in_seconds: None,
        };
        assert_eq!(
            serde_json::to_value(&event).unwrap(),
            serde_json::json!({
                "type": "device_code",
                "userCode": "ABCD",
                "verificationUri": "https://example.com/pair",
                "verificationUriComplete": "https://example.com/pair?code=ABCD",
            })
        );
    }

    #[test]
    fn events_use_typescript_tags_and_field_names() {
        let event = AuthEvent::DeviceCode {
            user_code: "ABCD".into(),
            verification_uri: "https://example.com".into(),
            verification_uri_complete: None,
            open_browser_on_confirm: None,
            copy_code_on_confirm: None,
            interval_seconds: Some(5.0),
            expires_in_seconds: None,
        };
        assert_eq!(
            serde_json::to_value(&event).unwrap(),
            serde_json::json!({
                "type": "device_code",
                "userCode": "ABCD",
                "verificationUri": "https://example.com",
                "intervalSeconds": 5.0
            })
        );
        let prompt = AuthPromptKind::ManualCode {
            message: "paste".into(),
            placeholder: None,
        };
        assert_eq!(
            serde_json::to_value(&prompt).unwrap(),
            serde_json::json!({ "type": "manual_code", "message": "paste" })
        );
    }
}
