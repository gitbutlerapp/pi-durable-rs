//! Port of packages/ai/src/auth/types.ts at upstream 0b251093e.
//!
//! Deviations:
//! - A rejected promise is an `AuthError`, a boxed error. Callers downcast it, as upstream checks `instanceof`.
//! - `OAuthCredential`'s `type: "oauth"` tag lives on `Credential`, the stored shape. A bare `OAuthCredential`
//!   serializes without it. `[key: string]: unknown` is `extra`, flattened into the same JSON object.
//! - `ApiKeyAuth` and `OAuthAuth` are structs of shared closures, like upstream's object literals. Optional methods
//!   (`login`, `check`) are `Option`s.
//! - `AuthContext` and `CredentialStore` are traits. `CredentialStore::modify` and `delete` return a boxed future
//!   instead of being `async fn`, so a store can queue the write when it is called, as upstream's synchronous
//!   `enqueue` does, not when the future is first polled.

use std::error::Error;
use std::fmt;
use std::sync::Arc;

use futures::future::BoxFuture;
use indexmap::IndexMap;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use pi_js::abort::{AbortReason, AbortSignal};

use crate::types::{ProviderEnv, ProviderHeaders};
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
}

/// OAuth token data returned by extension compatibility flows.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct OAuthCredentials {
    pub refresh: String,
    pub access: String,
    pub expires: f64,
    /// `[key: string]: unknown`: provider-specific fields such as GitHub Copilot's `enterpriseUrl`.
    #[serde(flatten)]
    pub extra: IndexMap<String, Value>,
}

/// Stored canonical OAuth credential.
pub type OAuthCredential = OAuthCredentials;

/// One type-tagged credential per provider — the shape of today's auth.json.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum Credential {
    #[serde(rename = "api_key")]
    ApiKey(ApiKeyCredential),
    #[serde(rename = "oauth")]
    OAuth(OAuthCredential),
}

impl Credential {
    /// `credential.type`.
    pub fn type_(&self) -> AuthType {
        match self {
            Credential::ApiKey(_) => AuthType::ApiKey,
            Credential::OAuth(_) => AuthType::OAuth,
        }
    }
}

/// Non-secret credential metadata for account/status enumeration.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CredentialInfo {
    pub provider_id: String,
    #[serde(rename = "type")]
    pub type_: AuthType,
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
}

/// Normalized interaction passed to provider login implementations.
#[derive(Clone)]
pub struct ProviderAuthInteraction {
    pub signal: AbortSignal,

    pub prompt: AuthPromptFn,
    pub notify: AuthNotifyFn,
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
        let credential: Credential = serde_json::from_value(json.clone()).unwrap();
        let Credential::OAuth(oauth) = &credential else {
            panic!("expected an oauth credential")
        };
        assert_eq!(oauth.extra["enterpriseUrl"], "company.ghe.com");
        assert_eq!(serde_json::to_value(&credential).unwrap(), json);

        let api_key = Credential::ApiKey(ApiKeyCredential {
            key: Some("k".into()),
            env: None,
        });
        assert_eq!(
            serde_json::to_value(&api_key).unwrap(),
            serde_json::json!({ "type": "api_key", "key": "k" })
        );
        assert_eq!(api_key.type_(), AuthType::ApiKey);
    }

    #[test]
    fn events_use_upstream_tags_and_field_names() {
        let event = AuthEvent::DeviceCode {
            user_code: "ABCD".into(),
            verification_uri: "https://example.com".into(),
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
