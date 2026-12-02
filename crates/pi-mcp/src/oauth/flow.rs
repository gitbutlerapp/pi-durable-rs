//! Port of packages/mcp/src/oauth/flow.ts at upstream 0b251093e.
//!
//! Deviations:
//! - `OAuthClientProvider` is an async trait. Its optional methods have defaults that do what upstream does
//!   when the method is absent (`state`, `client_metadata_document`, `invalidate_credentials`, the discovery
//!   state, `add_client_authentication`). `saveClientInformation` is `save_client_information` with
//!   `saves_client_information`, which says whether the provider has it.
//! - Tokens a refresh returns and tokens given the requested scope carry the key order of upstream's spreads
//!   (`KeyOrder`, types.rs), since they are stored.
//! - `AddClientAuthentication` is synchronous: it changes the headers and parameters it borrows.
//! - `URLSearchParams` is `UrlSearchParams`, a list of pairs with `set` as upstream's.
//! - Requests run through `McpFetch`; `signal` aborts each one (discovery.rs, `fetch_with_signal`).
//! - `adaptOAuthProvider` runs its shared recovery as a tokio task, as a promise runs whether or not anyone
//!   awaits it, and clears `inFlight` when it settles (`InFlight`).

use std::sync::Arc;

use async_trait::async_trait;
use base64::Engine;
use base64::engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD};
use futures::FutureExt;
use futures::future::{BoxFuture, Shared};
use parking_lot::Mutex;
use pi_js::AbortSignal;
use reqwest::header::{HeaderMap, HeaderValue};
use serde_json::Value;
use sha2::{Digest, Sha256};
use url::Url;

use crate::auth_provider::{AuthProvider, McpFetch, UnauthorizedContext};
use crate::oauth::discovery::{
    DiscoverAuthorizationServerMetadataOptions, DiscoverOAuthServerInfoOptions,
    discover_authorization_server_metadata, discover_oauth_server_info, fetch_with_signal,
    join_url, parse_url, parse_www_authenticate, response_json, response_text, select_resource,
};
use crate::oauth::errors::{
    McpOAuthAuthorizationRequiredError, McpOAuthError, OAuthError, OAuthInsecureEndpointError,
    OAuthIssuerMismatchError, OAuthRegistrationError,
};
use crate::oauth::types::{
    AuthorizationServerMetadata, KeyOrder, OAuthClientInformation, OAuthClientInformationFull,
    OAuthClientInformationMixed, OAuthClientMetadata, OAuthDiscoveryState, OAuthServerInfo,
    OAuthTokens, is_http_url, parse_client_information, parse_oauth_tokens,
};
use crate::protocol::jsonrpc::is_object;
use crate::transports::streamable_http::default_fetch;
use crate::transports::transport::McpTransportError;

/// `URLSearchParams`: name-value pairs in order, serialized as `application/x-www-form-urlencoded`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct UrlSearchParams(pub Vec<(String, String)>);

impl UrlSearchParams {
    pub fn new(pairs: &[(&str, &str)]) -> UrlSearchParams {
        UrlSearchParams(
            pairs
                .iter()
                .map(|(name, value)| (name.to_string(), value.to_string()))
                .collect(),
        )
    }

    /// Parses `application/x-www-form-urlencoded` text.
    pub fn parse(text: &str) -> UrlSearchParams {
        UrlSearchParams(
            url::form_urlencoded::parse(text.as_bytes())
                .map(|(name, value)| (name.into_owned(), value.into_owned()))
                .collect(),
        )
    }

    pub fn get(&self, name: &str) -> Option<&str> {
        self.0
            .iter()
            .find(|(key, _)| key == name)
            .map(|(_, value)| value.as_str())
    }

    /// Sets the first pair named `name` and removes the others, or appends one.
    pub fn set(&mut self, name: &str, value: &str) {
        let mut found = false;
        self.0.retain_mut(|(key, existing)| {
            if key != name {
                return true;
            }
            if found {
                return false;
            }
            found = true;
            *existing = value.to_string();
            true
        });
        if !found {
            self.0.push((name.to_string(), value.to_string()));
        }
    }
}

impl std::fmt::Display for UrlSearchParams {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let text = url::form_urlencoded::Serializer::new(String::new())
            .extend_pairs(self.0.iter())
            .finish();
        f.write_str(&text)
    }
}

/// `url.searchParams.set(name, value)`.
pub(crate) fn set_search_param(url: &mut Url, name: &str, value: &str) {
    let mut params = UrlSearchParams(
        url.query_pairs()
            .map(|(name, value)| (name.into_owned(), value.into_owned()))
            .collect(),
    );
    params.set(name, value);
    url.query_pairs_mut().clear().extend_pairs(params.0.iter());
}

/// `url.searchParams.get(name)`.
pub fn search_param(url: &Url, name: &str) -> Option<String> {
    url.query_pairs()
        .find(|(key, _)| key == name)
        .map(|(_, value)| value.into_owned())
}

pub type AddClientAuthentication = Arc<
    dyn Fn(
            &mut HeaderMap,
            &mut UrlSearchParams,
            &Url,
            Option<&AuthorizationServerMetadata>,
        ) -> Result<(), McpOAuthError>
        + Send
        + Sync,
>;

/// A Client ID Metadata Document: an https URL used as `client_id`, and a redirect URI it lists.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OAuthClientMetadataDocument {
    pub url: String,
    pub redirect_url: String,
}

/// What `invalidateCredentials` drops.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InvalidateCredentialsKind {
    All,
    Client,
    Tokens,
    Verifier,
    Discovery,
}

#[async_trait]
pub trait OAuthClientProvider: Send + Sync {
    /// `string | URL`.
    fn redirect_url(&self) -> String;
    fn client_metadata(&self) -> OAuthClientMetadata;
    /// Client ID Metadata Document to identify as instead of registering dynamically, or `None` to
    /// register. Called when no client information is stored; the document is not stored. `metadata` is
    /// `None` when the authorization server has none; check `client_id_metadata_document_supported`.
    fn client_metadata_document(
        &self,
        _metadata: Option<&AuthorizationServerMetadata>,
    ) -> Result<Option<OAuthClientMetadataDocument>, McpOAuthError> {
        Ok(None)
    }
    async fn state(&self) -> Result<Option<String>, McpOAuthError> {
        Ok(None)
    }
    async fn client_information(
        &self,
    ) -> Result<Option<OAuthClientInformationMixed>, McpOAuthError>;
    /// Whether the provider implements `save_client_information` (upstream's method is optional).
    fn saves_client_information(&self) -> bool {
        false
    }
    async fn save_client_information(
        &self,
        _information: OAuthClientInformationMixed,
    ) -> Result<(), McpOAuthError> {
        Err(cannot_persist_client_information())
    }
    async fn tokens(&self) -> Result<Option<OAuthTokens>, McpOAuthError>;
    async fn save_tokens(&self, tokens: OAuthTokens) -> Result<(), McpOAuthError>;
    async fn redirect_to_authorization(&self, url: Url) -> Result<(), McpOAuthError>;
    async fn save_code_verifier(&self, verifier: String) -> Result<(), McpOAuthError>;
    async fn code_verifier(&self) -> Result<String, McpOAuthError>;
    fn add_client_authentication(&self) -> Option<AddClientAuthentication> {
        None
    }
    async fn invalidate_credentials(
        &self,
        _kind: InvalidateCredentialsKind,
    ) -> Result<(), McpOAuthError> {
        Ok(())
    }
    async fn save_discovery_state(&self, _state: OAuthDiscoveryState) -> Result<(), McpOAuthError> {
        Ok(())
    }
    async fn discovery_state(&self) -> Result<Option<OAuthDiscoveryState>, McpOAuthError> {
        Ok(None)
    }
}

fn cannot_persist_client_information() -> McpOAuthError {
    McpOAuthError::message("OAuth client information cannot be persisted")
}

#[derive(Clone, Default)]
pub struct OAuthFlowOptions {
    /// `string | URL`.
    pub server_url: String,
    pub authorization_code: Option<String>,
    /// `iss` parameter of the authorization response that delivered `authorization_code` (RFC 9207).
    pub iss: Option<String>,
    pub scope: Option<String>,
    pub resource_metadata_url: Option<Url>,
    /// Authorization server metadata document to use instead of discovery, for servers that advertise a
    /// wrong authorization server or none. It is trusted as configured. Must use https, except on loopback.
    pub authorization_server_metadata_url: Option<Url>,
    pub fetch: Option<McpFetch>,
    /// Aborts every request of the flow. Requests have no time limit of their own; combine with a timeout as needed.
    pub signal: Option<AbortSignal>,
    pub skip_issuer_validation: bool,
    /// Go straight to the authorization redirect instead of refreshing stored tokens, for example when the
    /// server asks for scopes the current grant lacks (a refresh keeps the old scope).
    pub skip_refresh: bool,
    /// Only refresh the stored tokens: return `Redirect` instead of registering a client or preparing an
    /// authorization request, so a pending authorization (its `state` and PKCE verifier) stays usable.
    pub refresh_only: bool,
    /// With `authorization_code`: the redirect URI the authorization request used. The exchange fails before
    /// sending the code when the flow would send another one (RFC 6749 section 4.1.3 requires the same).
    pub authorization_redirect_url: Option<String>,
}

/// `"AUTHORIZED" | "REDIRECT"`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OAuthFlowResult {
    Authorized,
    Redirect,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ClientAuthMethod {
    ClientSecretBasic,
    ClientSecretPost,
    None,
}

impl ClientAuthMethod {
    fn from_name(name: &str) -> Option<ClientAuthMethod> {
        match name {
            "client_secret_basic" => Some(ClientAuthMethod::ClientSecretBasic),
            "client_secret_post" => Some(ClientAuthMethod::ClientSecretPost),
            "none" => Some(ClientAuthMethod::None),
            _ => None,
        }
    }
}

#[derive(Clone, Default)]
pub struct TokenRequestOptions {
    pub metadata: Option<AuthorizationServerMetadata>,
    pub client_information: OAuthClientInformationMixed,
    pub resource: Option<String>,
    pub add_client_authentication: Option<AddClientAuthentication>,
    pub fetch: Option<McpFetch>,
    pub signal: Option<AbortSignal>,
}

fn loopback(hostname: &str) -> bool {
    hostname == "localhost" || hostname == "127.0.0.1" || hostname == "[::1]" || hostname == "::1"
}

/// The OpenID Connect `application_type` for `redirect_uris` (MCP SEP-837). Without one, OpenID Connect servers
/// assume `web`, which rejects http loopback redirect URIs. Loopback hosts and custom schemes are native (RFC 8252).
fn application_type(redirect_uris: &[String]) -> &'static str {
    let native = redirect_uris.iter().any(|uri| {
        let Ok(url) = Url::parse(uri) else {
            return false;
        };
        (url.scheme() != "http" && url.scheme() != "https")
            || loopback(url.host_str().unwrap_or(""))
    });
    if native { "native" } else { "web" }
}

fn secure_endpoint(value: &str) -> Result<Url, McpOAuthError> {
    let url = parse_url(value)?;
    if url.scheme() != "https" && !loopback(url.host_str().unwrap_or("")) {
        return Err(OAuthInsecureEndpointError::new(url.as_str()).into());
    }
    Ok(url)
}

fn select_client_auth_method(
    information: &OAuthClientInformationMixed,
    supported: &[String],
) -> ClientAuthMethod {
    let hinted = information
        .metadata()
        .and_then(|metadata| metadata.token_endpoint_auth_method.as_deref());
    if let Some(hinted) = hinted.filter(|hinted| !hinted.is_empty())
        && let Some(method) = ClientAuthMethod::from_name(hinted)
        && (supported.is_empty() || supported.iter().any(|item| item == hinted))
    {
        return method;
    }
    let secret = information
        .client_secret()
        .is_some_and(|secret| !secret.is_empty());
    let supports = |name: &str| supported.iter().any(|item| item == name);
    if supported.is_empty() {
        return if secret {
            ClientAuthMethod::ClientSecretBasic
        } else {
            ClientAuthMethod::None
        };
    }
    if secret && supports("client_secret_basic") {
        return ClientAuthMethod::ClientSecretBasic;
    }
    if secret && supports("client_secret_post") {
        return ClientAuthMethod::ClientSecretPost;
    }
    if supports("none") {
        return ClientAuthMethod::None;
    }
    if secret {
        ClientAuthMethod::ClientSecretPost
    } else {
        ClientAuthMethod::None
    }
}

fn apply_client_authentication(
    method: ClientAuthMethod,
    information: &OAuthClientInformation,
    headers: &mut HeaderMap,
    params: &mut UrlSearchParams,
) -> Result<(), McpOAuthError> {
    let secret = information
        .client_secret
        .as_deref()
        .filter(|secret| !secret.is_empty());
    if method == ClientAuthMethod::ClientSecretBasic {
        let Some(secret) = secret else {
            return Err(McpOAuthError::message(
                "client_secret_basic requires a client secret",
            ));
        };
        let credentials = STANDARD.encode(format!("{}:{secret}", information.client_id));
        let value = HeaderValue::from_str(&format!("Basic {credentials}"))
            .map_err(|error| McpOAuthError::message(error.to_string()))?;
        headers.insert("Authorization", value);
    } else {
        params.set("client_id", &information.client_id);
        if method == ClientAuthMethod::ClientSecretPost
            && let Some(secret) = secret
        {
            params.set("client_secret", secret);
        }
    }
    Ok(())
}

struct Pkce {
    verifier: String,
    challenge: String,
}

fn pkce() -> Pkce {
    let mut bytes = [0u8; 32];
    rand::fill(&mut bytes);
    let verifier = URL_SAFE_NO_PAD.encode(bytes);
    let digest = Sha256::digest(verifier.as_bytes());
    Pkce {
        challenge: URL_SAFE_NO_PAD.encode(digest),
        verifier,
    }
}

#[derive(Clone, Default)]
pub struct StartAuthorizationOptions {
    pub metadata: Option<AuthorizationServerMetadata>,
    pub client_information: OAuthClientInformationMixed,
    pub redirect_url: String,
    pub scope: Option<String>,
    pub state: Option<String>,
    pub resource: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StartedAuthorization {
    pub authorization_url: Url,
    pub code_verifier: String,
}

pub async fn start_authorization(
    authorization_server_url: &str,
    options: StartAuthorizationOptions,
) -> Result<StartedAuthorization, McpOAuthError> {
    let metadata = options.metadata.as_ref();
    if let Some(metadata) = metadata
        && !metadata
            .response_types_supported
            .iter()
            .any(|item| item == "code")
    {
        return Err(McpOAuthError::message(
            "Authorization server does not support authorization codes",
        ));
    }
    if let Some(methods) =
        metadata.and_then(|metadata| metadata.code_challenge_methods_supported.as_ref())
        && !methods.iter().any(|item| item == "S256")
    {
        return Err(McpOAuthError::message(
            "Authorization server does not support PKCE S256",
        ));
    }
    let mut url = match metadata {
        Some(metadata) => parse_url(&metadata.authorization_endpoint)?,
        None => join_url("/authorize", authorization_server_url)?,
    };
    // Callers open this URL with the platform URL handler, which also launches files and custom protocols.
    if !is_http_url(&url) {
        return Err(McpOAuthError::message(format!(
            "Invalid authorization endpoint {url}"
        )));
    }
    let Pkce {
        verifier,
        challenge,
    } = pkce();
    set_search_param(&mut url, "response_type", "code");
    set_search_param(
        &mut url,
        "client_id",
        options.client_information.client_id(),
    );
    set_search_param(&mut url, "code_challenge", &challenge);
    set_search_param(&mut url, "code_challenge_method", "S256");
    set_search_param(&mut url, "redirect_uri", &options.redirect_url);
    if let Some(state) = options.state.as_deref().filter(|state| !state.is_empty()) {
        set_search_param(&mut url, "state", state);
    }
    if let Some(scope) = options.scope.as_deref().filter(|scope| !scope.is_empty()) {
        set_search_param(&mut url, "scope", scope);
    }
    if options
        .scope
        .as_deref()
        .is_some_and(|scope| split_whitespace(scope).any(|item| item == "offline_access"))
    {
        set_search_param(&mut url, "prompt", "consent");
    }
    if let Some(resource) = options
        .resource
        .as_deref()
        .filter(|resource| !resource.is_empty())
    {
        set_search_param(&mut url, "resource", resource);
    }
    Ok(StartedAuthorization {
        authorization_url: url,
        code_verifier: verifier,
    })
}

/// `scope.split(/\s+/)`.
fn split_whitespace(text: &str) -> impl Iterator<Item = &str> {
    text.split(pi_js::is_js_whitespace)
}

async fn token_request(
    authorization_server_url: &str,
    options: &TokenRequestOptions,
    mut params: UrlSearchParams,
) -> Result<OAuthTokens, McpOAuthError> {
    let url = secure_endpoint(&match &options.metadata {
        Some(metadata) => metadata.token_endpoint.clone(),
        None => join_url("/token", authorization_server_url)?.to_string(),
    })?;
    let mut headers = HeaderMap::new();
    headers.insert("Accept", HeaderValue::from_static("application/json"));
    headers.insert(
        "content-type",
        HeaderValue::from_static("application/x-www-form-urlencoded"),
    );
    if let Some(resource) = options
        .resource
        .as_deref()
        .filter(|resource| !resource.is_empty())
    {
        params.set("resource", resource);
    }
    if let Some(add_client_authentication) = &options.add_client_authentication {
        add_client_authentication(&mut headers, &mut params, &url, options.metadata.as_ref())?;
    } else {
        apply_client_authentication(
            select_client_auth_method(
                &options.client_information,
                options
                    .metadata
                    .as_ref()
                    .and_then(|metadata| metadata.token_endpoint_auth_methods_supported.as_deref())
                    .unwrap_or(&[]),
            ),
            options.client_information.information(),
            &mut headers,
            &mut params,
        )?;
    }
    let mut request = reqwest::Request::new(reqwest::Method::POST, url);
    *request.headers_mut() = headers;
    *request.body_mut() = Some(params.to_string().into());
    let fetch = options.fetch.clone().unwrap_or_else(default_fetch);
    let signal = options.signal.as_ref();
    let response = fetch_with_signal(&fetch, request, signal).await?;
    let status = response.status();
    let text = response_text(response, signal).await?;
    // The server's JSON nests as deep as `JSON.parse` reads; dropped without recursion.
    let value = pi_js::DropDeep(pi_js::json_parse(&text).unwrap_or(Value::Null));
    // Servers may report OAuth errors with any status, so check the body before the status.
    if let Some(object) = is_object(&value)
        && let Some(Value::String(error)) = object.get("error")
    {
        let description = match object.get("error_description") {
            Some(Value::String(description)) => description.clone(),
            _ => error.clone(),
        };
        let uri = match object.get("error_uri") {
            Some(Value::String(uri)) => Some(uri.clone()),
            _ => None,
        };
        return Err(OAuthError::new(error.clone(), description, uri).into());
    }
    if !status.is_success() {
        return Err(OAuthError::new(
            "server_error",
            format!("HTTP {}: {text}", status.as_u16()),
            None,
        )
        .into());
    }
    parse_oauth_tokens(&value)
}

#[derive(Clone, Default)]
pub struct RegisterClientOptions {
    pub metadata: Option<AuthorizationServerMetadata>,
    pub client_metadata: OAuthClientMetadata,
    pub scope: Option<String>,
    pub fetch: Option<McpFetch>,
    pub signal: Option<AbortSignal>,
}

pub async fn register_client(
    authorization_server_url: &str,
    options: RegisterClientOptions,
) -> Result<OAuthClientInformationFull, McpOAuthError> {
    let endpoint = options
        .metadata
        .as_ref()
        .and_then(|metadata| metadata.registration_endpoint.clone());
    if options.metadata.is_some() && endpoint.is_none() {
        return Err(McpOAuthError::message(
            "Authorization server does not support dynamic client registration",
        ));
    }
    let url = match endpoint {
        Some(endpoint) => parse_url(&endpoint)?,
        None => join_url("/register", authorization_server_url)?,
    };
    let mut body = match serde_json::to_value(&options.client_metadata) {
        Ok(Value::Object(body)) => body,
        _ => serde_json::Map::new(),
    };
    let application_type = options
        .client_metadata
        .application_type
        .clone()
        .unwrap_or_else(|| {
            application_type(
                options
                    .client_metadata
                    .redirect_uris
                    .as_deref()
                    .unwrap_or_default(),
            )
            .to_string()
        });
    body.insert(
        "application_type".to_string(),
        Value::String(application_type),
    );
    if let Some(scope) = options.scope.as_deref().filter(|scope| !scope.is_empty()) {
        body.insert("scope".to_string(), Value::String(scope.to_string()));
    }
    let mut request = reqwest::Request::new(reqwest::Method::POST, url);
    let headers = request.headers_mut();
    headers.insert("Accept", HeaderValue::from_static("application/json"));
    headers.insert("content-type", HeaderValue::from_static("application/json"));
    *request.body_mut() = Some(pi_js::stringify(&Value::Object(body)).into());
    let fetch = options.fetch.clone().unwrap_or_else(default_fetch);
    let signal = options.signal.as_ref();
    let response = fetch_with_signal(&fetch, request, signal).await?;
    if !response.status().is_success() {
        let status = response.status().as_u16();
        return Err(
            OAuthRegistrationError::new(status, response_text(response, signal).await?).into(),
        );
    }
    parse_client_information(&*response_json(response, signal).await?)
}

pub struct ExchangeAuthorizationCodeOptions {
    pub token: TokenRequestOptions,
    pub code: String,
    pub code_verifier: String,
    pub redirect_url: String,
}

pub async fn exchange_authorization_code(
    authorization_server_url: &str,
    options: ExchangeAuthorizationCodeOptions,
) -> Result<OAuthTokens, McpOAuthError> {
    token_request(
        authorization_server_url,
        &options.token,
        UrlSearchParams::new(&[
            ("grant_type", "authorization_code"),
            ("code", &options.code),
            ("code_verifier", &options.code_verifier),
            ("redirect_uri", &options.redirect_url),
        ]),
    )
    .await
}

pub struct RefreshAuthorizationOptions {
    pub token: TokenRequestOptions,
    pub refresh_token: String,
}

pub async fn refresh_authorization(
    authorization_server_url: &str,
    options: RefreshAuthorizationOptions,
) -> Result<OAuthTokens, McpOAuthError> {
    let tokens = token_request(
        authorization_server_url,
        &options.token,
        UrlSearchParams::new(&[
            ("grant_type", "refresh_token"),
            ("refresh_token", &options.refresh_token),
        ]),
    )
    .await?;
    // `{ refresh_token: options.refreshToken, ...tokens }`: `refresh_token` comes first.
    let key_order = KeyOrder::new(
        std::iter::once("refresh_token")
            .chain(KeyOrder::of(&tokens).keys())
            .collect::<Vec<_>>(),
    );
    Ok(OAuthTokens {
        refresh_token: tokens.refresh_token.clone().or(Some(options.refresh_token)),
        key_order,
        ..tokens
    })
}

fn with_scope(tokens: OAuthTokens, scope: Option<&str>) -> OAuthTokens {
    match scope.filter(|scope| !scope.is_empty()) {
        // `{ ...tokens, scope }`: `scope` comes last.
        Some(scope) if tokens.scope.is_none() => OAuthTokens {
            scope: Some(scope.to_string()),
            key_order: KeyOrder::new(
                KeyOrder::of(&tokens)
                    .keys()
                    .chain(["scope"])
                    .collect::<Vec<_>>(),
            ),
            ..tokens
        },
        _ => tokens,
    }
}

/// Scopes for a step-up authorization: the challenged scopes plus the ones granted so far, since a
/// challenge may list only the missing scopes and a token with just those would lose access the old
/// one had (SEP-2350). Without challenged scopes, `None` lets the flow pick its default.
pub fn step_up_scope(granted: Option<&str>, challenged: Option<&str>) -> Option<String> {
    let challenged = challenged.filter(|challenged| !challenged.is_empty())?;
    let mut scopes: Vec<&str> = Vec::new();
    for scope in [granted, Some(challenged)].into_iter().flatten() {
        for item in split_whitespace(scope).filter(|item| !item.is_empty()) {
            if !scopes.contains(&item) {
                scopes.push(item);
            }
        }
    }
    Some(scopes.join(" "))
}

/// What a flow used, for deciding what to invalidate after it failed.
#[derive(Default)]
struct FlowUse {
    /// `client_id` of the stored client the flow used; `None` when none was stored.
    stored_client_id: Option<String>,
}

async fn run_flow(
    provider: &dyn OAuthClientProvider,
    options: &OAuthFlowOptions,
    used: &mut FlowUse,
) -> Result<OAuthFlowResult, McpOAuthError> {
    let metadata_url = match &options.authorization_server_metadata_url {
        Some(url) => Some(secure_endpoint(url.as_str())?),
        None => None,
    };
    // With a configured metadata URL, discovery is not cached, so changing the URL applies at once.
    let cached = match metadata_url {
        Some(_) => None,
        None => provider.discovery_state().await?,
    };
    let discovered = match cached.filter(|cached| !cached.authorization_server_url.is_empty()) {
        Some(cached) => OAuthServerInfo {
            authorization_server_metadata: match cached.authorization_server_metadata {
                Some(metadata) => Some(metadata),
                None => {
                    discover_authorization_server_metadata(
                        &cached.authorization_server_url,
                        DiscoverAuthorizationServerMetadataOptions {
                            fetch: options.fetch.clone(),
                            protocol_version: None,
                            skip_issuer_validation: options.skip_issuer_validation,
                            signal: options.signal.clone(),
                        },
                    )
                    .await?
                }
            },
            authorization_server_url: cached.authorization_server_url,
            resource_metadata: cached.resource_metadata,
        },
        None => {
            discover_oauth_server_info(
                &options.server_url,
                DiscoverOAuthServerInfoOptions {
                    resource_metadata_url: options.resource_metadata_url.clone(),
                    authorization_server_metadata_url: metadata_url.clone(),
                    fetch: options.fetch.clone(),
                    skip_issuer_validation: options.skip_issuer_validation,
                    signal: options.signal.clone(),
                },
            )
            .await?
        }
    };
    if metadata_url.is_none() {
        provider
            .save_discovery_state(OAuthDiscoveryState {
                authorization_server_url: discovered.authorization_server_url.clone(),
                authorization_server_metadata: discovered.authorization_server_metadata.clone(),
                resource_metadata: discovered.resource_metadata.clone(),
                resource_metadata_url: options
                    .resource_metadata_url
                    .as_ref()
                    .map(|url| url.to_string()),
            })
            .await?;
    }
    let metadata = discovered.authorization_server_metadata.clone();
    let resource = select_resource(&options.server_url, discovered.resource_metadata.as_ref())?;
    // `||`, not `??`: an empty scope (for example from `scopes_supported: []`) falls through to the next source.
    let scope = options
        .scope
        .clone()
        .filter(|scope| !scope.is_empty())
        .or_else(|| {
            discovered
                .resource_metadata
                .as_ref()
                .and_then(|metadata| metadata.scopes_supported.as_ref())
                .map(|scopes| scopes.join(" "))
                .filter(|scope| !scope.is_empty())
        })
        .or_else(|| {
            provider
                .client_metadata()
                .scope
                .filter(|scope| !scope.is_empty())
        });
    let stored = provider.client_information().await?;
    used.stored_client_id = stored.as_ref().map(|stored| stored.client_id().to_string());
    let client_document = match stored {
        Some(_) => None,
        None => provider.client_metadata_document(metadata.as_ref())?,
    };
    if let Some(client_document) = &client_document {
        let url = parse_url(&client_document.url)?;
        if url.scheme() != "https" || url.path() == "/" {
            return Err(McpOAuthError::message("Invalid OAuth client metadata URL"));
        }
    }
    // The document's redirect URI may differ from the provider's, for example by a server-specific path.
    let redirect_url = match &client_document {
        Some(client_document) => client_document.redirect_url.clone(),
        None => provider.redirect_url(),
    };
    // Checked first: another redirect URI also explains a client that is missing for the exchange.
    if options.authorization_code.is_some()
        && let Some(authorization_redirect_url) = &options.authorization_redirect_url
        && &redirect_url != authorization_redirect_url
    {
        return Err(McpOAuthError::message(format!(
            "The code exchange would use the redirect URI {redirect_url}, but the authorization request used {authorization_redirect_url}"
        )));
    }
    let client = match stored {
        Some(stored) => stored,
        None => match &client_document {
            Some(client_document) => {
                OAuthClientInformation::new(client_document.url.clone()).into()
            }
            None => {
                if options.refresh_only {
                    return Ok(OAuthFlowResult::Redirect);
                }
                if options.authorization_code.is_some() {
                    return Err(McpOAuthError::message(
                        "OAuth client information is missing during code exchange: the authorization request's client was removed, or the client settings changed",
                    ));
                }
                if !provider.saves_client_information() {
                    return Err(cannot_persist_client_information());
                }
                let client: OAuthClientInformationMixed = register_client(
                    &discovered.authorization_server_url,
                    RegisterClientOptions {
                        metadata: metadata.clone(),
                        client_metadata: provider.client_metadata(),
                        scope: scope.clone(),
                        fetch: options.fetch.clone(),
                        signal: options.signal.clone(),
                    },
                )
                .await?
                .into();
                provider.save_client_information(client.clone()).await?;
                client
            }
        },
    };
    let token_options = TokenRequestOptions {
        metadata: metadata.clone(),
        client_information: client.clone(),
        resource: resource.clone(),
        add_client_authentication: provider.add_client_authentication(),
        fetch: options.fetch.clone(),
        signal: options.signal.clone(),
    };
    if let Some(code) = &options.authorization_code {
        // RFC 9207: never send a code from another authorization server to this one. Without metadata there
        // is no issuer to compare with, so any `iss` is rejected.
        let iss = options.iss.clone();
        let issuer = metadata.as_ref().map(|metadata| metadata.issuer.clone());
        if (iss.is_some()
            || metadata
                .as_ref()
                .and_then(|metadata| metadata.authorization_response_iss_parameter_supported)
                == Some(true))
            && iss != issuer
        {
            return Err(OAuthIssuerMismatchError::new(issuer, iss).into());
        }
        let tokens = exchange_authorization_code(
            &discovered.authorization_server_url,
            ExchangeAuthorizationCodeOptions {
                token: token_options,
                code: code.clone(),
                code_verifier: provider.code_verifier().await?,
                redirect_url,
            },
        )
        .await?;
        // A response without `scope` grants the requested scope (RFC 6749 §5.1). Recorded so a step-up can
        // keep it. Callers pass the options of the authorization request, so `scope` is what was requested.
        provider
            .save_tokens(with_scope(tokens, scope.as_deref()))
            .await?;
        return Ok(OAuthFlowResult::Authorized);
    }
    let existing = if options.skip_refresh {
        None
    } else {
        provider.tokens().await?
    };
    if let Some(existing) = existing
        && let Some(refresh_token) = existing
            .refresh_token
            .clone()
            .filter(|token| !token.is_empty())
    {
        match refresh_authorization(
            &discovered.authorization_server_url,
            RefreshAuthorizationOptions {
                token: token_options,
                refresh_token,
            },
        )
        .await
        {
            Ok(tokens) => {
                // A refresh without `scope` keeps the scope of the grant (RFC 6749 §6).
                provider
                    .save_tokens(with_scope(tokens, existing.scope.as_deref()))
                    .await?;
                return Ok(OAuthFlowResult::Authorized);
            }
            Err(error) => {
                if options.signal.as_ref().is_some_and(AbortSignal::aborted)
                    || matches!(error, McpOAuthError::InsecureEndpoint(_))
                {
                    return Err(error);
                }
                if let McpOAuthError::OAuth(oauth) = &error
                    && oauth.code != "server_error"
                {
                    return Err(error);
                }
            }
        }
    }
    if options.refresh_only {
        return Ok(OAuthFlowResult::Redirect);
    }
    let state = provider.state().await?;
    let authorization = start_authorization(
        &discovered.authorization_server_url,
        StartAuthorizationOptions {
            metadata,
            client_information: client,
            redirect_url,
            scope,
            state,
            resource,
        },
    )
    .await?;
    provider
        .save_code_verifier(authorization.code_verifier)
        .await?;
    provider
        .redirect_to_authorization(authorization.authorization_url)
        .await?;
    Ok(OAuthFlowResult::Redirect)
}

pub async fn authorize_mcp(
    provider: &dyn OAuthClientProvider,
    options: &OAuthFlowOptions,
) -> Result<OAuthFlowResult, McpOAuthError> {
    let mut used = FlowUse::default();
    match run_flow(provider, options, &mut used).await {
        Ok(result) => Ok(result),
        Err(McpOAuthError::OAuth(error))
            if error.code == "invalid_client" || error.code == "unauthorized_client" =>
        {
            // A refresh keeps a pending authorization's `state` and verifier: they are the user's sign-in. A client
            // stored meanwhile (by a sign-in that completed) is not the one the server rejected, so it stays.
            if options.refresh_only {
                let current = provider
                    .client_information()
                    .await?
                    .map(|client| client.client_id().to_string());
                if current == used.stored_client_id {
                    for kind in [
                        InvalidateCredentialsKind::Client,
                        InvalidateCredentialsKind::Tokens,
                        InvalidateCredentialsKind::Discovery,
                    ] {
                        provider.invalidate_credentials(kind).await?;
                    }
                }
            } else {
                provider
                    .invalidate_credentials(InvalidateCredentialsKind::All)
                    .await?;
            }
            run_flow(provider, options, &mut FlowUse::default()).await
        }
        Err(McpOAuthError::OAuth(error)) if error.code == "invalid_grant" => {
            provider
                .invalidate_credentials(InvalidateCredentialsKind::Tokens)
                .await?;
            run_flow(provider, options, &mut FlowUse::default()).await
        }
        Err(error) => Err(error),
    }
}

type SharedRun = Shared<BoxFuture<'static, Result<(), McpOAuthError>>>;

/// A promise several callers share while it runs (`inFlight ??= ...` with `.finally(() => inFlight = undefined)`).
/// The run is a tokio task, so it finishes even when every caller stops waiting.
#[derive(Clone, Default)]
pub(crate) struct InFlight(Arc<Mutex<Option<SharedRun>>>);

impl InFlight {
    /// The running one, if any.
    pub(crate) fn current(&self) -> Option<SharedRun> {
        self.0.lock().clone()
    }

    /// The running one, or a new one from `start`.
    pub(crate) fn get_or_start(
        &self,
        start: impl FnOnce() -> BoxFuture<'static, Result<(), McpOAuthError>>,
    ) -> SharedRun {
        let mut slot = self.0.lock();
        if let Some(current) = &*slot {
            return current.clone();
        }
        let this = self.clone();
        let run = start();
        let task = tokio::spawn(async move {
            let result = run.await;
            this.0.lock().take();
            result
        });
        let shared = async move {
            task.await
                .unwrap_or_else(|error| Err(McpOAuthError::message(error.to_string())))
        }
        .boxed()
        .shared();
        *slot = Some(shared.clone());
        shared
    }
}

/// Auth provider for `StreamableHttpTransport`. After a 401 it refreshes the tokens, or fails with
/// `McpOAuthAuthorizationRequiredError` when the user has to authorize (again). Concurrent 401s share
/// one refresh, and a request whose token was already replaced is just retried: with rotating refresh
/// tokens, a second refresh with the old refresh token would fail and discard the new grant.
pub fn adapt_oauth_provider(provider: Arc<dyn OAuthClientProvider>) -> AuthProvider {
    let in_flight = InFlight::default();
    let token_provider = provider.clone();
    AuthProvider {
        token: Arc::new(move || {
            let provider = token_provider.clone();
            Box::pin(async move {
                Ok(provider
                    .tokens()
                    .await
                    .map_err(McpTransportError::from)?
                    .map(|tokens| tokens.access_token))
            })
        }),
        on_unauthorized: Some(Arc::new(move |context: UnauthorizedContext| {
            let provider = provider.clone();
            let in_flight = in_flight.clone();
            Box::pin(async move {
                let challenge = parse_www_authenticate(
                    header(context.response.headers(), "www-authenticate").as_deref(),
                );
                let insufficient_scope = challenge.error.as_deref() == Some("insufficient_scope");
                if !insufficient_scope
                    && in_flight.current().is_none()
                    && let Some(token) = &context.token
                {
                    let current = provider
                        .tokens()
                        .await
                        .map_err(McpTransportError::from)?
                        .map(|tokens| tokens.access_token);
                    if current.as_ref().is_some_and(|current| current != token) {
                        return Ok(());
                    }
                }
                let run = in_flight.get_or_start(|| {
                    let UnauthorizedContext {
                        server_url, fetch, ..
                    } = context;
                    Box::pin(async move {
                        let granted = if insufficient_scope {
                            provider.tokens().await?
                        } else {
                            None
                        };
                        let result = authorize_mcp(
                            provider.as_ref(),
                            &OAuthFlowOptions {
                                server_url: server_url.to_string(),
                                resource_metadata_url: challenge.resource_metadata_url.clone(),
                                scope: if insufficient_scope {
                                    step_up_scope(
                                        granted
                                            .as_ref()
                                            .and_then(|granted| granted.scope.as_deref()),
                                        challenge.scope.as_deref(),
                                    )
                                } else {
                                    challenge.scope.clone()
                                },
                                fetch: Some(fetch),
                                skip_refresh: insufficient_scope,
                                ..OAuthFlowOptions::default()
                            },
                        )
                        .await?;
                        if result == OAuthFlowResult::Redirect {
                            return Err(McpOAuthAuthorizationRequiredError.into());
                        }
                        Ok(())
                    })
                });
                run.await.map_err(McpTransportError::from)
            })
        })),
    }
}

/// `headers.get(name)`: the values of `name` joined with ", ".
pub(crate) fn header(headers: &HeaderMap, name: &str) -> Option<String> {
    let values: Vec<String> = headers
        .get_all(name)
        .iter()
        .map(|value| String::from_utf8_lossy(value.as_bytes()).into_owned())
        .collect();
    (!values.is_empty()).then(|| values.join(", "))
}
